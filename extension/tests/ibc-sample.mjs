// Replay a mainnet sample against a disposable TLS JetStream pipeline.
// The input contains public transaction data. Keep addresses, identifiers,
// amounts and raw responses out of logs, including assertion diagnostics.
import {readFileSync,renameSync} from "node:fs";
import {join} from "node:path";
import {setTimeout as pause} from "node:timers/promises";
import {Client} from "../src/client.ts";
import {empty} from "../src/portfolio.ts";
import {packetReference} from "../src/relay.ts";
import {check,hex,unhex,unsigned} from "../src/wire.ts";

const root=process.argv[2],api="http://127.0.0.1:18080";
const sample=join(root,"sample");
const expected=JSON.parse(readFileSync(join(sample,"expected.json"),"utf8"));
const {report}=expected;
const keys=[...new Set([expected.sender,expected.receiver])].sort();
const profile={id:"sample",network:api,privateMode:false,keys:keys.map(unhex)};
const controller=new AbortController();
const signal=AbortSignal.any([controller.signal,AbortSignal.timeout(60000)]);
let current=empty(profile),visible,failed="",streams=0,syncs=0,identity;
const cache={load:async()=>current,dictionary:async()=>null,commit:async p=>{current=p;return true;}};
const client=new Client({api,cdn:"https://unused.invalid"},cache,async()=>({}),async(url,options)=>{
  check(options.method==="POST","Unexpected request type");
  if(url===api+"/v1/stream")streams++;
  else if(url===api+"/v1/sync")syncs++;
  else throw new Error("Wallet attempted another endpoint");
  return fetch(url,options);
});
async function waitFor(probe){
  for(;;){
    signal.throwIfAborted();
    check(!failed,"Wallet stream disconnected");
    if(await probe())return;
    await pause(15,undefined,{signal});
  }
}
async function metrics(){
  const res=await fetch(api+"/metrics",{signal,redirect:"error"});
  check(res.ok,"Replica metrics unavailable");
  const body=await res.text();
  return Object.fromEntries([...body.matchAll(/^cosmos_edge_(\w+) (\d+)$/gm)].map(m=>[m[1],Number(m[2])]));
}
async function stage(i){
  const file=String(i).padStart(20,"0")+".json";
  renameSync(join(sample,file),join(root,"spool",file));
  await waitFor(async()=>{
    const counters=await metrics();
    check(counters.applied_seq<=i,"Unexpected observation in temporary stream");
    return counters.applied_seq===i && counters.ready===1;
  });
}
function verify(p,received,acknowledged){
  const matches=[...p.active,...p.recent].filter(j=>new TextDecoder().decode(j.ibc_id)===expected.packet);
  check(matches.length===1,"Missing or duplicate transfer");
  const j=matches[0];
  identity??=hex(j.uid);
  check(hex(j.uid)===identity && j.addr_keys.map(hex).sort().join()===keys.join(),"Wallet identity changed");
  check(j.stage===(received?"COMPLETED":"IBC_IN_FLIGHT") && j.terminal===received &&
        j.ibc_acknowledged===acknowledged,"Incorrect packet stage");
  const ref=packetReference(j);
  if(acknowledged)check(!ref,"Acknowledged packet still actionable");
  else{
    check(ref?.packet.hash===expected.send_tx && ref.packet.height===String(report.send_height) &&
          ref.channel===report.channel && ref.source_id===report.source &&
          ref.sequence===expected.packet.split("/").at(-1),"Wrong send reference");
    if(received)check(ref.ack?.hash===expected.receive_tx &&
                      ref.ack.height===String(report.receive_height),"Wrong acknowledgement reference");
    else check(ref.ack===null,"Premature acknowledgement");
  }
  const rows=[...p.balances.values()].filter(r=>r.owner===expected.receiver && r.chain===report.destination &&
    p.metadata.get(r.value.denom_id)?.raw_denom===expected.denom);
  const amount=rows.length?unsigned(rows[0].value.amount):0n;
  check(rows.length<=1 && amount===BigInt(received?expected.after:expected.before),"Incorrect bank credit");
}
check(BigInt(expected.before)+BigInt(expected.amount)===BigInt(expected.after),"Invalid expected amount");
// Publish send and the destination's previous block before opening the wallet.
await stage(1);
await stage(2);
const stream=client.watch(current,signal,p=>{visible=p;},()=>{failed="offline";});
try{
  await waitFor(async()=>visible?.seq===2n && (await metrics()).streams===1);
  verify(visible,false,false);
  await stage(3);
  await waitFor(()=>visible?.seq===3n);
  verify(visible,true,false);
  for(let i=4;i<=report.blocks;i++)await stage(i);
  await waitFor(()=>visible?.seq===BigInt(report.blocks));
  verify(visible,true,true);
  check(streams===1 && syncs>=3,"Expected one stream and both changes");
  // Reopening the same profile with no cached sequence must show the same credit.
  verify(await client.sync(empty(profile),signal),true,true);
  console.log("Broker and wallet replay verified",JSON.stringify({
    blocks:report.blocks,streams,syncs,credit_matches:true,stages:3,cold_reopen:true
  }));
}finally{
  controller.abort();
  await stream;
}
