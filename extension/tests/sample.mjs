// Replay a mainnet sample against a disposable TLS JetStream pipeline.
// The input contains public transaction data. Keep addresses, identifiers,
// amounts and raw responses out of logs, including assertion diagnostics.
import {readFileSync,renameSync} from "node:fs";
import {join} from "node:path";
import {setTimeout as pause} from "node:timers/promises";
import {Client} from "../src/client.ts";
import {empty} from "../src/portfolio.ts";
import {check,unhex} from "../src/wire.ts";

const root=process.argv[2],api="http://127.0.0.1:18080";
const sample=join(root,"sample");
export const expected=JSON.parse(readFileSync(join(sample,"expected.json"),"utf8"));

export async function replay(kind,keys,positions,verify){
  const profile={id:"sample",network:api,privateMode:false,keys:keys.map(unhex)};
  const controller=new AbortController();
  const signal=AbortSignal.any([controller.signal,AbortSignal.timeout(60000)]);
  let current=empty(profile),visible,failed="",streams=0,syncs=0;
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
  // Publish prerequisites first, then wait for the visible wallet at each
  // transition. This exercises one popup subscription and a separate cold read.
  let next=1;
  const publish=async n=>{
    check(Number.isSafeInteger(n) && next<=n && n<=67,"Invalid replay position");
    while(next<=n)await stage(next++);
  };
  await publish(positions[0]);
  const stream=client.watch(current,signal,p=>{visible=p;},()=>{failed="offline";});
  try{
    for(const [index,position] of positions.entries()){
      if(index)await publish(position);
      await waitFor(async()=>visible?.seq===BigInt(position) && (await metrics()).streams===1);
      verify(visible,index);
    }
    check(streams===1 && syncs>=positions.length,"Expected one stream and all changes");
    const reopened=await client.sync(empty(profile),signal);
    check(reopened.seq===BigInt(positions.at(-1)),"Stale cold reopen");
    verify(reopened,positions.length-1);
    console.log("Broker and wallet replay verified",JSON.stringify({
      kind,frames:positions.at(-1),streams,syncs,credit_matches:true,stages:positions.length,cold_reopen:true
    }));
  }finally{
    controller.abort();
    await stream;
  }
}
