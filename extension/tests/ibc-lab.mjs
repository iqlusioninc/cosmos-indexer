// CLI companion of tools/ibc_lab.py. All keys, tokens and networks are disposable.
import assert from "node:assert/strict";
import {createHmac,randomBytes,createHash} from "node:crypto";
import {readFileSync} from "node:fs";
import {join} from "node:path";
import {setTimeout as wait} from "node:timers/promises";
import {Client} from "../src/client.ts";
import {Pending,packetReference,reviewSigned,fromBase64} from "../src/relay.ts";
import {empty} from "../src/portfolio.ts";
import {hex,unhex,unsigned} from "../src/wire.ts";

const [root,mode,action,stage,ack]=process.argv.slice(2);
const read=file=>readFileSync(join(root,file),"utf8");
const keys=JSON.parse(read("keys.json")).map(unhex);
const key=Buffer.from(read("access"),"hex");
const api="http://127.0.0.1:18080",cdn="https://archive.invalid";
const signal=AbortSignal.timeout(24000);
let current=empty({id:"paired",network:api,keys,privateMode:false});
const cache={load:async()=>current,dictionary:async()=>null,
  commit:async state=>{current=state;return true;}};
async function auth(scope){
  const claims=["v1",scope,Math.floor(Date.now()/1000)+60,randomBytes(16).toString("hex")].join(".");
  const signature=createHmac("sha256",key).update(claims).digest("hex");
  return {Authorization:"Bearer "+claims+"."+signature};
}
const client=new Client({api,cdn},cache,auth,async(url,opts)=>{
  if(url.startsWith(cdn)){
    const name=url.slice(cdn.length);
    assert.match(name,/^\/denoms\/v[1-9][0-9]*\.pb$/);
    return new Response(readFileSync(join(root,"archive",name)));
  }
  assert.ok(url.startsWith(api+"/v1/"));
  return fetch(url,opts);
});
if(mode==="submit"){
  assert.ok(["recv","ack","timeout"].includes(action));
  const plan=JSON.parse(read(action+"/plan.json")),tx=fromBase64(read(action+"/signed.b64"));
  const fee=reviewSigned(plan,tx);
  assert.equal(fee.denom,"stake");
  assert.equal(fee.amount,"3000000");
  const sim=await client.submit(plan.chain_id,tx,true,signal);
  assert.ok(sim.gas_used>0n && sim.gas_used<=fee.gas);
  const pending=new Pending();
  const hash=await pending.broadcast(client,plan.chain_id,tx,new Map(),signal);
  assert.equal(pending.records.size,1);
  console.log(JSON.stringify({hash}));
}else{
  assert.equal(mode,"observe");
  const voucher="ibc/"+createHash("sha256").update("transfer/channel-0/stake").digest("hex").toUpperCase();
  const amount=(chain,id,denom)=>{
    const entry=[...current.balances.values()].find(x=>x.chain===chain && x.owner===hex(keys[id])
      && current.metadata.get(x.value.denom_id)?.raw_denom===denom);
    return entry?unsigned(entry.value.amount):0n;
  };
  let prior="<no journey>";
  while(true){
    await client.sync(current,signal);
    if(amount(102,1,voucher)>0n){
      const asset=[...current.metadata.values()].find(d=>d.chain_id===102 && d.raw_denom===voucher);
      assert.equal(asset?.symbol,"STAKE");
      assert.equal(asset.decimals,6);
      assert.equal(asset.ibc_trace,"transfer/channel-0/stake");
    }
    const journeys=[...current.active,...current.recent].filter(j=>
      new TextDecoder().decode(j.ibc_id)==="ibc/101/transfer/channel-0/"+action);
    assert.ok(journeys.length<=1,"duplicate journey across wallet keys");
    const j=journeys[0];
    if(action==="initial" || j && j.stage===stage && j.ibc_acknowledged===(ack==="yes")){
      if(j){
        assert.deepEqual(j.addr_keys.map(hex).sort(),keys.map(hex).sort());
        assert.equal(j.terminal,stage!=="IBC_IN_FLIGHT");
      }
      console.log(JSON.stringify({from:String(amount(101,0,"stake")),to:String(amount(102,1,voucher)),
        ref:j?packetReference(j)??null:null,uid:j?hex(j.uid):null}));
      break;
    }
    if(j && j.stage!==prior){prior=j.stage;console.error("Observed",j.stage,"for sequence",action);}
    await wait(175,undefined,{signal});
  }
}
