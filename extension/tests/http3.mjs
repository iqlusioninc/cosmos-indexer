// The Go integration test refuses responses that did not traverse a
// certificate-verified HTTP/3 connection. Node connects to its local shim.
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {setTimeout as pause} from "node:timers/promises";
import {Client} from "../src/client.ts";
import {empty} from "../src/portfolio.ts";
import {unhex,unsigned} from "../src/wire.ts";

const [api,binary]=process.argv.slice(2);
assert.match(api,/^http:\/\/127\.0\.0\.1:\d+$/);
const keys=["118","60"].map(coin=>unhex(execFileSync(binary,["key",coin,"11".repeat(20)],{encoding:"utf8"}).trim()));
const profile={id:"demo",network:api,privateMode:false,keys};
const signal=AbortSignal.timeout(30000);
const cfg={api,cdn:api};
const cache={dictionary:async()=>null,commit:async()=>true};
let requests=0,streams=0,failed=false;
async function request(url,options){
  assert.equal(new URL(url).origin,api);
  assert.equal(new URL(url).search,"");
  requests++;
  const r=await fetch(url,options);
  assert.equal(r.headers.get("x-lab-protocol"),"h3");
  if(options.method==="POST"){
    assert.match(r.headers.get("cache-control"),/private, no-store/);
    if(url.endsWith("/v1/stream"))streams++;
  }
  return r;
}
const client=new Client(cfg,cache,undefined,request);
function validate(p){
  assert.equal(p.balances.size,5);
  assert.equal(p.margin.size,1);
  assert.equal(p.active.length,1);
  assert.equal(p.active[0].stage,"IBC_IN_FLIGHT");
  assert.equal(p.degraded.length,0);
  const coin=[...p.balances.values()].find(b=>b.chain===1);
  assert.equal(p.metadata.get(coin.value.denom_id).raw_denom,"uatom");
  return unsigned(coin.value.amount);
}
function summary(samples){
  samples.sort((a,b)=>a-b);
  const percentile=n=>Number(samples[Math.ceil(samples.length*n)-1].toFixed(3));
  return {count:samples.length,p50_ms:percentile(0.50),p99_ms:percentile(0.99)};
}
const start=performance.now();
const first=await client.sync(empty(profile),signal);
const cold=performance.now()-start;
const balance=validate(first);
assert.equal(requests,1,"Cold wallet should need just one POST");
const head=first.history.find(h=>h.sealed>0n);
assert.ok(head);
const stop=new AbortController();
let visible,updates=0;
const watcher=new Client(cfg,{...cache,load:async()=>null},undefined,request);
const live=watcher.watch(first,AbortSignal.any([signal,stop.signal]),p=>{visible=p;updates++;},()=>{failed=true;});
try{
  async function waitFor(ok){
    while(!ok()){
      assert.ok(!failed,"Unexpected live stream failure");
      await pause(10,undefined,{signal});
    }
  }
  await waitFor(()=>streams===1);
  const full=[],history=[];
  for(let i=0;i<200;i++){
    const before=performance.now();
    const next=await client.sync(empty(profile),signal);
    full.push(performance.now()-before);
    assert.ok(next.seq>=first.seq && validate(next)>=balance);
    if(i%2===0){
      const begin=performance.now();
      const page=await client.history(head.latest_bucket,head.sealed-1n,signal);
      history.push(performance.now()-begin);
      assert.equal(page.entries.length,50);
    }
  }
  await waitFor(()=>updates>=2 && visible.seq>first.seq && validate(visible)>balance);
  assert.ok(!failed);
  assert.equal(streams,1);
  console.log("Wallet HTTP/3",JSON.stringify({cold_ms:Number(cold.toFixed(3)),sync:summary(full),
    history:summary(history),streams,updates,live_credit:true}));
}finally{
  stop.abort();
  await live;
}
