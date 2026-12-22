// The isolated node lab supplies a real Protobuf API and a local archive.
// This process watches only the newly-created recipient.
import assert from "node:assert/strict";
import {readFileSync,writeFileSync} from "node:fs";
import {join} from "node:path";
import {Client} from "../src/client.ts";
import {bonded,empty,rateId,reward} from "../src/portfolio.ts";
import {unhex,unsigned} from "../src/wire.ts";

const [root,raw] = process.argv.slice(2);
const api = "http://127.0.0.1:18080", cdn = "https://archive.invalid";
let current = empty({id:"lab",network:api,keys:[unhex(raw)],privateMode:false});
const cache = {load:async()=>current, dictionary:async()=>null,
  commit:async state=>{current=state;return true;}};
const abort = new AbortController();
const signal = AbortSignal.any([abort.signal,AbortSignal.timeout(90000)]);
let paints=0,streams=0,phase=0;
const mark=name=>writeFileSync(join(root,name),"ok",{flag:"wx"});
const client = new Client({api,cdn},cache,undefined,async (url,opts)=>{
  if(url.startsWith(cdn)){
    const name=url.slice(cdn.length);
    assert.match(name,/^\/denoms\/v[1-9][0-9]*\.pb$/);
    return new Response(readFileSync(join(root,"archive",name)));
  }
  assert.ok(url.startsWith(api+"/v1/"));
  const response=await fetch(url,opts);
  if(url.endsWith("/stream") && response.ok){
    streams++;
    assert.equal(paints,1);
    mark("watching");
  }
  return response;
});
await client.watch(current,signal,state=>{
  paints++;
  const value=[...state.balances.values()].find(x=>x.chain===1 && x.value.denom_id===1);
  const balance=value?unsigned(value.value.amount):0n;
  if(!phase && balance===0n)return;
  assert.equal(streams,1);
  assert.equal(state.metadata.get(1).raw_denom,"stake");
  const positions=[...state.staking.values()].map(x=>x.value);
  const stake=positions.find(x=>x.kind==="DELEGATION");
  const unbond=positions.find(x=>x.kind==="UNBONDING");
  if(phase===0){
    assert.equal(balance,42000000n);
    assert.equal(state.history[0].entries.length,1);
    phase++;
    mark("credited");
    return;
  }
  if(!stake)return;
  const rate=state.rates.get(rateId(1,stake));
  assert.ok(rate && reward(stake,rate)!==null);
  if(phase===1){
    assert.equal(bonded(stake,rate),7000000n*10n**18n);
    // The fee market can return unused gas. The parity auditor compares
    // exact balances against the SDK at the same committed height.
    assert.ok(balance>=34500000n && balance<=35000000n);
    phase++;
    mark("delegated");
    return;
  }
  if(!unbond)return;
  assert.equal(bonded(stake,rate),5000000n*10n**18n);
  assert.equal(unbond.shares,"2000000");
  assert.ok(unbond.unlock_time_ms>BigInt(Date.now()));
  assert.equal(state.history[0].entries.length,3);
  phase++;
  abort.abort();
},reason=>{throw Error("chain watcher failed: "+reason);});
assert.equal(phase,3);
console.log("Wallet sync observed transfer, delegation and unbonding on",streams,"SSE connection");
