// The isolated node lab serves the API and archive over loopback HTTP.
// This process watches only the newly-created recipient.
import assert from "node:assert/strict";
import {readFileSync,writeFileSync} from "node:fs";
import {join} from "node:path";
import {Client} from "../src/client.ts";
import {bonded,empty,rateId,reward} from "../src/portfolio.ts";
import {hex,unhex,unsigned} from "../src/wire.ts";

const [root,raw,maxFee,port,restoredTx] = process.argv.slice(2);
const {chains:[chain],dictionary:{entries:[asset]}}=JSON.parse(readFileSync(join(root,"registry.json")));
const unit=10n**BigInt(asset.decimals);
assert.ok(["8080","18080"].includes(port));
const api = "http://127.0.0.1:"+port;
let current = empty({id:"lab",network:api,keys:[unhex(raw)],privateMode:false});
const cache = {load:async()=>current, dictionary:async()=>null,
  commit:async state=>{current=state;return true;}};
const abort = new AbortController();
const signal = AbortSignal.any([abort.signal,AbortSignal.timeout(90000)]);
let paints=0,streams=0,phase=0,previousBalance=0n;
const mark=name=>writeFileSync(join(root,name),String(Date.now()),{flag:"wx"});
const client = new Client({api,cdn:api},cache,undefined,async (url,opts)=>{
  assert.ok(url.startsWith(api+"/v1/"),"expected portfolio metadata in the sync response");
  const response=await fetch(url,opts);
  if(url.endsWith("/stream") && response.ok){
    streams++;
    assert.equal(paints,1);
    mark("watching");
  }
  return response;
});
function checkToken(state){
  const tokens=[...state.balances.values()].filter(x=>x.chain===chain.id && x.value.denom_id===2);
  assert.equal(tokens.length,1);
  assert.equal(unsigned(tokens[0].value.amount),417n);
  assert.equal(state.metadata.get(2).raw_denom,Object.values(chain.contracts)[0]);
  assert.equal(state.history[0].entries.length,6);
}
if(restoredTx==="downtime"){
  const state=await client.sync(current,signal);
  const delegations=[...state.staking.values()].map(x=>x.value).filter(s=>s.kind==="DELEGATION");
  assert.equal(delegations.length,1);
  const stake=delegations[0];
  const rate=state.rates.get(rateId(chain.id,stake));
  assert.equal(rate.tokens,"990000000");
  assert.equal(rate.slashes.length,1);
  assert.equal(rate.slashes[0].fraction,"0.01");
  assert.equal(bonded(stake,rate),990n*unit*10n**18n);
  assert.notEqual(reward(stake,rate),null);
  console.log("Restored the 1% downtime slash at height",String(rate.slashes[0].height),
              "and reconciled 990 STAKE with the validator");
  process.exit(0);
}
if(restoredTx){
  const state=await client.sync(current,signal);
  checkToken(state);
  assert.equal(state.history[0].entries.filter(e=>hex(e.tx_hash)===restoredTx).length,1);
  console.log("Recovered one transaction for two EVM mint logs, balanceOf matched 417");
  process.exit(0);
}
await client.watch(current,signal,state=>{
  paints++;
  const value=[...state.balances.values()].find(x=>x.chain===chain.id && x.value.denom_id===1);
  const balance=value?unsigned(value.value.amount):0n;
  if(chain.adapter==="dydx"){
    const position=[...state.margin.values()].find(x=>x.value.denom_id===2);
    assert.equal(unsigned(position.value.total),100000000000000000n);
  }
  if(!phase && balance===0n)return;
  assert.equal(streams,1);
  assert.equal(state.metadata.get(1).raw_denom,chain.bond);
  const positions=[...state.staking.values()].map(x=>x.value);
  const stake=positions.find(x=>x.kind==="DELEGATION");
  const unbond=positions.find(x=>x.kind==="UNBONDING");
  if(phase===0){
    assert.equal(balance,42n*unit);
    assert.equal(state.history[0].entries.length,1);
    phase++;
    mark("credited");
    return;
  }
  if(!stake)return;
  const rate=state.rates.get(rateId(chain.id,stake));
  assert.ok(rate && reward(stake,rate)!==null);
  if(phase===1){
    assert.equal(bonded(stake,rate),7n*unit*10n**18n);
    // The fee market can return unused gas. The parity auditor compares
    // exact balances against the SDK at the same committed height.
    assert.ok(balance>=35n*unit-BigInt(maxFee) && balance<=35n*unit);
    phase++;
    mark("delegated");
    return;
  }
  if(!unbond)return;
  assert.equal(bonded(stake,rate),5n*unit*10n**18n);
  assert.equal(unbond.shares,String(2n*unit));
  assert.ok(unbond.unlock_time_ms>BigInt(Date.now()));
  const count=state.history[0].entries.length;
  if(phase===2){
    assert.equal(count,3);
    mark("unbonded");
    previousBalance=balance;
    phase++;
    if(chain.adapter==="injective")return;
  }else if(phase===3){
    if(count===3)return;
    assert.equal(count,4);
    const margin=[...state.margin.values()];
    assert.equal(margin.length,1);
    const {value}=margin[0];
    assert.equal(value.denom_id,1);
    assert.equal(hex(value.nonce),"1".padStart(24,"0"));
    assert.equal(value.scale,18);
    assert.equal(unsigned(value.total),unit*10n**18n);
    assert.equal(unsigned(value.available),unsigned(value.total));
    assert.ok(balance<=previousBalance-unit && balance>=previousBalance-unit-BigInt(maxFee));
    previousBalance=balance;
    mark("deposited");
    phase++;
    return;
  }else if(phase===4){
    if(count===4)return;
    assert.equal(count,5);
    assert.equal(state.margin.size,0);
    assert.ok(balance<=previousBalance+unit && balance>=previousBalance+unit-BigInt(maxFee));
    mark("withdrawn");
    phase++;
    if(chain.contracts)return;
  }else{
    if(count===5)return;
    checkToken(state);
    mark("minted");
    phase++;
  }
  abort.abort();
},reason=>{throw Error("chain watcher failed: "+reason);});
assert.equal(phase,chain.adapter==="injective"?(chain.contracts?6:5):3);
console.log("Wallet sync observed",phase,"committed account changes on",streams,"SSE connection");
