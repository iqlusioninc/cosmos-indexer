import test from "node:test";
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {openPortfolio,openWalletCache,hex,unsigned} from "../dist/sdk.js";
import {decode,encode} from "../dist/wire.js";
import {memoryCache} from "../dist/cache.js";

const api="http://127.0.0.1:8080",wasm=readFileSync(new URL("../dist/key.wasm",import.meta.url));
const accounts=[
  {coinType:118,address:"cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0"},
  {coinType:118,address:"11".repeat(20)},
  {coinType:60,address:"0x"+"11".repeat(20)}
];
const headers=async()=>({Authorization:"Bearer read-only"});

test("SDK deduplicates keys, restores a slot, and applies an inline delta without exposing addresses",async()=>{
  const cache=memoryCache();
  let calls=0;
  const request=async(url,opts)=>{
    assert.equal(url,api+"/v1/sync");
    assert.equal(opts.method,"POST");
    assert.equal(opts.headers.Authorization,"Bearer read-only");
    const q=decode("SyncRequest",opts.body);
    assert.equal(q.addr_keys.length,2);
    assert.notEqual(hex(q.addr_keys[0]),hex(q.addr_keys[1]));
    assert.equal(q.known_global_seq,BigInt(calls));
    assert.deepEqual(q.known_denom_ids,calls?[1]:[]);
    calls++;
    return new Response(encode("SyncResponse",{
      status:calls===1?2:1,global_seq:BigInt(calls),denom_dict_ver:1,denoms_current:true,
      denoms:calls===1?[{chain_id:1,denom_id:1,raw_denom:"uatom",decimals:6,symbol:"ATOM"}]:[],
      chains:[{addr_key:q.addr_keys[0],chain_id:1,
        balances:[{denom_id:1,amount:Uint8Array.from([...Array(15).fill(0),calls])}]}]
    }));
  };
  const conf={api,accounts,wasm,cache,authorize:headers,request,epoch:"one"};
  const first=await openPortfolio(conf);
  assert.equal(await first.cached(),undefined);
  assert.equal(first.submit,undefined);
  const result=await first.sync();
  assert.equal(result.balances.size,1);
  const keys=result.profile.keys;
  result.balances.clear();
  const second=await openPortfolio({api:api+"/",keys,cache,authorize:headers,request,epoch:"one"});
  assert.equal((await second.cached()).balances.size,1);
  assert.equal(calls,1);
  const delta=await second.sync();
  assert.equal(unsigned([...delta.balances.values()][0].value.amount),2n);
  for(const patch of [{privateMode:true},{api:"https://edge.example"},{epoch:"two"},{accounts:accounts.slice(0,1)}])
    await assert.rejects(openPortfolio({...conf,...patch}),/different wallet/);
  await cache.reset();
  await assert.rejects(second.sync(),/Wallet changed/);
  assert.equal(calls,2);
});

test("SDK requires an explicit safe origin, a scoped slot and one address representation",async()=>{
  const keys=[new Uint8Array(16)];
  for(const url of ["http://public.example","https://nobody@host","https://host/path","https://host?token=x"]){
    await assert.rejects(openPortfolio({api:url,keys}),/origin/);
  }
  assert.throws(()=>openWalletCache(undefined),/cache slot/);
  await assert.rejects(openWalletCache(""),/cache name/);
  for(const options of [{keys:[]},{keys:[...keys,...keys]},{keys:[new Uint8Array(20)]},{keys,accounts},{accounts:[]}])
    await assert.rejects(openPortfolio({api,...options}),/address key/);
  const reader=await openPortfolio({api,keys,privateMode:true,request:()=>assert.fail("unexpected request")});
  await assert.rejects(reader.history(new Uint8Array(32),0n),/prefix/);
  await reader.watch(AbortSignal.abort(),()=>assert.fail("paint"),()=>assert.fail("offline"));
})
