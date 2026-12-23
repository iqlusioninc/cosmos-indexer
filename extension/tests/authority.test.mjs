import test from "node:test";
import assert from "node:assert/strict";
import {secp256k1} from "@noble/curves/secp256k1.js";
import {readFileSync} from "node:fs";
import {adr36SignBytes,openPortfolio,verifyAdr36,hex} from "../dist/sdk.js";
import {memoryCache} from "../dist/cache.js";
import {decode,encode} from "../dist/wire.js";
import {hasher,rawAddress} from "../dist/key.js";

const derive=await hasher(readFileSync(new URL("../dist/key.wasm",import.meta.url)));
const api="http://127.0.0.1:8080";
const signer="cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0";
const owner=derive(118,rawAddress(signer));
const query={owner,chainId:1,network:"hub-demo",signer};
const scope={chain_id:1,network:"hub-demo",hrp:"cosmos",coin_type:118,modules:["auth","authz"],
  seeded:true,since_height:99n,height:105n,time_ms:1700000100000n};
const b64=b=>Buffer.from(b).toString("base64");
function key(n){
  const compressed=secp256k1.getPublicKey(new Uint8Array(32).fill(n));
  return {chain_id:1,addr_key:owner,address:signer,key_type:"/cosmos.crypto.secp256k1.PubKey",
    key_bytes:Uint8Array.of(10,33,...compressed),height:n===1?99n:100n,tx_index:n===3?2:0,ordered:n!==1};
}
const at=q=>q.height===99n || (q.height===100n && q.position==="before" && !q.tx_index)?1:
  q.height===100n && ["before","after"].includes(q.position) &&
  (q.tx_index<2 || (q.position==="before" && q.tx_index===2))?2:3;
function sign(n,data){
  const bytes=adr36SignBytes(signer,data);
  return {pub_key:{type:"tendermint/PubKeySecp256k1",value:b64(key(n).key_bytes.slice(2))},
    signature:b64(secp256k1.sign(bytes,new Uint8Array(32).fill(n)))};
}
function setup(options={}){
  const calls=[],cache=memoryCache();
  const config={api,keys:[owner],includeAuthority:true,cache,request:async(url,req)=>{
    assert.equal(req.method,"POST");assert.equal(req.cache,"no-store");
    if(url===api+"/v1/sync"){
      const q=decode("SyncRequest",req.body);
      assert.equal(q.include_authority,true);
      const seq=q.known_global_seq+1n;
      const a={global_seq:seq,chains:[scope],keys:[key(3)]};
      calls.push(q);
      assert.equal(q.known_authority_seq,seq===1n?0n:1n);
      return new Response(encode("SyncResponse",{global_seq:seq,status:seq===1n?2:seq===2n?0:1,
        authority_unchanged:seq===3n,authority:seq===2n || seq===3n?[]:[seq===4n?{...a,keys:[]}:a]}));
    }
    assert.equal(url,api+"/v1/authority");
    const q=decode("AuthorityRequest",req.body);
    calls.push(q);
    assert.equal(hex(q.addr_key),hex(owner));
    assert.deepEqual(req.body,Uint8Array.from(encode("AuthorityRequest",q)));
    assert.equal(Buffer.from(req.body).includes(signer),false);
    assert.equal(Buffer.from(req.body).includes("off-chain"),false);
    const a={chains:[scope],keys:[key(at(q))],global_seq:9n,...options.reply?.(q)};
    return new Response(encode("Authority",a));
  }};
  return {calls,cache,config};
}

test("opted-in permissions replace snapshots, preserve unchanged cache and never downgrade prefix privacy",async()=>{
  const {config,calls}=setup();
  const reader=await openPortfolio(config);
  assert.equal((await reader.sync()).authority.keys.length,1);
  assert.equal((await reader.sync()).authority.keys[0].height,100n);
  assert.equal((await reader.sync()).authority.global_seq,1n);
  assert.deepEqual((await reader.sync()).authority.keys,[]);
  await assert.rejects(openPortfolio({...config,includeAuthority:false}),/permissions/);
  await assert.rejects(openPortfolio({...config,privateMode:true}),/exact-key/);
  const privateReader=await openPortfolio({...config,cache:undefined,privateMode:true,includeAuthority:false});
  await assert.rejects(privateReader.authority({...query,view:"key"}),/exact-key/);
  await assert.rejects(reader.authority({...query,view:"received",cursor:new Uint8Array(48)}),/cursor/);
  await assert.rejects(reader.signingKey({...query,position:"before"}),/position/);
  await assert.rejects(reader.signingKey({...query,owner:new Uint8Array(16)}),/Unwatched/);
  assert.equal(calls.length,4);
  await reader.authority({...query,view:"key"});
  assert.equal(calls.at(-1).minimum_seq,4n);
});

test("ADR-036 stable account binding uses the key in force before or after each rotation",async()=>{
  const {config}=setup();
  const reader=await openPortfolio(config);
  const data="off-chain ✔";
  const expected='{"account_number":"0","chain_id":"","fee":{"amount":[],"gas":"0"},"memo":"","msgs":[{"type":"sign/MsgSignData","value":{"data":"b2ZmLWNoYWluIOKclA==","signer":"'+signer+'"}}],"sequence":"0"}';
  assert.equal(new TextDecoder().decode(adr36SignBytes(signer,data)),expected);
  const sig=sign(2,data);
  const before={...query,height:100n,position:"before",txIndex:2};
  assert.equal(await reader.verifyAdr36(before,data,sig),true);
  assert.equal(await reader.verifyAdr36({...before,position:"after"},data,sig),false);
  assert.equal(await reader.verifyAdr36(query,data,sig),false);
  assert.equal(await reader.verifyAdr36({...query,height:99n},data,sign(1,data)),true);
  const binding=await reader.signingKey(query);
  const now=sign(3,data);
  assert.equal(await verifyAdr36(binding,data,now),true);
  assert.equal(await verifyAdr36(binding,data+" ",now),false);
  assert.equal(await verifyAdr36(binding,data,{...now,signature:"bad"}),false);
  assert.equal(await verifyAdr36(binding,data,{...now,pub_key:sig.pub_key}),false);
  await assert.rejects(reader.signingKey({...query,network:"other"}),/complete/);
  await assert.rejects(reader.signingKey({...query,signer:"other"}),/No indexed/);
  assert.deepEqual(await reader.adr36Receipts(),[]);
});

test("external ADR-036 signer is rechecked after approval, receipts require consent and never contain payloads",async()=>{
  let active=3;
  const {config,cache,calls}=setup({reply:()=>({keys:[key(active)]})});
  const r=await openPortfolio(config);
  const data="off-chain signing request";
  const signed=await r.signAdr36(query,data,async(network,label,bytes)=>{
    assert.equal(network,scope.network);assert.equal(label,signer);
    const sig=sign(3,bytes);
    bytes.fill(0);
    return sig;
  },{remember:true,origin:"https://example.org"});
  assert.equal(calls.at(-1).minimum_seq,9n);
  const log=await r.adr36Receipts();
  assert.equal(log.length,1);
  assert.equal(log[0].action,"signed");assert.equal(log[0].origin,"https://example.org");
  assert.deepEqual(Object.keys(log[0]).sort(),
    ["action","height","network","observedAt","origin","position","signBytesSha256","signer","txIndex"]);
  assert.match(log[0].signBytesSha256,/^[a-f0-9]{64}$/);
  await assert.rejects(r.signAdr36(query,data,async()=>{active=2;return signed;}),/current account key/);
  assert.equal(await r.verifyAdr36(query,data,signed,{remember:true}),false);
  assert.equal((await r.adr36Receipts()).length,1);
  await r.clearAdr36Receipts();
  assert.deepEqual(await r.adr36Receipts(),[]);
  await cache.reset();
  await assert.rejects(r.adr36Receipts(),/Wallet changed/);
});

test("ADR-036 rejects missing, unsupported and incomplete coverage without guessing from an address",async()=>{
  for(const patch of [{chains:[{...scope,partial:true}]},{chains:[{...scope,seeded:false}]},
    {keys:[]},{keys:[{...key(3),key_type:"/cosmos.crypto.ed25519.PubKey"}]},
    {keys:[{...key(3),addr_key:new Uint8Array(16)}]}]){
    const r=await openPortfolio(setup({reply:()=>patch}).config);
    await assert.rejects(r.verifyAdr36(query,"x",sign(3,"x")),/key|index|supports/);
  }
})
