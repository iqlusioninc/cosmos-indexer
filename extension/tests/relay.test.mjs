import test from "node:test";
import assert from "node:assert/strict";
import {ibcBody,signRelay,reviewSigned,Pending,packetReference} from "../dist/relay.js";
import {hex,variable,decode,encode} from "../dist/wire.js";
import {Client} from "../dist/client.js";

const signer="cosmos1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqnrql8a";
const packet={source_port:"transfer",source_channel:"channel-141",destination_port:"transfer",
  destination_channel:"channel-0",sequence:"42",data:"YWJj",timeout_timestamp:"0",
  timeout_height:{revision_number:"1",revision_height:"1111"}};
const plan={chain_id:1,network:"cosmoshub-4",message:{"@type":"/ibc.core.channel.v1.MsgTimeout",
  signer,packet,proof_height:packet.timeout_height,proof_unreceived:"AQ==",next_sequence_recv:"42"}};
const join=(...items)=>Uint8Array.from(items.flatMap(i=>Array.from(i)));
const blob=(tag,b)=>join([tag*8+2],variable(BigInt(b.length)),b);
const str=(tag,s)=>blob(tag,new TextEncoder().encode(s));
const num=(tag,n)=>join([tag*8],variable(BigInt(n)));
const info=blob(1,join(blob(2,blob(1,num(1,1))),num(3,123)));
const coin=blob(1,join(str(1,"uatom"),str(2,"1999")));
const fee=blob(2,join(coin,num(2,500000)));
const auth=join(info,fee);

test("DIRECT signature covers exactly one reviewed message and an explicit fee",async()=>{
  const bytes=await signRelay(plan,auth,7n,async(address,doc)=>{
    assert.equal(address,signer);
    assert.equal(doc.chainId,"cosmoshub-4");
    assert.equal(doc.accountNumber,7n);
    assert.equal(hex(doc.bodyBytes),hex(ibcBody(plan)));
    assert.deepEqual(doc.authInfoBytes,auth);
    return new Uint8Array(64).fill(8);
  });
  assert.deepEqual(reviewSigned(plan,bytes),{denom:"uatom",amount:"1999",gas:500000n,sequence:123n});
  assert.throws(()=>reviewSigned(plan,join(bytes,blob(3,new Uint8Array(64)))),/repeated/);
  const altered=structuredClone(plan);
  altered.message.packet.destination_channel="channel-1";
  assert.throws(()=>reviewSigned(altered,bytes),/differs/);
  const extra=join(blob(1,join(ibcBody(plan),str(2,"memo"))),blob(2,auth),blob(3,new Uint8Array(64)));
  assert.throws(()=>reviewSigned(plan,extra),/differs/);
  const priced={...plan,fee:{denom:"uatom",amount:"1999",gas_limit:"500000"}};
  assert.equal(reviewSigned(priced,bytes).gas,500000n);
  for(const change of [{amount:"2000"},{denom:"uother"},{gas_limit:"499999"}]){
    assert.throws(()=>reviewSigned({...priced,fee:{...priced.fee,...change}},bytes),/differs/);
  }
  await assert.rejects(signRelay(plan,auth,7n,async()=>new Uint8Array(64)),/signature/);
  const never=async()=>{throw new Error("should not sign")};
  await assert.rejects(signRelay(plan,join(auth,fee),7n,never),/repeated/);
  await assert.rejects(signRelay(plan,join(info,blob(2,join(coin,coin,num(2,9)))),7n,never),/repeated/);
  await assert.rejects(signRelay(plan,join(info,blob(2,coin)),7n,never),/gas/);
  await assert.rejects(signRelay(plan,join(info,blob(2,join(coin,num(2,5),str(3,signer)))),7n,never),/Unexpected/);
});

test("only broadcast sends a usable signature and the signed input stays intact",async()=>{
  for(const len of [64,65]){
    const signed=await signRelay(plan,auth,7n,async()=>new Uint8Array(len).fill(0x42));
    const original=signed.slice();
    const placeholder=join(blob(1,ibcBody(plan)),blob(2,auth),blob(3,new Uint8Array(len)));
    const hash=new Uint8Array(await crypto.subtle.digest("SHA-256",signed));
    const calls=[];
    const client=new Client({api:"https://test.invalid"},{},undefined,async (url,opts)=>{
      const tx=decode("TxRequest",opts.body);
      calls.push([new URL(url).pathname,hex(tx.tx_bytes)]);
      return new Response(encode("TxResult",{gas_used:250000n,tx_hash:hash}));
    });
    const signal=new AbortController().signal;
    await client.submit(1,signed,true,signal);
    assert.deepEqual(calls,[["/v1/simulate",hex(placeholder)]]);
    assert.deepEqual(signed,original);
    await client.submit(1,signed,false,signal);
    assert.deepEqual(calls[1],["/v1/broadcast",hex(original)]);
    await assert.rejects(client.submit(1,join(signed,blob(3,new Uint8Array(len))),true,signal),/repeated/);
    assert.equal(calls.length,2);
  }
});

test("classic receive, acknowledgement and unordered timeout have distinct encodings",()=>{
  const receive=structuredClone(plan),ack=structuredClone(plan),bad=structuredClone(plan);
  receive.message["@type"]="/ibc.core.channel.v1.MsgRecvPacket";
  receive.message.proof_commitment="AQ==";
  ack.message["@type"]="/ibc.core.channel.v1.MsgAcknowledgement";
  ack.message.acknowledgement="YQ==";
  ack.message.proof_acked="AQ==";
  const bodies=[receive,ack,plan].map(p=>hex(ibcBody(p)));
  assert.equal(new Set(bodies).size,3);
  bad.message.next_sequence_recv="0";
  assert.throws(()=>ibcBody(bad),/sequence/);
  bad.message["@type"]="/cosmos.bank.v1beta1.MsgSend";
  assert.throws(()=>ibcBody(bad),/Unsupported/);
});

test("optimistic overlay is cleared on CheckTx errors, inclusion and expiry",async()=>{
  const pending=new Pending(),signal=new AbortController().signal,tx=new Uint8Array([1,2,3]);
  const effects=new Map([["atom",-3n]]);
  const broadcast=code=>pending.broadcast({submit:async()=>({code})},1,tx,effects,signal);
  await assert.rejects(broadcast(1),/rejected/);
  assert.equal(pending.estimate("atom",15n),15n);
  const hash=await broadcast(0);
  assert.equal(pending.estimate("atom",15n),12n);
  await assert.rejects(broadcast(0),/pending/);
  pending.reconcile({history:[{entries:[{chain_id:2,tx_hash:Buffer.from(hash,"hex")}]}]});
  assert.equal(pending.estimate("atom",15n),12n);
  pending.reconcile({history:[{entries:[{chain_id:1,tx_hash:Buffer.from(hash,"hex")}]}]});
  assert.equal(pending.estimate("atom",12n),12n);
  await broadcast(0);
  pending.reconcile({history:[]},Date.now()+92000);
  assert.equal(pending.records.size,0);
});
test("export requires unresolved packet references from the correct stage",()=>{
  const j={ibc_id:new TextEncoder().encode("ibc/1/transfer/channel-141/42"),
    ibc_send_height:22n,ibc_send_tx:"ef".repeat(32),stage:"IBC_IN_FLIGHT"};
  const packet=packetReference(j);
  assert.deepEqual(packet,{source_id:1,channel:"channel-141",sequence:"42",
    packet:{height:"22",hash:j.ibc_send_tx},ack:null});
  for(const stage of ["TIMED_OUT","REFUNDED","AWAITING_ACK","COMPLETED","ACKNOWLEDGED"]){
    assert.equal(packetReference({...j,stage}),undefined);
  }
  for(const stage of ["COMPLETED","AWAITING_REFUND"]){
    const ack={...j,stage,ibc_ack_height:500n,ibc_ack_tx:"bd".repeat(32)};
    assert.deepEqual(packetReference(ack).ack,{height:"500",hash:ack.ibc_ack_tx});
    assert.equal(packetReference({...ack,ibc_acknowledged:true}),undefined);
  }
});
