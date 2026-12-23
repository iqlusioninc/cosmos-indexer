import test from "node:test";
import assert from "node:assert/strict";
import {prepare,inspectPacket} from "../dist/planner.js";

const sender="cosmos1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqnrql8a";
const receiver="osmo1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqmcn030";
const config={relayHost:true,chains:{
  1:{network:"cosmoshub-4",hrp:"cosmos",channels:{"transfer/channel-141":2}},
  2:{network:"osmosis-1",hrp:"osmo",channels:{"transfer/channel-0":1}},
}};
function pair(action){
  const received=action==="recv";
  const signer=received?receiver:sender;
  const record={source_id:1,channel:"channel-141",sequence:"42",packet:{height:"48",hash:"ab".repeat(32)},
    ack:action==="ack"?{height:"50",hash:"cd".repeat(32)}:null};
  const denom=received?"uosmo":"uatom";
  const request={action,record,signer,gas:"200000",fee:"2100"+denom};
  const transfer={sender,receiver,amount:"10000",denom:"uatom"};
  const packet={source_port:"transfer",source_channel:"channel-141",destination_port:"transfer",
    destination_channel:"channel-0",sequence:"42",data:btoa(JSON.stringify(transfer)),timeout_timestamp:"0",
    timeout_height:{revision_number:"1",revision_height:"1010"}};
  const height={revision_number:"1",revision_height:"998"};
  const type={recv:"MsgRecvPacket",ack:"MsgAcknowledgement",timeout:"MsgTimeout"}[action];
  const proof={recv:{proof_commitment:"AQ=="},ack:{proof_acked:"AQ==",acknowledgement:"AQ=="},
    timeout:{proof_unreceived:"AQ==",next_sequence_recv:"42"}}[action];
  const chain_id=received?2:1;
  const plan={chain_id,network:config.chains[chain_id].network,fee:{amount:"2100",denom,gas_limit:"200000"},
    message:{"@type":"/ibc.core.channel.v1."+type,packet,signer,proof_height:height,...proof}};
  return {request,plan,transfer};
}
test("an advisory packet check only accepts the selected route and never sends signing inputs",async()=>{
  const {request:{record}}=pair("recv");
  const observation={state:"timeout_reached",action:"timeout",source:"cosmoshub-4",destination:"osmosis-1",
    source_height:"104",destination_height:"72",signing_network:"cosmoshub-4",proof_verified:false};
  const text=await inspectPacket(config,record,async(name,data)=>{
    assert.deepEqual(data,{action:"status",record});
    return {status:observation};
  });
  assert.match(text,/timeout proof on cosmoshub-4/);
  for(const change of [{destination:"other"},{action:"recv"},{source_height:"-1"},{proof_verified:true}]){
    await assert.rejects(inspectPacket(config,record,async()=>({status:{...observation,...change}})));
  }
});

test("one-shot helper creates a single unsigned packet, including an explicit fee",async()=>{
  for(const action of ["recv","ack","timeout"]){
    const {request,plan,transfer}=pair(action);
    let count=0;
    const result=await prepare(config,request,async(name,data)=>{
      assert.equal(name,"org.iqlusion.cosmos_indexer_relay");
      assert.deepEqual(data,request);
      count++;
      return {plan};
    });
    assert.equal(count,1);
    assert.deepEqual(result.plan,plan);
    assert.deepEqual(result.transfer,transfer);
    const {body,auth_info,signatures}=result.unsigned;
    assert.deepEqual(body.messages,[plan.message]);
    assert.equal(body.memo,"");
    assert.deepEqual(signatures,[]);
    assert.deepEqual(auth_info.signer_infos,[]);
    assert.deepEqual(auth_info.fee.amount,[{amount:"2100",denom:plan.fee.denom}]);
    assert.equal(auth_info.fee.gas_limit,request.gas);
    assert.equal(auth_info.fee.granter,"");
  }
});
test("changed plans and altered routes never produce a signing file",async()=>{
  for(const corrupt of [
    p=>p.fee.amount="2101",p=>p.fee.gas_limit="200100",p=>p.fee.denom="stake",
    p=>p.message.packet.source_channel="channel-1",p=>p.message.packet.sequence="43",
    p=>p.message.packet.destination_channel="channel-17",p=>p.message.signer=sender,
    p=>p.message.packet.timeout_height.extra=true,p=>p.message.packet.source_port="other",
    p=>p.chain_id=1,p=>p.network="osmosis-2",p=>p.message["@type"]="/ibc.core.channel.v1.MsgTimeout",
    p=>p.message.extra=true,p=>p.message.proof_commitment="",p=>p.message.packet.data="YQ=="
  ]){
    const {request,plan}=pair("recv");
    corrupt(plan);
    await assert.rejects(prepare(config,request,async()=>({plan})));
  }
});
test("prevent invalid helper requests and display only known failure categories",async()=>{
  const {request}=pair("recv");
  let calls=0;
  const helper=async()=>{calls++;return {error:"early"};};
  for(const edits of [{signer:sender},{action:"ack"},{fee:"1"},{gas:"0"},{gas:String(2n**64n)}])
    await assert.rejects(prepare(config,{...request,...edits},helper));
  await assert.rejects(prepare({...config,relayHost:false},request,helper));
  assert.equal(calls,0);
  await assert.rejects(prepare(config,request,helper),/timeout/);
  assert.equal(calls,1);
  await assert.rejects(prepare(config,request,async()=>({error:"private upstream message"})),/Could not verify/);
  await assert.rejects(prepare(config,request,async()=>{throw Error("path");}),/unavailable/);
});
