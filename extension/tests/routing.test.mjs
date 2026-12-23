import assert from "node:assert/strict";
import {createHash} from "node:crypto";
import {test} from "node:test";
import {openBroadcaster} from "../dist/sdk.js";
import {encode,decode} from "../dist/wire.js";

const api="https://edge.example";
const tx=Uint8Array.of(10,1,2,18,1,2,26,1,7);
const tx_hash=Uint8Array.from(createHash("sha256").update(tx).digest());
const validator=new Uint8Array(20).fill(9);
const admission={tx_hash,validator,target_height:44n,accepted_by:"proposer",attempts:1};
function broadcaster(request){
  return openBroadcaster({api,authorize:async()=>({Authorization:"Bearer ephemeral"}),request});
}

test("explicit delivery selection is separate from signing and has no read failover",async()=>{
  let calls=0;
  const client=broadcaster(async(url,opts)=>{
    assert.equal(opts.headers.Authorization,"Bearer ephemeral");
    assert.equal(opts.redirect,"error");
    assert.equal(opts.credentials,"omit");
    assert.equal(opts.cache,"no-store");
    const data=decode("TxRequest",opts.body);
    assert.equal(data.chain_id,4);
    assert.deepEqual(data.tx_bytes,tx);
    assert.equal(data.delivery,[1,0,2,3][calls++]);
    assert.equal(url,api+(data.delivery===3?"/v1/broadcast/direct":"/v1/broadcast"));
    return new Response(encode("TxResult",data.delivery===3?admission:{tx_hash,accepted_by:"sentry",attempts:1}));
  });
  for(const mode of [undefined,"sentry","reliable","proposer"]){
    const copy=tx.slice();
    const result=client.broadcast(4,copy,mode);
    copy.fill(1);
    assert.deepEqual((await result).tx_hash,tx_hash);
  }
  for(const unsupported of ["private","random","constructor",null,3]){
    await assert.rejects(client.broadcast(4,tx,unsupported),/delivery mode/);
  }
  await assert.rejects(client.broadcast(0,tx,"fast"),/chain/);
  assert.equal(calls,4);
});

test("proposer only never resends on a missing route or untrusted receipt",async()=>{
  for(const response of [null,{tx_hash},{...admission,attempts:2},{...admission,accepted_by:"following"},
    {...admission,validator:new Uint8Array(19)},{...admission,target_height:0n},
    {...admission,tx_hash:new Uint8Array(32)},{...admission,fallback:"no_schedule"}]){
    let calls=0;
    const c=broadcaster(async url=>{
      ++calls;
      assert.equal(url,api+"/v1/broadcast/direct");
      return response?new Response(encode("TxResult",response)):new Response(null,{status:503});
    });
    await assert.rejects(c.broadcast(1,tx,"proposer"),/HTTP 503|receipt|broadcast hash/);
    assert.equal(calls,1);
  }
});

test("a committed execution result is distinct from CheckTx and bound to chain and hash",async()=>{
  for(const status of [401,404,503]){
    const client=broadcaster(async()=>new Response(null,{status}));
    await assert.rejects(client.inclusion(1,tx_hash),new RegExp("HTTP "+status));
  }
  for(const [overrides,error] of [[{},false],[{chain_id:2},true],[{tx_hash:new Uint8Array(32)},true],[{height:0n},true]]){
    const c=broadcaster(async(url,opts)=>{
      assert.equal(url,api+"/v1/tx/stream");
      assert.deepEqual(decode("TxWatchRequest",opts.body),{chain_id:1,tx_hash});
      const data=encode("TxSummary",{chain_id:1,tx_hash,height:45n,code:4,...overrides});
      return new Response(": ok\n\nevent: included\ndata: "+Buffer.from(data).toString("base64")+"\n\n",
        {headers:{"Content-Type":"text/event-stream"}});
    });
    const pending=c.inclusion(1,tx_hash);
    if(error)await assert.rejects(pending,/Mismatched/);
    else {
      const result=await pending;
      assert.equal(result.code,4);assert.equal(result.height,45n);
    }
  }
});
