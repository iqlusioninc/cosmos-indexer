/** One synthetic SDK transaction from a Go SimApp. No external endpoints. */
import assert from "node:assert/strict";
import {spawn} from "node:child_process";
import {randomBytes,createHmac} from "node:crypto";
import {once} from "node:events";
import {mkdtempSync,rmSync,writeFileSync} from "node:fs";
import {createServer} from "node:net";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {setTimeout as wait} from "node:timers/promises";
import {Client} from "../src/client.ts";
import {fromBase64,Pending,reviewSigned} from "../src/relay.ts";

const chunks=[];
for await (const chunk of process.stdin)chunks.push(chunk);
const {plan,signed,node}=JSON.parse(Buffer.concat(chunks).toString());
assert.match(node,/^http:\/\/127\.0\.0\.1:\d+$/);
const tx=fromBase64(signed);
const fee=reviewSigned(plan,tx);
assert.equal(fee.amount,"1");
assert.equal(fee.denom,"stake");
assert.throws(()=>reviewSigned({...plan,fee:{...plan.fee,amount:"2"}},tx));
const server=createServer();
server.listen(0,"127.0.0.1");
await once(server,"listening");
const port=String(server.address().port);
server.close();
await once(server,"close");
const api="http://127.0.0.1:"+port;
const work=mkdtempSync(join(tmpdir(),"relay-"));
const key=randomBytes(32);
function auth(scope){
  const claims=["v1",scope,Math.floor(Date.now()/1000)+60,randomBytes(16).toString("hex")].join(".");
  return {Authorization:"Bearer "+claims+"."+createHmac("sha256",key).update(claims).digest("hex")};
}
let child,closed;
try{
  writeFileSync(join(work,"key"),key.toString("hex"),{mode:0o600});
  writeFileSync(join(work,"nodes"),JSON.stringify({[plan.chain_id]:node}),{mode:0o600});
  child=spawn("target/debug/cosmos-edge",["serve"],{env:{
    PATH:process.env.PATH, EDGE_PORT:port, EDGE_DB:join(work,"db"),
    EDGE_SENTRIES:join(work,"nodes"),EDGE_TOKEN_KEY_FILE:join(work,"key")
  },stdio:["pipe","pipe","inherit"]});
  closed=once(child,"close");
  const start=await Promise.race([once(child.stdout,"data"),closed.then(()=>[])]);
  assert.equal(String(start[0]).trim(),"0");
  child.stdin.write(Buffer.alloc(12));
  const signal=AbortSignal.timeout(10000);
  for(let attempt=0;;attempt++){
    const check=await fetch(api+"/healthz",{signal}).catch(()=>null);
    if(check?.ok)break;
    assert.ok(attempt<150,"edge failed to start");
    await wait(10);
  }
  const readonly=new Client({api},{},async()=>auth("read"));
  await assert.rejects(readonly.submit(plan.chain_id,tx,true,signal),/HTTP 401/);
  const client=new Client({api},{},async scope=>auth(scope));
  const simulation=await client.submit(plan.chain_id,tx,true,signal);
  assert.ok(simulation.gas_used>0n && simulation.gas_used<=fee.gas);
  const pending=new Pending();
  const hash=await pending.broadcast(client,plan.chain_id,tx,new Map(),signal);
  assert.equal(pending.records.size,1);
  assert.match(hash,/^[a-f0-9]{64}$/);
  console.log(plan.message["@type"].split(".").at(-1),"reviewed, simulated with a masked signature and accepted by CheckTx");
}finally{
  if(child && child.exitCode===null){child.kill();await closed;}
  rmSync(work,{recursive:true,force:true});
}
