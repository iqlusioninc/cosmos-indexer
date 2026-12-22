// Two local Rust readers get the same first frame. Then only one continues
// receiving heartbeats and frames. Measure from the last primary heartbeat.
import assert from "node:assert/strict";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {mkdtempSync,rmSync} from "node:fs";
import {createServer} from "node:net";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {createInterface} from "node:readline";
import {Client} from "../dist/client.js";
import {empty} from "../dist/portfolio.js";
import {encode,unsigned} from "../dist/wire.js";

const root=mkdtempSync(join(tmpdir(),"edge-regions-"));
const children=[];
const key=new Uint8Array(16).fill(22);

async function region(name){
  const server=createServer();
  server.listen(0,"127.0.0.1");
  await once(server,"listening");
  const port=String(server.address().port);
  server.close();
  await once(server,"close");
  const child=spawn("target/debug/cosmos-edge",["serve"],{env:{
    PATH:process.env.PATH,EDGE_PORT:port,EDGE_DB:join(root,name)
  },stdio:["pipe","pipe","inherit"]});
  children.push({child,exit:once(child,"close")});
  const lines=createInterface({input:child.stdout})[Symbol.asyncIterator]();
  assert.equal((await lines.next()).value,"0");
  let seq=0n;
  function beat(){
    const msg=Buffer.alloc(12);
    msg.writeBigUInt64BE(seq,4);
    child.stdin.write(msg);
  }
  async function advance(){
    seq++;
    const amount=new Uint8Array(16);
    amount[15]=Number(seq);
    const frame=Buffer.from(encode("BlockFrame",{global_seq:seq,chain_id:1,height:seq,
      changes:[{addr_key:key,chain_id:1,balances:[{denom_id:1,amount}]}]}));
    const len=Buffer.alloc(4);
    len.writeUInt32BE(frame.length);
    child.stdin.write(Buffer.concat([len,frame]));
    assert.equal((await lines.next()).value,String(seq));
    beat();
  }
  await advance();
  return {beat,advance,url:"http://127.0.0.1:"+port};
}

let timer;
try{
  const primary=await region("first"),backup=await region("second");
  timer=setInterval(backup.beat,500);
  let state=empty({id:"local",network:primary.url,keys:[key],privateMode:false});
  const cache={load:async()=>state,commit:async s=>{state=s;return true;}};
  const paints=[],failures=[],requests=[];
  const controller=new AbortController();
  const signal=AbortSignal.any([controller.signal,AbortSignal.timeout(14000)]);
  let cutoff;
  const client=new Client({api:primary.url,backup:backup.url},cache,undefined,async (url,opts)=>{
    const response=await fetch(url,opts);
    requests.push([url,response.status]);
    if(url===primary.url+"/v1/stream" && response.ok && !cutoff){
      primary.beat();
      cutoff=performance.now();
      await backup.advance();
    }
    if(url===backup.url+"/v1/stream" && response.ok)await backup.advance();
    return response;
  });
  await client.watch(state,signal,s=>{
    assert.equal(unsigned([...s.balances.values()][0].value.amount),s.seq);
    paints.push([Number(s.seq),performance.now()]);
    if(s.seq===3n)controller.abort();
  },reason=>failures.push(reason));
  assert.deepEqual(paints.map(p=>p[0]),[1,2,3]);
  assert.ok(failures.length>=1);
  assert.ok(requests.some(([u,status])=>u===primary.url+"/v1/sync" && status===503));
  assert.equal((await fetch(primary.url+"/healthz")).status,503);
  const drain=Math.round(paints[1][1]-cutoff);
  console.log("Primary heartbeat stopped. Fresh backup balance in",drain,"ms, next SSE update observed.");
  assert.ok(drain>0 && drain<10000);
}finally{
  clearInterval(timer);
  for(const {child,exit} of children){
    if(child.exitCode===null)child.kill();
    await exit;
  }
  rmSync(root,{recursive:true,force:true});
}
