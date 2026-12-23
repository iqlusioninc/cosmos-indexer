// Loopback-only TCP capacity test. Run against an isolated, unprotected test
// server with an active private heartbeat and a sufficiently high fd limit.
import http from "node:http";
import {setTimeout as pause} from "node:timers/promises";
import {randomBytes} from "node:crypto";
import {readFileSync} from "node:fs";
import {isMainThread,parentPort,Worker} from "node:worker_threads";
import {decode,encode,unhex} from "../extension/src/wire.ts";

const requested=Number(process.env.CONNECTIONS??50000);
const port=Number(process.env.EDGE_PORT??8080);
const hold=Number(process.env.HOLD_SECONDS??30);
const hot=Number(process.env.HOT_STREAMS??0);
const keys=process.env.BENCH_KEYS?readFileSync(process.env.BENCH_KEYS):null;
if(keys && keys.length!==16*requested)throw new Error("Unexpected synthetic key count");
const owner=i=>keys?keys.subarray(16*i,16*i+16):randomBytes(16);
const hub=keys?owner(0):unhex("4d7ade3dcf34a76b044836df26453f24");
const notified=new Set();
let measuring=false;
if(!Number.isInteger(hot)||hot<0||hot>requested||hot>0 && hold<6)
  throw new Error("Choose 0 to CONNECTIONS hot streams with at least six seconds of hold time");
if(!Number.isInteger(requested)||requested<1||requested>50000||!Number.isInteger(hold)||hold<1)
  throw new Error("Invalid connection count or duration");
const all=new Set();
let accepted=0,closed=0,events=0,stopping=false;
function open(i){
  const body=encode("SyncRequest",{addr_keys:[i<hot?hub:owner(i)]});
  return new Promise((resolve,reject)=>{
    const request=http.request({host:"127.0.0.1",port,localAddress:"127.0.0."+(1+Math.floor(i/15000)),
      path:"/v1/stream",method:"POST",agent:false,headers:{"Content-Type":"application/x-protobuf",
      "Content-Length":body.length}},res=>{
      if(res.statusCode!==200 || !res.headers["content-type"]?.startsWith("text/event-stream")){
        reject(new Error("Expected SSE, got "+res.statusCode));return;
      }
      accepted++;
      res.on("data",chunk=>{
        if(chunk.includes("event: sync")){
          events++;
          if(measuring && i<hot)notified.add(i);
        }
      });
      res.on("error",()=>{});
      resolve();
    });
    all.add(request);
    request.setTimeout(35000,()=>request.destroy(new Error("Idle stream")));
    request.on("error",reject);
    request.on("close",()=>{
      all.delete(request);
      if(!stopping){closed++;reject(new Error("Stream closed before admission"))}
    });
    request.end(body);
  });
}
async function syncs(count){
  const times=[];
  const start=performance.now();
  let last=0n;
  for(let i=0;i<count;i++){
    const account=keys?owner((i*2039)%requested):hub;
    const full=encode("SyncRequest",{addr_keys:[account],include_history:true,include_journeys:true});
    const time=performance.now();
    const response=await fetch("http://127.0.0.1:"+port+"/v1/sync",{
      method:"POST",body:full,headers:{"Content-Type":"application/x-protobuf"},
      signal:AbortSignal.timeout(5000),redirect:"error"});
    if(!response.ok)throw new Error("Sync returned "+response.status);
    const result=decode("SyncResponse",new Uint8Array(await response.arrayBuffer()));
    if(result.status!==2 || result.global_seq<last || !result.chains.some(c=>c.balances.length))
      throw new Error("Missing or stale portfolio");
    if(keys && result.chains.length!==25)throw new Error("Missing chains");
    last=result.global_seq;
    times.push(performance.now()-time);
    await pause(Math.max(0,start+(i+1)*hold*1000/count-performance.now()));
  }
  times.sort((a,b)=>a-b);
  const p=percent=>times[Math.ceil(count*percent/100)-1];
  return {full_reads:times.length,p50_ms:p(50),p99_ms:p(99),max_ms:times.at(-1)};
}
async function mixedLoad(){
  // Retain the original 100 samples on the subscriber event loop. A second
  // JS isolate can measure the same endpoint without dispatching any SSE.
  const probe=new Worker(new URL(import.meta.url));
  const independent=new Promise((resolve,reject)=>{
    let report;
    probe.once("message",m=>{report=m});
    probe.once("error",reject);
    probe.once("exit",code=>{
      if(code===0 && report)resolve(report);
      else reject(new Error("Independent HTTP probe failed"));
    });
  });
  const [main,isolated]=await Promise.all([syncs(100),independent]);
  return {hot,notified:notified.size,...main,independent:isolated};
}
if(!isMainThread){
  parentPort.postMessage(await syncs(20*hold));
}else{
  const start=performance.now();
  try{
    for(let offset=0;offset<requested;offset+=200){
      await Promise.all(Array.from({length:Math.min(requested-offset,200)},(_,i)=>open(offset+i)));
      if(closed)throw new Error("Stream dropped during ramp");
    }
    const ramp_ms=performance.now()-start;
    measuring=true;
    const traffic=hot?await mixedLoad():await pause(hold*1000);
    console.log(JSON.stringify({requested,accepted,open:all.size,closed,events,ramp_ms,hold_seconds:hold,traffic}));
    if(closed || all.size!==requested || accepted!==requested || notified.size!==hot)process.exitCode=1;
  }finally{
    stopping=true;
    for(const req of all)req.destroy();
  }
}
