// Loopback-only TCP capacity test. Run against an isolated, unprotected test
// server with an active private heartbeat and a sufficiently high fd limit.
import http from "node:http";
import {setTimeout as pause} from "node:timers/promises";
import {randomBytes} from "node:crypto";
import {encode} from "../extension/dist/wire.js";

const requested=Number(process.env.CONNECTIONS??50000);
const port=Number(process.env.EDGE_PORT??8080);
const hold=Number(process.env.HOLD_SECONDS??30);
if(!Number.isInteger(requested)||requested<1||requested>50000||!Number.isInteger(hold)||hold<1)
  throw new Error("Invalid connection count or duration");
const all=new Set();
let accepted=0,closed=0,events=0,stopping=false;
function open(i){
  const body=encode("SyncRequest",{addr_keys:[randomBytes(16)]});
  return new Promise((resolve,reject)=>{
    const request=http.request({host:"127.0.0.1",port,localAddress:"127.0.0."+(1+Math.floor(i/15000)),
      path:"/v1/stream",method:"POST",agent:false,headers:{"Content-Type":"application/x-protobuf",
      "Content-Length":body.length}},res=>{
      if(res.statusCode!==200 || !res.headers["content-type"]?.startsWith("text/event-stream")){
        reject(new Error("Expected SSE, got "+res.statusCode));return;
      }
      accepted++;
      res.on("data",chunk=>{if(chunk.includes("event: sync"))events++});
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
const start=performance.now();
try{
  for(let offset=0;offset<requested;offset+=200){
    await Promise.all(Array.from({length:Math.min(requested-offset,200)},(_,i)=>open(offset+i)));
    if(closed)throw new Error("Stream dropped during ramp");
  }
  const ramp_ms=performance.now()-start;
  await pause(hold*1000);
  console.log(JSON.stringify({requested,accepted,open:all.size,closed,events,ramp_ms,hold_seconds:hold}));
  if(closed || all.size!==requested || accepted!==requested)process.exitCode=1;
}finally{
  stopping=true;
  for(const req of all)req.destroy();
}
