// Run from each external probe host after building extension/dist. Use only
// synthetic accounts. A single curl process reuses the HTTP/3 connection.
import {spawnSync} from "node:child_process";
import {mkdtempSync,readFileSync,rmSync,writeFileSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {createHash} from "node:crypto";
import {decode,encode,unhex} from "../extension/dist/wire.js";

const {PROBE_ORIGIN, PROBE_REGION, PROBE_TOKEN_FILE, PROBE_KEY="00".repeat(16),
  PROBE_COUNT="100", PROBE_HISTORY, PROBE_SEQ="0", PROBE_DICT="0"} = process.env;
function assert(condition,why) {if (!condition) throw new Error(why)}
const url=new URL(PROBE_ORIGIN);
assert(url.protocol==="https:" && url.origin===PROBE_ORIGIN && /^[A-Za-z0-9_-]{1,32}$/.test(PROBE_REGION||""),
  "Set PROBE_REGION and PROBE_ORIGIN to a label and a bare HTTPS origin");
const count=Number(PROBE_COUNT);
assert(Number.isInteger(count) && count>0 && count<=300,"Set PROBE_COUNT to 1–300 samples");
const history=Boolean(PROBE_HISTORY);
const key=unhex(PROBE_KEY);
assert(key.length===16 && (!history || /^[a-f0-9]{64}$/.test(PROBE_HISTORY)),"Invalid synthetic key or digest");
const root=mkdtempSync(join(tmpdir(),"cosmos-probe-"));
try {
  const options=["--disable","--config","-","--silent","--show-error","--http3-only","--rate","2/s",
    "--max-time","8","--max-filesize","8388608","--proto","=https","--compressed",
    "--write-out","%{response_code} %{http_version} %{time_total} %{size_download} %{num_connects}\\n"];
  let config="";
  if (!history) {
    const body=encode("SyncRequest",{addr_keys:[key],include_journeys:true,include_history:true,
      known_global_seq:BigInt(PROBE_SEQ),known_denom_dict_ver:Number(PROBE_DICT)});
    writeFileSync(join(root,"request"),body);
    options.push("--data-binary","@"+join(root,"request"),"--header","Content-Type: application/x-protobuf");
    if(PROBE_TOKEN_FILE){
      const bearer=readFileSync(PROBE_TOKEN_FILE,"utf8").trim();
      assert(/^v1\.read\.\d+\.[a-f0-9]{32}\.[a-f0-9]{64}$/.test(bearer),"Invalid read token");
      config+='header = "Authorization: Bearer '+bearer+'"\n';
    }
  }
  const endpoint=url.origin+(history?"/history/"+PROBE_HISTORY+".pb.zst":"/v1/sync");
  for(let i=0;i<=count;i++)options.push("--output",join(root,String(i)),endpoint);
  const child=spawnSync("curl",options,{input:config,encoding:"utf8",timeout:Math.max(30000,count*9000)});
  assert(child.status===0,"HTTP/3 probe failed. Verify curl HTTP/3 support, connectivity, and TLS.");
  const rows=child.stdout.trim().split("\n");
  assert(rows.length===count+1,"Missing probe result");
  let last=BigInt(PROBE_SEQ);
  const results=rows.map((line,i)=>{
    const [status,protocol,seconds,bytes,connections]=line.split(" ").map(Number);
    assert(status===200 && protocol===3,"Unsuccessful HTTP/3 response at sample "+i);
    const data=readFileSync(join(root,String(i)));
    if(history) {
      assert(createHash("sha256").update(data).digest("hex")===PROBE_HISTORY,"Wrong history object");
      assert(decode("HistoryBucket",data).entries.length===50,"Incorrect bucket size");
    } else {
      const r=decode("SyncResponse",data);
      assert(r.global_seq>=last && r.global_seq>0n,"Watermark regressed on sample "+i);
      assert(r.chains.every(c=>key.every((x,i)=>x===c.addr_key[i])),"Unexpected address");
      assert(!r.degraded_chains.length,"Degraded chain");
      last=r.global_seq;
    }
    return {ms:seconds*1000,bytes,connections};
  });
  const cold=results.shift();
  const samples=results.map(r=>r.ms).sort((a,b)=>a-b);
  const percentile=p=>samples[Math.ceil(samples.length*p)-1];
  const p50=percentile(.5),p99=percentile(.99);
  const goal=history?p99<25:p50<20 && p99<50;
  console.log(JSON.stringify({region:PROBE_REGION,operation:history?"history":PROBE_SEQ==="0"?"full":"delta",
    http:3,cold_ms:cold.ms,p50_ms:p50,p99_ms:p99,reconnects:results.reduce((t,r)=>t+r.connections,0),
    count,goal,samples_ms:samples}));
  if(!goal)process.exitCode=1;
} finally {rmSync(root,{recursive:true,force:true})}
