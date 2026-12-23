// Real edge, real mTLS gateways. By default all consensus and transaction
// handlers are synthetic. tools/routing_gaia.py supplies disposable Gaia nodes.
import assert from "node:assert/strict";
import {spawn,execFile,execFileSync} from "node:child_process";
import {promisify} from "node:util";
import {randomBytes,createHash,createHmac} from "node:crypto";
import {once} from "node:events";
import {mkdtempSync,writeFileSync,readFileSync,renameSync,rmSync} from "node:fs";
import {createServer as httpServer} from "node:http";
import {createServer as h2} from "node:http2";
import {get as tlsGet} from "node:https";
import {createServer} from "node:net";
import {join} from "node:path";
import {tmpdir} from "node:os";
import {setTimeout as wait} from "node:timers/promises";
import {openBroadcaster} from "../src/sdk.ts";
import {encode,hex} from "../src/wire.ts";

const root=mkdtempSync(join(tmpdir(),"cosmos-routing-"));
const children=[],servers=[],sockets=new Set();
let pulse;
const key=randomBytes(32);
const hash=tx=>createHash("sha256").update(tx).digest("hex");
const local=port=>"http://127.0.0.1:"+port;
const file=name=>join(root,name);
const save=(name,data)=>{writeFileSync(file(name),data,{mode:0o600});return file(name);};
const json=(name,data)=>save(name,JSON.stringify(data));
const deadline=Date.now()+110000;
async function until(fn,message,ms=6500){
  const end=Math.min(deadline,Date.now()+ms);
  while(Date.now()<end){
    for(const child of children)assert.equal(child.exitCode,null,"child process stopped");
    const value=await fn();
    if(value)return value;
    await wait(25);
  }
  throw new Error(message);
}
async function listen(server){
  servers.push(server);
  server.on("connection",socket=>{sockets.add(socket);socket.on("close",()=>sockets.delete(socket));});
  server.listen(0,"127.0.0.1");
  await once(server,"listening");
  return server.address().port;
}
async function freePort(){
  const s=createServer();
  const port=await listen(s);
  s.close();
  await once(s,"close");
  return port;
}
function certs(){
  const run=(...args)=>execFileSync("openssl",args,{cwd:root,stdio:"pipe"});
  const key=["-newkey","ec","-pkeyopt","ec_paramgen_curve:P-256","-nodes"];
  run("req","-x509",...key,"-keyout","ca.key","-out","ca.pem","-days","2","-subj","/CN=local-routing-lab",
    "-addext","basicConstraints=critical,CA:TRUE");
  for(const name of ["server","client"]){
    run("req","-new",...key,"-keyout",name+".key","-out","req","-subj","/CN="+name);
    save("ext","basicConstraints=critical,CA:FALSE\nsubjectAltName=IP:127.0.0.1\nextendedKeyUsage="+name+"Auth\n");
    run("x509","-req","-in","req","-CA","ca.pem","-CAkey","ca.key","-CAcreateserial","-out","leaf","-days","2","-extfile","ext");
    save(name+".pem",Buffer.concat([readFileSync(file("leaf")),readFileSync(file(name+".key"))]));
  }
}
function processFor(name,args,env){
  const proc=spawn("target/debug/cosmos-"+name,args,{env:{PATH:process.env.PATH,TOKIO_WORKER_THREADS:"2",...env},stdio:["pipe","pipe","inherit"]});
  children.push(proc);
  proc.stdin.on("error",()=>{});
  return proc;
}
function auth(scope="relay"){
  const claims=["v1",scope,Math.floor(Date.now()/1000)+120,randomBytes(16).toString("hex")].join(".");
  return {Authorization:"Bearer "+claims+"."+createHmac("sha256",key).update(claims).digest("hex")};
}
async function setup({network,nodes,sentry,backup,ws,replica}){
  certs();
  const gateways=[];
  for(const [i,{address,rpc}] of nodes.entries()){
    assert.match(rpc,/^http:\/\/127\.0\.0\.1:\d+$/);
    const port=await freePort();
    const config=json("gateway"+i+".json",{network,listen:"127.0.0.1:"+port,validator:address,comet:rpc,
      client_ca_pem:file("ca.pem"),server_pem:file("server.pem"),requests_per_second:50,max_block_age_ms:20000});
    const check=path=>promisify(execFile)("target/debug/cosmos-tx-gateway",["--check",path],{
      env:{PATH:process.env.PATH,TOKIO_WORKER_THREADS:"2"},timeout:5000});
    assert.match((await check(config)).stdout,/Active validator verified at height [1-9]/);
    if(i===0){
      const incorrect=json("wrong-id.json",{...JSON.parse(readFileSync(config,"utf8")),validator:nodes[1].address});
      await assert.rejects(check(incorrect),/expected active local validator/);
    }
    processFor("tx-gateway",[config],{});
    gateways.push({validator:address,origin:"https://127.0.0.1:"+port,ca_pem:file("ca.pem")});
  }
  assert.match(sentry,/^http:\/\/127\.0\.0\.1:\d+$/);
  const routes=json("routes.json",{client_pem:file("client.pem"),chains:[{
    chain_id:1,network,comet:nodes[0].rpc,websocket:ws,poll_ms:50,freshness_ms:700,max_block_age_ms:20000,
    cutoff_margin_ms:ws?350:25,deadline_ms:1200,gateways,backup_sentries:backup?[backup]:[]
  }]});
  const port=await freePort(),api=local(port);
  const options={EDGE_PORT:String(port),EDGE_TX_ROUTES:routes,EDGE_TOKEN_KEY_FILE:save("token",key.toString("hex")),
    EDGE_SENTRIES:json("sentries.json",{1:sentry})};
  let edge,seq=0n;
  if(replica){
    // Python supervises the real source, three brokers, writer and replica.
    writeFileSync(replica+".tmp",JSON.stringify(options),{flag:"wx",mode:0o600});
    renameSync(replica+".tmp",replica);
    await until(async()=>fetch(api+"/healthz").then(r=>r.ok,()=>false),"replica did not sync",20000);
  }else{
    const invalid=JSON.parse(readFileSync(routes,"utf8"));
    invalid.chains[0].backup_sentries=[sentry+"/"];
    await assert.rejects(promisify(execFile)("target/debug/cosmos-edge",["serve"],{timeout:4000,
      env:{PATH:process.env.PATH,...options,TOKIO_WORKER_THREADS:"2",EDGE_DB:file("invalid-db"),
        EDGE_TX_ROUTES:json("duplicate.json",invalid)}}),/duplicate backup endpoint/);
    edge=processFor("edge",["serve"],{...options,EDGE_DB:file("db")});
    const started=await Promise.race([once(edge.stdout,"data"),once(edge,"close").then(()=>[])]);
    assert.equal(String(started[0]).trim(),"0");
    function heartbeat(){
      const buf=Buffer.alloc(12);buf.writeBigUInt64BE(seq,4);edge.stdin.write(buf);
    }
    heartbeat();pulse=setInterval(heartbeat,600);
  }
  const metrics=async()=>await (await fetch(api+"/metrics")).text();
  const ready=(k,v=1)=>async()=> (await metrics()).includes('cosmos_edge_route_'+k+'{chain="1"} '+v+"\n");
  const stats=async()=>Object.fromEntries((await metrics()).split("\n").filter(line=>line.startsWith("cosmos_edge_route_")).map(l=>l.split(" ")));
  const client=openBroadcaster({api,authorize:async()=>auth()});
  try{
    await until(ready("gateway_ready"),"no usable proposer route");
  }catch(err){console.error(await stats());throw err;}
  // This request trusts the test CA but supplies no client identity.
  await assert.rejects(new Promise((resolve,reject)=>{
    const r=tlsGet(gateways[0].origin+"/v1/ready",{ca:readFileSync(file("ca.pem"))},resolve);
    r.on("error",reject);
  }),/certificate required|socket hang up|ECONNRESET|TLSV13_ALERT_CERTIFICATE_REQUIRED/i);
  const commit=(height,tx_hash,code=0)=>{
    const transaction={chain_id:1,height:BigInt(height),tx_hash,code,time_ms:BigInt(Date.now()),kind:"send"};
    const frame=encode("BlockFrame",{chain_id:1,height:BigInt(height),global_seq:++seq,time_ms:transaction.time_ms,
      changes:[1,2].map(n=>({addr_key:Buffer.alloc(16,n),chain_id:1,transactions:[transaction]}))});
    const len=Buffer.alloc(4);len.writeUInt32BE(frame.byteLength);
    edge.stdin.write(Buffer.concat([len,frame]));
  };
  return {api,client,metrics,ready,stats,commit};
}

// Small h2c sentry implementing only the two unary protobuf fields the
// edge reads. Catch any accidental referral of a strict submission.
async function sentry(){
  const calls=[];
  const server=h2();
  const state={calls,code:0,slow:0};
  server.on("stream",(stream,headers)=>{
    assert.equal(headers[":path"],"/cosmos.tx.v1beta1.Service/BroadcastTx");
    const chunks=[];
    stream.on("data",b=>chunks.push(b));
    stream.on("error",()=>{});
    stream.on("end",async()=>{
      const b=Buffer.concat(chunks);
      assert.equal(b[5],10);assert.ok(b[6]<128);
      const raw=b.subarray(7,7+b[6]);
      assert.deepEqual([...b.subarray(7+b[6])],[16,2]);
      const h=hash(raw);calls.push(h);
      const result=Buffer.concat([Buffer.from([10,68,18,64]),Buffer.from(h),Buffer.from([32,state.code])]);
      const buf=Buffer.alloc(5);buf.writeUInt32BE(result.length,1);
      if(state.slow)await wait(state.slow);
      if(stream.destroyed)return;
      stream.respond({":status":200,"content-type":"application/grpc"},{waitForTrailers:true});
      stream.on("wantTrailers",()=>stream.sendTrailers({"grpc-status":"0"}));
      stream.end(Buffer.concat([buf,result]));
    });
  });
  state.origin=local(await listen(server));
  return state;
}

async function synthetic(){
  const network="local-routing-1";
  const primary=await sentry(), backup=await sentry();
  const nodes=[1,2].map(n=>({address:Buffer.alloc(20,n).toString("hex").toUpperCase(),seen:[]}));
  const a=nodes[0],b=nodes[1];
  let other=false,phase="11/0/1",lag=false;
  for(const node of nodes){
    node.rpc=local(await listen(httpServer(async(req,res)=>{
      const body=[];for await(const part of req)body.push(part);
      const {method,params,id}=JSON.parse(Buffer.concat(body));
      assert.equal(req.method,"POST");assert.equal(req.url,"/");
      assert.equal(req.headers.authorization,undefined);
      let result;
      if(method==="status"){
        result={node_info:{network:other?"other-network":network},sync_info:{latest_block_height:"10",
          latest_block_time:new Date(Date.now()-(lag?60000:45)).toISOString(),catching_up:false},
          validator_info:{address:node.address,voting_power:"10"}};
      }else if(method==="consensus_state"){
        result={round_state:{"height/round/step":phase,start_time:new Date(Date.now()+3000).toISOString(),
          proposer:{address:a.address},proposal_block_hash:"",valid_block_hash:""}};
      }else if(method==="validators"){
        assert.equal(params.height,"11");
        result={block_height:"11",count:"2",total:"2",validators:nodes.map(n=>({
          address:n.address,voting_power:"10",proposer_priority:n===a?"-10":"10"}))};
      }else if(method==="block_results"){
        assert.equal(params.height,"10");result={height:"10",validator_updates:null};
      }else{
        assert.equal(method,"broadcast_tx_sync");
        const raw=Buffer.from(params.tx,"base64"),digest=hash(raw);
        node.seen.push(digest);
        if(node.delay)await wait(node.delay);
        result={code:node.reject??0,hash:node.lie?"00".repeat(32):digest};
      }
      res.writeHead(200,{"Content-Type":"application/json"});res.end(JSON.stringify({jsonrpc:"2.0",id,result}));
    })));
  }
  const {client,api,ready,commit,metrics}=await setup({network,nodes,sentry:primary.origin,backup:backup.origin});
  const tx=n=>Uint8Array.of(10,1,n,18,1,1,26,1,2);
  const processTx=(n,delivery)=>client.broadcast(1,tx(n),delivery);
  const denied=openBroadcaster({api,authorize:async()=>auth("read")});
  await assert.rejects(denied.broadcast(1,tx(1),"proposer"),/HTTP 401/);
  const wrong=await fetch(api+"/v1/broadcast",{method:"POST",body:encode("TxRequest",{chain_id:1,delivery:3,tx_bytes:tx(1)}),headers:auth()});
  assert.equal(wrong.status,400);
  await assert.rejects(client.broadcast(1,Uint8Array.of(10,1,7),"proposer"),/HTTP 400/);
  assert.deepEqual(a.seen,[]);
  a.delay=70;
  const [ok,duplicate]=await Promise.all([processTx(1,"proposer"),processTx(1,"proposer")]);
  assert.equal(ok.accepted_by,"proposer");assert.equal(ok.target_height,11n);
  assert.equal(hex(ok.validator),a.address.toLowerCase());
  assert.notEqual(ok.reused,duplicate.reused);
  assert.deepEqual(a.seen,[hash(tx(1))]);assert.deepEqual(primary.calls,[]);
  await assert.rejects(denied.inclusion(1,ok.tx_hash),/HTTP 401/);
  const confirmed=client.inclusion(1,ok.tx_hash,AbortSignal.timeout(5000));
  commit(11,ok.tx_hash,9);
  const committed=await confirmed;
  assert.equal(committed.code,9);assert.equal(committed.height,11n);
  assert.equal((await client.inclusion(1,ok.tx_hash)).code,9);
  const fast=await processTx(2,"fast");
  assert.equal(fast.accepted_by,"sentry");assert.equal(fast.attempts,2);
  await until(()=>a.seen.includes(hash(tx(2))),"early return cancelled proposer delivery");
  a.delay=0;
  const reliable=await processTx(3,"reliable");assert.equal(reliable.attempts,4);
  await until(()=>[a.seen,b.seen,primary.calls,backup.calls].every(c=>c.includes(hash(tx(3)))),"missing reliable delivery");
  a.lie=true;
  await assert.rejects(processTx(4,"proposer"),/HTTP 502/);
  assert.equal((await processTx(5,"fast")).accepted_by,"sentry");
  a.lie=false;
  primary.code=8; a.delay=30;
  assert.equal((await processTx(6,"fast")).accepted_by,"proposer");
  a.reject=7;
  assert.equal((await processTx(7,"fast")).code,8);
  assert.equal((await processTx(8,"proposer")).code,7);
  a.reject=0;primary.code=0;
  phase="11/1/3";
  await until(ready("target",12),"round change was missed");
  const next=await processTx(9,"proposer");
  assert.equal(next.target_height,12n);assert.equal(hex(next.validator),b.address.toLowerCase());
  other=true;
  await until(ready("observer_ready",0),"did not reject wrong network");
  await assert.rejects(processTx(10,"proposer"),/HTTP 503/);
  assert.equal((await processTx(11,"fast")).fallback,"no_schedule");
  lag=true;other=false;
  await wait(180);
  await assert.rejects(processTx(12,"proposer"),/HTTP 503/);
  assert.ok(![10,12].some(n=>primary.calls.includes(hash(tx(n)))));
  lag=false;await until(ready("gateway_ready"),"observer did not recover");
  const report=await metrics();
  assert.match(report,/cosmos_edge_route_observed_total\{chain="1",mode="proposer"\} 1\n/);
  assert.ok(!report.includes(hash(tx(1))) && !report.includes(a.address));
  console.log("Routing passed: two mutually authenticated gateways, Fast, Reliable, strict, wrong chain, stale route, round change, deduplication and committed SSE.");
}

async function gaia(){
  const {network,nodes,sentry,signed}=JSON.parse(readFileSync(0,"utf8"));
  assert.equal(network,"routing-lab-1");
  assert.equal(nodes.length,2);
  assert.equal(signed.length,6);
  const rpc=nodes[0].rpc;
  assert.equal(rpc,"http://127.0.0.1:26657");
  assert.ok(process.argv[3],"run through tools/routing_gaia.py");
  const {client,stats}=await setup({network,nodes,sentry,ws:"ws://127.0.0.1:26657/websocket",replica:process.argv[3]});
  const get=async path=>{
    const res=await fetch(rpc+path,{redirect:"error",signal:AbortSignal.timeout(3000)});
    if(!res.ok)return;
    return (await res.json()).result;
  };
  const number=(m,key)=>Number(m['cosmos_edge_route_'+key+'{chain="1"}']);
  const targets=new Set();
  // Direct sends exercise both a fresh NewHeight and the following
  // height after the cutoff. The final pair exercises the gRPC baseline
  // and the combined route. All six signers are independent.
  for(const [i,mode] of ["proposer","proposer","proposer","proposer","sentry","fast"].entries()){
    const late=i===2 || i===3;
    const opportunity=await until(async()=>{
      const m=await stats();
      if(!number(m,"gateway_ready") || number(m,"target")!==number(m,"height")+Number(late))return;
      const r=(await get("/consensus_state"))?.round_state;
      if(!r)return;
      const [height,round,step]=r["height/round/step"].split("/").map(Number);
      const remaining=Date.parse(r.start_time)-Date.now();
      if(height!==number(m,"height") || round!==0 || step!==1 ||
         (late?(remaining<100 || remaining>335):remaining<800))return;
      if(i>=4 && r.proposer.address===nodes[0].address)return;
      return {height,remaining};
    },"no fresh eligible proposer window",14000);
    const raw=Buffer.from(signed[i],"base64");
    const start=performance.now();
    const result=await client.broadcast(1,raw,mode);
    const ms=performance.now()-start;
    assert.equal(result.code,0,"Gaia CheckTx rejected transaction "+i+" with "+result.code);
    if(mode==="proposer"){
      assert.equal(result.accepted_by,"proposer");
      assert.equal(Number(result.target_height),opportunity.height+Number(late));
      targets.add(hex(result.validator));
    }else if(mode==="fast")assert.equal(result.attempts,2);
    else assert.equal(result.accepted_by,"sentry");
    let h=opportunity.height;
    const included=client.inclusion(1,result.tx_hash,AbortSignal.timeout(15000))
      .then(receipt=>({receipt,elapsed:performance.now()-start}));
    const blockCheck=until(async()=>{
      const block=(await get("/block?height="+h))?.block;
      if(!block)return;
      const txs=block.data.txs??[];
      const index=txs.findIndex(tx=>hash(Buffer.from(tx,"base64"))===hex(result.tx_hash));
      if(index===-1){h++;return;}
      const results=await get("/block_results?height="+h);
      if(!results?.txs_results?.[index])return;
      assert.equal(Number(results.txs_results[index].code??0),0);
      return {height:h,index,proposer:block.header.proposer_address.toLowerCase()};
    },"receipt not found in finalized Gaia blocks",12000);
    const [landed,{receipt,elapsed}]=await Promise.all([blockCheck,included]);
    assert.equal(receipt.height,BigInt(landed.height));
    assert.equal(receipt.index,landed.index);
    assert.equal(receipt.code,0);
    if(mode==="proposer"){
      assert.equal(landed.height,Number(result.target_height));
      assert.equal(landed.proposer,hex(result.validator));
    }
    console.log("Gaia route",JSON.stringify({mode,late,requested:opportunity.height,target:Number(result.target_height),
      included:landed.height,checkMs:+ms.toFixed(1),walletMs:+elapsed.toFixed(1)}));
  }
  assert.equal(targets.size,2);
  const m=await stats(),n=number(m,"predictions_checked_total");
  assert.ok(n>=4);assert.equal(number(m,"predictions_matched_total"),n);
  console.log("Gaia with mempool gossip disabled: both validators, four exact proposer and height matches, six successful transactions, six indexed wallet receipts,",n,"correct forecasts");
}

try {
  if(process.argv[2]==="--gaia")await gaia();
  else await synthetic();
} finally {
  clearInterval(pulse);
  for(const child of children.reverse())child.kill("SIGTERM");
  for(const socket of sockets)socket.destroy();
  for(const server of servers)if(server.listening)server.close();
  await Promise.all(children.map(c=>c.exitCode!==null||c.signalCode!==null?null:once(c,"close")));
  rmSync(root,{recursive:true,force:true});
}
