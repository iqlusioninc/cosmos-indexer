// Run the unpacked MV3 UI continuously across a real local channel handshake,
// delivery, acknowledgement and timeout. All network calls reach the local API.
import assert from "node:assert/strict";
import {createHash,createHmac,randomBytes} from "node:crypto";
import {copyFileSync,mkdirSync,readFileSync} from "node:fs";
import {basename,join} from "node:path";
import {execFileSync} from "node:child_process";
import {createInterface} from "node:readline";
import {chromium} from "playwright";
import {formatUnits} from "../src/portfolio.ts";

const root=process.argv[2],dist=join(root,"extension");
const api="http://127.0.0.1:18080";
const read=file=>readFileSync(join(root,file),"utf8").trim();
const data=file=>JSON.parse(read(file));
const config=data("extension/config.json");
assert.equal(config.api,api);
assert.equal(config.cdn,api);
assert.equal(config.auth,api);
assert.equal(config.proofs,true);
assert.equal(config.chains[101].network,"ibclab-1");
assert.equal(config.chains[102].network,"ibclab-2");
const context=await chromium.launchPersistentContext(join(root,"browser"),{
  channel:"chromium",headless:true,viewport:{width:395,height:580},
  env:{...process.env,HOME:root,XDG_CONFIG_HOME:join(root,"xdg")},
  args:["--disable-extensions-except="+dist,"--load-extension="+dist]
});
const page=await context.newPage();
const errors=[],calls=[];
let streams=0,last;
page.setDefaultTimeout(10000);
page.on("pageerror",e=>errors.push(e.message));
page.on("request",r=>{
  if(!r.url().startsWith(api+"/"))return;
  const path=new URL(r.url()).pathname;
  if(path.startsWith("/denoms/"))errors.push("unexpected dictionary fetch");
  if(path==="/v1/simulate" || path==="/v1/broadcast")calls.push(path);
  if(path==="/v1/stream")streams++;
});

async function setup(){
  const worker=context.serviceWorkers()[0]??await context.waitForEvent("serviceworker",{timeout:12000});
  const url=new URL(worker.url());
  assert.equal(url.protocol,"chrome-extension:");
  if(config.relayHost){
    const verifier=execFileSync("which",["cosmos-verify"],{encoding:"utf8"}).trim();
    const file=execFileSync("python3",["tools/relay_host.py","--extension-id",url.hostname,
      "--config",root,"--endpoints",join(root,"endpoints.json"),"--out",join(root,"helper"),
      "--verifier",verifier],{encoding:"utf8"}).trim();
    // Keep the registration and extension ID in this lab's disposable user
    // data directory. Never write into a real browser profile.
    const hosts=join(root,"browser","NativeMessagingHosts");
    mkdirSync(hosts,{recursive:true});
    copyFileSync(file,join(hosts,basename(file)));
  }
  await page.goto("chrome-extension://"+url.hostname+"/popup.html");
  // This lab supplies an ephemeral session instead of a public issuer.
  const expiry=Math.floor(Date.now()/1000)+420;
  const claims=["v1","relay",expiry,randomBytes(16).toString("hex")].join(".");
  const token=claims+"."+createHmac("sha256",Buffer.from(read("access"),"hex")).update(claims).digest("hex");
  await page.evaluate(access=>chrome.storage.session.set({access}),{token,expires:expiry*1000});
  await page.fill("#addresses",data("addresses.json").join("\n"));
  await page.click("#profile button[type=submit]");
  await page.waitForFunction(()=>document.querySelector("#live").textContent==="Synced");
}

async function balances({from,to}){
  const expected=[["ibclab-1",formatUnits(BigInt(from),6)]];
  if(to!=="0")expected.push(["ibclab-2 · IBC channel-0",formatUnits(BigInt(to),6)]);
  await page.click("[data-page=assets]");
  await page.waitForFunction(pairs=>{
    const rows=[...document.querySelectorAll("#list .row")];
    return pairs.every(([network,amount])=>rows.some(row=>
      row.querySelector("small")?.textContent===network &&
      row.querySelector("div:last-child b")?.textContent===amount));
  },expected);
  assert.equal(await page.locator("#summary").innerText(),expected.length+(expected.length===1?" wallet asset":" wallet assets"));
  if(to!=="0")assert.match(await page.locator("#list details").textContent(),/transfer\/channel-0\/stake/);
}
async function observe([,seq,stage],state){
  await balances(state);
  last=state;
  if(seq==="initial")return {ref:null};
  await page.click("[data-page=transfers]");
  const row=page.locator("#list .row").filter({hasText:"ibc/101/transfer/channel-0/"+seq});
  await row.getByText(stage.replaceAll("_"," ").toLowerCase(),{exact:true}).waitFor();
  assert.equal(await row.count(),1);
  const save=page.getByRole("button",{name:"Save packet references"});
  if(!state.ref){
    await save.waitFor({state:"detached"});
    return {ref:null};
  }
  if(state.ref.ack)await page.getByText("Acknowledgement pending",{exact:true}).waitFor();
  const pending=page.waitForEvent("download");
  await save.click();
  const download=await pending;
  assert.equal(download.suggestedFilename(),"ibc-channel-0-"+seq+".json");
  const ref=JSON.parse(readFileSync(await download.path(),"utf8"));
  assert.deepEqual(ref,state.ref);
  await download.delete();
  console.error("MV3 exported",ref.ack?"acknowledgement":"send","for packet",seq);
  return {ref};
}
async function prepare(action){
  assert.ok(config.relayHost);
  const expected=data(action+"/plan.json");
  const before=calls.length;
  await page.click("[data-page=transfers]");
  await page.getByRole("button",{name:"Prepare relay",exact:true}).click();
  await page.click("#inspect-packet");
  await page.waitForFunction(()=>!document.querySelector("#inspect-packet").disabled,null,{timeout:20000});
  const observed=await page.textContent("#packet-state");
  assert.ok(observed.includes({recv:"receive proof",ack:"Choose Acknowledge",timeout:"timeout proof"}[action]),observed);
  await page.selectOption("#packet-action",action);
  await page.fill("#relay-signer",expected.message.signer);
  await page.fill("#relay-fee",expected.fee.amount+expected.fee.denom);
  await page.fill("#relay-gas",expected.fee.gas_limit);
  await page.click("#prepare-packet");
  await page.waitForFunction(()=>!document.querySelector("#prepare-packet").disabled,null,{timeout:40000});
  assert.ok(await page.isVisible("#prepared-files"),await page.textContent("#prepare-status"));
  assert.deepEqual(JSON.parse(await page.inputValue("#plan")),expected);
  for(const kind of ["plan","unsigned"]){
    const pending=page.waitForEvent("download");
    await page.click("#save-"+kind);
    const file=await pending;
    assert.equal(file.suggestedFilename(),kind+".json");
    assert.deepEqual(JSON.parse(readFileSync(await file.path(),"utf8")),data(action+"/"+kind+".json"));
    if(kind==="unsigned")await file.saveAs(join(root,action,"browser-unsigned.json"));
    await file.delete();
  }
  assert.equal(calls.length,before);
  console.error("Native messaging returned a verified unsigned",action,"matching the CLI");
  return {matched:true};
}
async function submit(action){
  assert.ok(["recv","ack","timeout"].includes(action));
  const plan=data(action+"/plan.json");
  const hash=createHash("sha256").update(Buffer.from(read(action+"/signed.b64"),"base64")).digest("hex");
  await page.click("[data-page=relay]");
  for(const [field,name] of [["plan","plan.json"],["signed","signed.b64"]]){
    if(config.relayHost && field==="plan")continue;
    await page.setInputFiles("#"+field+"-file",join(root,action,name));
    await page.waitForFunction(([id,value])=>document.getElementById(id).value===value,
                              [field,read(action+"/"+name)]);
  }
  const before=calls.length;
  await page.click("#review .primary");
  await page.locator("#simulate").waitFor();
  const details=await page.locator("#details").innerText();
  const bond=data("registry.json").chains.find(c=>c.id===plan.chain_id).bond;
  for(const text of [hash,plan.network,"Fee 3000000 "+bond,"packet #"+plan.message.packet.sequence,
                     plan.message["@type"].split(".").at(-1)])assert.ok(details.includes(text),text);
  assert.ok(!await page.isVisible("#send"));
  assert.equal(calls.length,before);
  await page.click("#simulate");
  await page.locator("#send").waitFor();
  assert.deepEqual(calls.slice(before),["/v1/simulate"]);
  await page.click("#send");
  await page.waitForFunction(hash=>{
    const r=document.querySelector("#receipt");
    return r.dataset.settled==="yes" && r.textContent.includes(hash);
  },hash,{timeout:20000});
  assert.deepEqual(calls.slice(before),["/v1/simulate","/v1/broadcast"]);
  assert.equal(await page.inputValue("#signed"),"");
  console.error("MV3 reviewed, simulated, broadcast and confirmed",action);
  return {hash};
}
async function verify(){
  const {header,voucher,bond}=data("proof-input.json");
  const address=data("addresses.json")[1];
  const hits=[];
  await balances(last);
  await page.click("#verify summary");
  await page.fill("#header",JSON.stringify(header));
  const path=api+"/proofs/*";
  let alter=false;
  await page.route(path,async route=>{
    const request=route.request();
    const url=new URL(request.url());
    assert.match(url.pathname,/^\/proofs\/[a-f0-9]{64}\.json$/);
    assert.equal(url.search,"");
    assert.equal(request.headers().authorization,undefined);
    hits.push(url.pathname);
    if(!alter)return route.continue();
    const response=await route.fetch();
    const proof=await response.json();
    // Keep the key, height and IAVL proof, replace only the claimed amount.
    proof.value=Buffer.from("9000000").toString("base64");
    await route.fulfill({response,json:proof});
  });
  const claim=async (denom,amount)=>{
    await page.fill("#owner",address);
    await page.fill("#denom",denom);
    assert.equal(await page.textContent("#verified"),"");
    await page.click("#proof-form button");
    await page.waitForFunction(()=>{
      const text=document.querySelector("#verified").textContent;
      return text.length>0 && !text.startsWith("Checking");
    });
    assert.equal(await page.inputValue("#owner"),"");
    const result=await page.textContent("#verified");
    if(alter)assert.equal(result,"ICS-23 proof rejected");
    else assert.equal(result,"Verified "+header.network+" at state height "+(BigInt(header.height)-1n)+
                      " · "+amount+" "+denom+" (base units)");
  };
  await claim(voucher,"7000000");
  await claim(bond,"0");
  alter=true;
  await claim(voucher);
  await page.unroute(path);
  assert.equal(hits.length,3);
  assert.equal(hits[0],hits[2]);
  assert.notEqual(hits[0],hits[1]);
  console.error("MV3 verified voucher membership and native absence at height",
                Number(header.height)-1,"and rejected a changed CDN amount");
  return {verified:2,rejected:1};
}
async function finish(){
  assert.deepEqual(errors,[]);
  assert.equal(calls.length,6);
  assert.ok(streams>0);
  await context.setOffline(true);
  await page.reload();
  await balances(last);
  assert.equal(await page.locator("#live").innerText(),"Cached");
  await page.click("[data-page=transfers]");
  await page.getByText("timed out",{exact:true}).waitFor();
  await page.getByText("completed",{exact:true}).waitFor();
  assert.equal(await page.getByText("Save packet references").count(),0);
  console.error("MV3 restored both balances, delivery and refund offline after",streams,"stream opens");
  return {};
}
try{
  await setup();
  for await (const line of createInterface({input:process.stdin})){
    const {args,control}=JSON.parse(line);
    const done=args[0]==="finish";
    const result=done?await finish():args[0]==="observe"?await observe(args,control):
      args[0]==="verify"?await verify():args[0]==="prepare"?await prepare(args[1]):await submit(args[1]);
    assert.deepEqual(errors,[]);
    console.log(JSON.stringify(result));
    if(done)break;
  }
}catch(e){
  const state=await page.evaluate(()=>["live","summary","notice","receipt"].map(id=>document.getElementById(id)?.textContent)).catch(()=>[]);
  console.error("Browser state",state,"Network steps",calls,"Page errors",errors);
  throw e;
}finally{
  process.stdin.destroy();
  await context.close();
}
