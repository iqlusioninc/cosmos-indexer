// Test an unpacked MV3 build in a disposable Chromium user directory.
import {chromium} from "playwright";
import {mkdtempSync,cpSync,writeFileSync,readFileSync,rmSync} from "node:fs";
import {join} from "node:path";
import {pathToFileURL} from "node:url";
import {tmpdir} from "node:os";
import {createHash,generateKeyPairSync} from "node:crypto";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {setTimeout as pause} from "node:timers/promises";
import assert from "node:assert/strict";
import {checkRelay} from "./relay-browser.mjs";
import {toolbarOpens} from "./toolbar.mjs";
import {decode,unsigned} from "../dist/wire.js";
import {formatUnits} from "../dist/portfolio.js";
import {secp256k1} from "@noble/curves/secp256k1.js";
import {adr36SignBytes} from "../dist/adr36.js";

async function checkAccess(page,api){
  const message="Off-chain demo check · only this browser";
  const signer="cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0";
  const key=new Uint8Array(32).fill(2);
  const signature={pub_key:{type:"tendermint/PubKeySecp256k1",
      value:Buffer.from(secp256k1.getPublicKey(key)).toString("base64")},
    signature:Buffer.from(secp256k1.sign(adr36SignBytes(signer,message),key)).toString("base64")};
  const requests=[];
  const observe=request=>{
    if(request.url().startsWith(api))requests.push(request);
  };
  page.on("request",observe);
  await page.click("[data-page=access]");
  await page.locator("#authority-summary .caution").first().waitFor();
  assert.match(await page.locator("#authority-summary").innerText(),/Key changed/);
  assert.match(await page.locator("#authority-summary").innerText(),/Granted by you · 2/i);
  await page.locator("#signature-check summary").click();
  assert.equal(await page.inputValue("#adr36-signer"),signer);
  await page.fill("#adr36-message",message);
  await page.fill("#adr36-signature",JSON.stringify(signature));
  await page.click("#adr36-verify");
  await page.locator("#adr36-result[data-ok=no]").waitFor();
  await page.click("#adr36-example");
  assert.equal(await page.inputValue("#adr36-height"),"100");
  assert.equal(await page.inputValue("#adr36-index"),"2");
  assert.equal(await page.inputValue("#adr36-position"),"before");
  const demoMessage=await page.inputValue("#adr36-message");
  const demoSignature=JSON.parse(await page.inputValue("#adr36-signature"));
  await page.check("#adr36-save");
  await page.click("#adr36-verify");
  await page.locator("#adr36-result[data-ok=yes]").waitFor();
  await page.locator("#local-log summary").first().click();
  await page.locator("#adr36-receipts .entry").waitFor();
  assert.equal(await page.isChecked("#adr36-save"),false);
  assert.equal(await page.locator("#adr36-receipts .entry").count(),1);
  await page.click("#adr36-clear");
  await page.getByText(/No local receipts/).waitFor();
  page.off("request",observe);
  assert.equal(requests.filter(r=>r.method()==="POST" && r.url()===api+"/v1/authority").length,2);
  for(const req of requests){
    for(const text of [signer,message,signature.signature,demoMessage,demoSignature.signature]){
      assert.ok(!req.url().includes(text) && !req.postDataBuffer()?.includes(text));
    }
  }
  console.log("MV3 account permissions, historical ADR-036 check and local-only receipts passed");
}

const root=mkdtempSync(join(tmpdir(),"indexer-browser-"));
const dist=join(root,"dist");
const api="http://127.0.0.1:8080";
const server=spawn("../target/debug/cosmos-edge",["demo"],{stdio:"inherit",env:{...process.env,EDGE_PORT:"8080"}});
let context;
try{
  cpSync("dist",dist,{recursive:true});
  const manifest=JSON.parse(readFileSync(join(dist,"manifest.json")));
  const key=generateKeyPairSync("rsa",{modulusLength:2048}).publicKey.export({type:"spki",format:"der"});
  manifest.key=key.toString("base64");
  const id=createHash("sha256").update(key).digest("hex").slice(0,32)
    .replace(/./g,c=>String.fromCharCode(97+parseInt(c,16)));
  writeFileSync(join(dist,"manifest.json"),JSON.stringify(manifest));
  assert.equal(JSON.parse(readFileSync(join(dist,"config.json"))).api,api);
  for(let attempt=0;attempt<60;attempt++){
    if(await fetch(api+"/healthz").then(r=>r.ok).catch(()=>false))break;
    await pause(100);
  }
  assert.equal(server.exitCode,null);
  context=await chromium.launchPersistentContext(join(root,"profile"),{
    channel:"chromium",headless:process.env.TOOLBAR_TEST!=="1",viewport:{width:395,height:580},
    args:["--disable-extensions-except="+dist,"--load-extension="+dist]
  });
  const page=await context.newPage();
  const errors=[];
  page.on("pageerror",err=>{errors.push(err.message);console.error(err.message);});
  page.on("console",message=>{
    if(message.type()==="error")console.error("Chromium",message.text());
  });
  page.on("response",response=>{
    if(response.url().startsWith(api))console.log(new URL(response.url()).pathname,response.status());
  });
  await page.goto("chrome-extension://"+id+"/popup.html");
  await page.fill("#addresses","cosmos1");
  assert.ok(await page.locator("#try-demo").isHidden());
  await page.fill("#addresses","");
  await page.click("#try-demo");
  await page.waitForFunction(()=>document.querySelector("#summary").innerText==="5 wallet assets" ||
    !document.querySelector("#notice").hidden,undefined,{timeout:12000});
  assert.equal(await page.locator("#summary").innerText(),"5 wallet assets",
    await page.locator("#notice").innerText());
  assert.match(await page.locator("#list").innerText(),/Exchange collateral/i);
  assert.match(await page.locator("#network").innerText(),/^Demo · /);
  // A separate integrator has two views opening a new slot at the same time.
  // Both should see one committed snapshot without touching the popup's cache.
  const sdk=await page.evaluate(async api=>{
    const {openPortfolio,openWalletCache}=await import(chrome.runtime.getURL("sdk.js"));
    const slots=await Promise.all([1,2].map(()=>openWalletCache("integrator")));
    const accounts=[{coinType:118,address:"cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0"},
                    {coinType:60,address:"0x"+"11".repeat(20)}];
    try{
      const [a,b]=await Promise.all(slots.map(cache=>openPortfolio({api,accounts,cache})));
      const live=await a.sync(),saved=await b.cached();
      await slots[0].reset();
      return [live.balances.size,live.seq===saved?.seq,saved?.profile.id===live.profile.id,
              await slots[1].load()===undefined];
    }finally{for(const cache of slots)cache.close();}
  },api);
  assert.deepEqual(sdk,[5,true,true,true]);
  // The demo gives each tick a unique ATOM value and stamps its summary
  // before projection. Match the visible row to that timestamp, even if
  // the page is refreshed by some unrelated request in the meantime.
  const updates=new Map();
  const onSync=async r=>{
    if(r.url()!==api+"/v1/sync" || r.status()!==200)return;
    const result=decode("SyncResponse",new Uint8Array(await r.body()));
    if(result.status!==1)return;
    const coin=result.chains.find(c=>c.chain_id===1)?.balances.find(c=>c.denom_id===1);
    const last=result.history.flatMap(h=>h.entries).filter(tx=>tx.chain_id===1).at(-1);
    if(coin && last)updates.set(formatUnits(unsigned(coin.amount),6),Number(last.time_ms));
  };
  await page.evaluate(()=>{
    window.paints=[];
    new PerformanceObserver(list=>{
      for(const entry of list.getEntries()){
        const amount=entry.element?.querySelector("b")?.textContent;
        if(entry.identifier==="holding" && amount && entry.renderTime>0){
          window.paints.push([amount,performance.timeOrigin+entry.renderTime]);
        }
      }
    }).observe({type:"element"});
  });
  page.on("response",onSync);
  await page.waitForFunction(()=>new Set(window.paints.map(([amount])=>amount)).size>=6,undefined,{timeout:22000});
  page.off("response",onSync);
  const live=new Map();
  for(const [value,at] of await page.evaluate(()=>window.paints)){
    if(updates.has(value) && !live.has(value))live.set(value,Number((at-updates.get(value)).toFixed(1)));
  }
  console.log("Demo source to holding paint (ms)",JSON.stringify([...live.values()]));
  assert.ok(live.size>=4 && [...live.values()].every(ms=>ms>=0));
  await page.click("[data-page=transfers]");
  await page.getByText("Save packet references").waitFor();
  await checkRelay(page,api);
  await page.click("[data-page=history]");
  await page.getByText("Load 50 earlier transactions").click();
  await page.waitForFunction(()=>document.querySelectorAll("#list .row").length>=53);
  await checkAccess(page,api);
  await page.addInitScript(()=>{
    if(PerformanceObserver.supportedEntryTypes.includes("element")){
      new PerformanceObserver(list=>{
        for(const item of list.getEntries())
          if(item.identifier==="holding" && item.renderTime>0)window.firstHolding??=item.renderTime;
      }).observe({type:"element",buffered:true});
    }
  });
  await context.setOffline(true);
  const samples=[];
  for(let i=0;i<25;i++){
    await page.reload();
    await page.getByText("5 wallet assets").waitFor();
    assert.equal(await page.locator("#live").innerText(),"Cached");
    assert.ok((await page.locator('[elementtiming="holding"]').innerText()).length);
    await page.waitForFunction(()=>performance.getEntriesByName("first-contentful-paint").length &&
      (window.firstHolding||performance.now()>=250));
    samples.push(await page.evaluate(()=>({
      started_ms:performance.getEntriesByName("cache-open-start")[0].startTime,
      cached_ms:performance.getEntriesByName("cache-loaded")[0].startTime,
      cached_dom_ms:performance.getEntriesByName("portfolio-rendered")[0].startTime,
      first_contentful_paint_ms:performance.getEntriesByName("first-contentful-paint")[0].startTime,
      first_holding_ms:window.firstHolding??null
    })));
  }
  const summary={};
  for(const key of Object.keys(samples[0])){
    const values=samples.map(s=>s[key]).filter(v=>v!==null).sort((a,b)=>a-b);
    const p=q=>values[Math.ceil(q*values.length)-1]??null;
    summary[key]={n:values.length,p50:p(.5),p95:p(.95)};
  }
  console.log("Cached opens",JSON.stringify(summary));
  // Use the actual extension documents in Chromium. Pin the popup as
  // visible because the test driver switches tabs when opening the panel.
  await page.click("#settings");
  assert.ok(await page.locator("#try-demo").isHidden());
  await context.setOffline(false);
  await page.evaluate(()=>Object.defineProperty(document,"hidden",{configurable:true,get:()=>false}));
  await page.locator("#open-panel").waitFor();
  const path=await page.evaluate(async()=>{
    const manifest=chrome.runtime.getManifest();
    const options=await chrome.sidePanel.getOptions({});
    return [manifest.side_panel.default_path,options.path,typeof chrome.sidePanel.open];
  });
  assert.deepEqual(path,["sidepanel.html","sidepanel.html","function"]);
  const streams=[];
  context.on("request",r=>{
    if(r.url()===api+"/v1/stream" && r.method()==="POST")streams.push(r.frame().url().split("/").at(-1));
  });
  await page.click("#cancel");
  await page.locator('#live[data-fresh="yes"]').waitFor();
  const panel=await context.newPage();
  panel.on("pageerror",err=>errors.push(err.message));
  await panel.setViewportSize({width:320,height:740});
  await panel.goto("chrome-extension://"+id+"/"+path[0]);
  await panel.locator('#live[data-fresh="yes"]').waitFor();
  assert.equal(await panel.locator("#open-panel").isHidden(),true);
  assert.ok(await panel.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
  const holding='[elementtiming="holding"] b';
  const previous=await panel.locator(holding).innerText();
  await panel.waitForFunction(([selector,old])=>document.querySelector(selector)?.innerText!==old,[holding,previous]);
  await panel.click("[data-page=access]");
  await panel.locator("#authority-summary .entry").first().waitFor();
  await panel.locator("#signature-check summary").click();
  assert.ok(await panel.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
  await panel.click("[data-page=assets]");
  assert.deepEqual(streams,["popup.html"]);
  // Entering settings releases the stream lock, which promotes a visible
  // panel. Removing the account there invalidates both documents.
  const promoted=panel.waitForRequest(r=>r.url()===api+"/v1/stream");
  await page.click("#settings");
  await promoted;
  assert.deepEqual(streams,["popup.html","sidepanel.html"]);
  await panel.click("#settings");
  if(process.env.TOOLBAR_TEST==="1"){
    // Chrome can open a toolbar view outside Playwright's offline targets.
    // Stop the origin once both documents have released their live streams.
    const exited=once(server,"exit");
    assert.ok(server.kill());
    await exited;
    await toolbarOpens(page);
    await panel.bringToFront();
  }
  const changed=page.waitForEvent("domcontentloaded");
  await panel.click("#forget");
  await changed;
  await panel.locator("#forget").waitFor({state:"hidden"});
  await page.locator("#addresses").waitFor();
  assert.equal(await page.locator("#list").innerText(),"");
  assert.equal(await panel.locator("#list").innerText(),"");
  await panel.close();
  console.log("Verified Chrome side panel, shared stream, handoff and account removal");
  await page.reload();
  await page.locator("#addresses").waitFor();
  await page.goto(pathToFileURL(join(process.cwd(),"../target/cosmos-indexer-costs.html")).href);
  assert.equal(await page.locator("#cost").innerText(),"$3,322.03");
  assert.match(await page.locator("#unit").innerText(),/\$66\.44/);
  await page.selectOption("#scenario","growth");
  assert.equal(await page.locator("#cost").innerText(),"$3,425.83");
  await page.selectOption("#scenario","large");
  assert.equal(await page.locator("#cost").innerText(),"$8,120.59");
  assert.match(await page.locator("#traffic").innerText(),/2610.0 GB/);
  await page.fill("#monthlyUsers","0");
  assert.equal(await page.locator("#unit").innerText(),"");
  await page.selectOption("#scenario","launch");
  await page.check("#reuseNodes");
  assert.equal(await page.locator("#cost").innerText(),"$762.03");
  await page.selectOption("#scenario","dense");
  assert.equal(await page.locator("#cost").innerText(),"$3,651.74");
  assert.match(await page.locator("#warning").innerText(),/4\.78 TB/);
  await page.selectOption("#scenario","redundant");
  assert.equal(await page.locator("#cost").innerText(),"$5,753.03");
  await page.locator("summary").first().click();
  await page.fill("#reuseStandard","10");
  assert.equal(await page.locator("#cost").innerText(),"$4,903.03");
  await page.locator("summary").first().click();
  await page.selectOption("#scenario","pilot");
  assert.equal(await page.locator("#cost").innerText(),"$1,537.03");
  const checkpoints=page.getByText("History and checkpoints",{exact:true});
  await checkpoints.click();
  await page.fill("#checkpointGB","8");
  assert.match(await page.locator("#warning").innerText(),/3\.05 TB.*15-second/);
  await page.fill("#checkpointMinutes","30");
  assert.doesNotMatch(await page.locator("#warning").innerText(),/allowance/);
  assert.match(await page.locator("#volume").innerText(),/180 MB/);
  await checkpoints.click();
  await page.click("#reset");
  assert.equal(await page.locator("#warning").innerText(),"");
  await page.setViewportSize({width:360,height:740});
  await page.locator("summary").first().click();
  assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
  assert.deepEqual(errors,[]);
}finally{
  if(context)await context.close();
  server.kill();
  rmSync(root,{recursive:true,force:true});
}
