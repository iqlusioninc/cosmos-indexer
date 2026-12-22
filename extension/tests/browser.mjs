// Test an unpacked MV3 build in a disposable Chromium user directory.
import {chromium} from "playwright";
import {mkdtempSync,cpSync,writeFileSync,readFileSync,rmSync} from "node:fs";
import {join} from "node:path";
import {tmpdir} from "node:os";
import {createHash,generateKeyPairSync} from "node:crypto";
import {spawn} from "node:child_process";
import {setTimeout as pause} from "node:timers/promises";
import assert from "node:assert/strict";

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
    channel:"chromium",headless:true,args:["--disable-extensions-except="+dist,"--load-extension="+dist]
  });
  const page=await context.newPage();
  const errors=[];
  page.on("pageerror",err=>errors.push(err.message));
  await page.goto("chrome-extension://"+id+"/popup.html");
  await page.fill("#addresses","cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0\n0x"+"11".repeat(20));
  await page.click("#profile button[type=submit]");
  await page.getByText("5 wallet assets").waitFor();
  assert.match(await page.locator("#list").innerText(),/Exchange collateral/i);
  const time=await page.locator("#updated").innerText();
  await page.waitForFunction(old=>document.querySelector("#updated").innerText!==old,time,{timeout:10000});
  await page.click("[data-page=transfers]");
  await page.getByText("Save packet references").waitFor();
  await page.click("[data-page=history]");
  await page.getByText("Load 50 earlier transactions").click();
  await page.waitForFunction(()=>document.querySelectorAll("#list .row").length>=53);
  await page.route(api+"/**",route=>route.abort());
  await page.reload();
  await page.getByText("5 wallet assets").waitFor();
  assert.equal(await page.locator("#live").innerText(),"Cached");
  await page.waitForFunction(()=>performance.getEntriesByName("first-contentful-paint").length);
  console.log(await page.evaluate(()=>JSON.stringify({
    cached_dom_ms:performance.getEntriesByName("portfolio-rendered")[0].startTime,
    first_contentful_paint_ms:performance.getEntriesByName("first-contentful-paint")[0].startTime
  })));
  await page.click("#settings");
  await page.click("#forget");
  await page.locator("#forget").waitFor({state:"hidden"});
  await page.reload();
  await page.locator("#addresses").waitFor();
  assert.deepEqual(errors,[]);
}finally{
  if(context)await context.close();
  server.kill();
  rmSync(root,{recursive:true,force:true});
}
