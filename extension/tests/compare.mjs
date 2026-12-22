// Measure two already configured test profiles. This runner does not interact
// with onboarding, unlock prompts, signing dialogs or the contents of a wallet.
import { chromium } from "playwright";
import { readFileSync, realpathSync, lstatSync } from "node:fs";
import { join } from "node:path";
import assert from "node:assert/strict";

const config=JSON.parse(readFileSync(process.argv[2],"utf8"));
const rounds=config.rounds??20;
assert.ok(Number.isInteger(rounds) && rounds>=2 && rounds<=1000);
assert.match(config.region,/^[a-zA-Z0-9_-]{1,24}$/);
const wallets=[config.indexer, config.reference];
for(const wallet of wallets){
  wallet.extension=realpathSync(wallet.extension);
  wallet.profile=realpathSync(wallet.profile);
  assert.ok(lstatSync(wallet.profile).isDirectory());
  assert.match(wallet.popup,/^chrome-extension:\/\/[a-p]{32}\/[a-zA-Z0-9._/#-]+$/);
  assert.ok(typeof wallet.selector==="string" && wallet.selector.length>0);
  wallet.version=JSON.parse(readFileSync(join(wallet.extension,"manifest.json"))).version;
}
assert.notEqual(wallets[0].profile,wallets[1].profile);
const samples=[];
async function measure(wallet, round){
  const browser=await chromium.launchPersistentContext(wallet.profile,{
    channel:"chromium",headless:config.headless??true,viewport:{width:400,height:600},
    args:["--disable-extensions-except="+wallet.extension,"--load-extension="+wallet.extension],
  });
  try{
    for(const kind of ["browser_cold","reopen"]){
      const page=await browser.newPage();
      await page.addInitScript(selector=>{
        const probe=()=>{
          const element=document.querySelector(selector);
          if(!element || !element.textContent?.trim() || !element.checkVisibility({visibilityProperty:true}))
            return;
          performance.mark("wallet-contents-visible");
          observer.disconnect();
        };
        const observer=new MutationObserver(probe);
        observer.observe(document,{attributes:true,subtree:true,childList:true,characterData:true});
      },wallet.selector);
      await page.goto(wallet.popup,{waitUntil:"commit"});
      await page.waitForFunction(()=>performance.getEntriesByName("wallet-contents-visible").length &&
          performance.getEntriesByName("first-contentful-paint").length,undefined,{timeout:15000});
      const times=await page.evaluate(()=>({
        dom_ms:performance.getEntriesByName("wallet-contents-visible")[0].startTime,
        fcp_ms:performance.getEntriesByName("first-contentful-paint")[0].startTime,
      }));
      const sample={region:config.region,round,kind,wallet:wallet===wallets[0]?"indexer":"reference",
                    version:wallet.version,...times};
      samples.push(sample);
      console.log(JSON.stringify(sample));
      await page.close();
    }
  }finally{await browser.close();}
}
for(let round=1;round<=rounds;round++){
  for(const wallet of round%2?wallets:[...wallets].reverse())await measure(wallet,round);
}
for(const kind of ["browser_cold","reopen"]){
  for(const metric of ["dom_ms","fcp_ms"]){
    const rows=["indexer","reference"].map(wallet=>{
      const times=samples.filter(s=>s.kind===kind && s.wallet===wallet).map(s=>s[metric]).sort((a,b)=>a-b);
      assert.equal(times.length,rounds);
      return {wallet,p50:times[Math.ceil(rounds*.5)-1],p99:times[Math.ceil(rounds*.99)-1]};
    });
    console.log(JSON.stringify({region:config.region,kind,metric,rounds,rows,
      ratio:rows[0].p50>0?rows[1].p50/rows[0].p50:null}));
  }
}
