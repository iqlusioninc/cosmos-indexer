// Measure the browser action separately from navigating a tab to popup.html.
// The driving document is a same-extension tab. No injected page script or
// added permission is needed in the actual popup.
import assert from "node:assert/strict";

export async function toolbarOpens(page,count=25){
  await page.bringToFront();
  const samples=[];
  for(let i=0;i<count;i++){
    const row=await page.evaluate(async()=>{
      const until=async(probe,reason)=>{
        const end=performance.now()+3000;
        do{
          const v=probe();
          if(v)return v;
          await new Promise(resolve=>setTimeout(resolve,10));
        }while(performance.now()<end);
        throw new Error(reason);
      };
      const views=()=>chrome.extension.getViews({type:"popup"});
      if(views().length)throw new Error("Previous toolbar popup still present");
      const start=performance.timeOrigin+performance.now();
      await chrome.action.openPopup();
      const win=await until(()=>views().find(v=>v.location.pathname==="/popup.html"),"Toolbar view not found");
      let paint=0;
      const observer=new win.PerformanceObserver(entries=>{
        for(const e of entries.getEntries()){
          if(e.identifier==="holding" && e.renderTime>0 && !paint)paint=e.renderTime;
        }
      });
      observer.observe({type:"element",buffered:true});
      try{
        const perf=win.performance;
        const mark=name=>perf.getEntriesByName(name)[0]?.startTime;
        await until(()=>mark("portfolio-rendered") && paint,"Holding did not paint in toolbar popup");
        if(win.document.querySelector("#summary")?.innerText!=="5 wallet assets" ||
           !win.document.querySelector('[elementtiming="holding"]')?.innerText ||
           win.document.querySelector("#live")?.innerText!=="Cached"){
          throw new Error("Expected offline cached holdings");
        }
        const navigation=perf.timeOrigin-start;
        return {
          action_to_navigation_ms:navigation,
          started_ms:mark("cache-open-start"),
          cached_ms:mark("cache-loaded"),
          cached_dom_ms:mark("portfolio-rendered"),
          first_contentful_paint_ms:mark("first-contentful-paint"),
          first_holding_ms:paint,
          action_to_holding_ms:navigation+paint
        };
      }finally{
        observer.disconnect();
        win.close();
        await until(()=>views().length===0,"Toolbar popup did not close");
      }
    });
    assert.ok(Object.values(row).every(Number.isFinite));
    assert.ok(row.action_to_holding_ms>0 && row.first_holding_ms>0);
    samples.push(row);
  }
  const report={};
  for(const key of Object.keys(samples[0])){
    const values=samples.map(r=>r[key]).sort((a,b)=>a-b);
    const percentile=p=>Number(values[Math.ceil(p*values.length)-1].toFixed(2));
    report[key]={n:values.length,p50:percentile(.5),p95:percentile(.95)};
  }
  console.log("Cached toolbar popups",JSON.stringify(report));
}
