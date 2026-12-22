import { readFileSync, writeFileSync } from "node:fs";
import model from "../docs/cost-model.js";

const [scenario,profile="base",...overrides]=process.argv.slice(2);
if(scenario==="--html"){
  const load=name=>readFileSync(new URL("../docs/"+name,import.meta.url),"utf8");
  const marker='<script src="cost-model.js"></script>';
  const html=load("costs.html");
  const js=load("cost-model.js");
  if(!html.includes(marker)||/<\/script/i.test(js))throw new Error("Calculator template mismatch");
  const link="https://github.com/iqlusioninc/cosmos-indexer/blob/feature/global-edge-wallet/docs/costs.md";
  const path=process.argv[3]??"cosmos-indexer-costs.html";
  writeFileSync(path,html.replace(marker,()=>"<script>\n"+js+"</script>")
    .replace('href="costs.md"','href="'+link+'"'));
  console.log(path);
}else if(scenario){
  const inputs=overrides.reduce((values,path)=>{
    const data=JSON.parse(readFileSync(path));
    if(!data||typeof data!=="object"||Array.isArray(data))throw new Error("Expected a JSON object");
    return {...values,...data};
  },{});
  const output=model.estimate(scenario,profile,inputs);
  console.log(JSON.stringify({inputs:model.inputs(scenario,profile,inputs),...output},
    (_k,v)=>typeof v==="number"?Math.round(v*10000)/10000:v,2));
}else{
  console.log("Monthly USD     "+Object.keys(model.cases).map(key=>key.padStart(10)).join(""));
  for(const name of Object.keys(model.scenarios)){
    const row=Object.keys(model.cases).map(p=>model.estimate(name,p).total.toFixed(2).padStart(10));
    console.log(name.padEnd(16)+row.join(""));
  }
}
