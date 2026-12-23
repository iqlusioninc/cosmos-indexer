// Read the same public sample accounts as the Chrome demo. Loopback only.
import {readFile} from "node:fs/promises";
import {openPortfolio,formatUnits,unsigned} from "../dist/sdk.js";

const args=process.argv.slice(2);
if(args.length && (args.length!==1 || args[0]!=="--watch"))
  throw new Error("Usage: node examples/portfolio.mjs [--watch]");
const port=Number(process.env.EDGE_PORT??8080);
if(!Number.isInteger(port) || port<1 || port>65535)throw new Error("Invalid EDGE_PORT");
const wallet=await openPortfolio({
  api:"http://127.0.0.1:"+port,
  accounts:[
    {coinType:118,address:"cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0"},
    {coinType:60,address:"0x"+"11".repeat(20)}
  ],
  wasm:await readFile(new URL("../dist/key.wasm",import.meta.url))
});
function display(p){
  console.log("Sequence",String(p.seq),"·",p.balances.size,"wallet assets ·",p.margin.size,"margin positions");
  for(const {chain,value} of p.balances.values()){
    const meta=p.metadata.get(value.denom_id);
    if(!meta)throw new Error("Missing asset metadata");
    console.log("  Chain",chain,"·",formatUnits(unsigned(value.amount),meta.decimals),meta.symbol||meta.raw_denom);
  }
  for(const transfer of p.active)console.log("  Transfer",transfer.stage);
  if(p.degraded.length)console.warn("Delayed chains",p.degraded);
}
if(args.length){
  const stop=new AbortController();
  process.once("SIGINT",()=>stop.abort());
  await wallet.watch(stop.signal,display,reason=>console.warn("Waiting for demo.",reason));
}else{
  const result=await wallet.sync(AbortSignal.timeout(10000));
  display(result);
  if(result.balances.size!==5 || !result.margin.size)throw new Error("Expected the local demo dataset");
}
