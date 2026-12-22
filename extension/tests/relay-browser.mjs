// No usable signature and no transaction RPC. Intercept both paths on the
// demo origin to check which bytes leave the popup for each explicit action.
import assert from "node:assert/strict";
import {createHash} from "node:crypto";
import {forSimulation,signRelay} from "../dist/relay.js";
import {variable,decode,encode} from "../dist/wire.js";

function auth(){
  const join=(...items)=>Uint8Array.from(items.flatMap(i=>Array.from(i)));
  const blob=(tag,b)=>join([tag*8+2],variable(BigInt(b.length)),b);
  const str=(tag,s)=>blob(tag,new TextEncoder().encode(s));
  const num=(tag,n)=>join([tag*8],variable(BigInt(n)));
  const info=blob(1,join(blob(2,blob(1,num(1,1))),num(3,123)));
  const coin=blob(1,join(str(1,"uatom"),str(2,"1999")));
  return join(info,blob(2,join(coin,num(2,500000))));
}

export async function checkRelay(page,api){
  const signer="cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0";
  const transfer={sender:signer,receiver:"local-test-receiver",amount:"2400000",denom:"uatom",memo:"demo"};
  const packet={source_port:"transfer",source_channel:"channel-141",destination_port:"transfer",
    destination_channel:"channel-0",sequence:"42",data:Buffer.from(JSON.stringify(transfer)).toString("base64"),
    timeout_timestamp:"0",timeout_height:{revision_number:"1",revision_height:"1111"}};
  const plan={chain_id:1,network:"hub-demo",message:{"@type":"/ibc.core.channel.v1.MsgTimeout",
    signer,packet,proof_height:packet.timeout_height,proof_unreceived:"AQ==",next_sequence_recv:"42"},
    fee:{amount:"1999",denom:"uatom",gas_limit:"500000"}};
  const signed=await signRelay(plan,auth(),7n,async()=>new Uint8Array(64).fill(8));
  const digest=createHash("sha256").update(signed).digest();
  const calls=[];
  const reply=async route=>{
    const r=route.request(),kind=new URL(r.url()).pathname;
    const tx=decode("TxRequest",r.postDataBuffer());
    calls.push([kind,tx.chain_id,Buffer.from(tx.tx_bytes).toString("base64")]);
    const result=encode("TxResult",{gas_used:250000n,tx_hash:digest});
    await route.fulfill({contentType:"application/x-protobuf",body:Buffer.from(result)});
  };
  await page.route(api+"/v1/simulate",reply);
  await page.route(api+"/v1/broadcast",reply);
  await page.click("[data-page=relay]");
  assert.equal(await page.getAttribute("#open-tab","href"),"popup.html#relay");
  const planText=JSON.stringify(plan);
  const txText=Buffer.from(signed).toString("base64");
  for(const [field,name,text] of [["plan","plan.json",planText],["signed","signed.b64",txText]]){
    await page.setInputFiles("#"+field+"-file",{name,mimeType:"text/plain",buffer:Buffer.from(text+"\n")});
    await page.waitForFunction(([id,value])=>document.getElementById(id).value===value,[field,text],{timeout:3000});
  }
  await page.click("#review .primary");
  await page.locator("#simulate").waitFor({timeout:5000});
  const details=await page.locator("#details").innerText();
  assert.match(details,/Fee 1999 uatom/);
  assert.match(details,/packet #42/);
  assert.ok(details.includes(digest.toString("hex")));
  assert.equal(await page.isVisible("#send"),false);
  assert.deepEqual(calls,[]);
  await page.click("#simulate");
  await page.locator("#send").waitFor({timeout:5000});
  assert.deepEqual(calls,[["/v1/simulate",1,Buffer.from(forSimulation(signed)).toString("base64")]]);
  await page.fill("#plan",JSON.stringify({...plan,fee:{...plan.fee,amount:"2"}}));
  assert.equal(await page.isVisible("#send"),false);
  await page.click("#review .primary");
  await page.getByText(/Fee or gas limit differs/).waitFor({timeout:3000});
  assert.equal(calls.length,1);
  await page.fill("#plan",planText);
  await page.click("#review .primary");
  await page.click("#simulate");
  await page.click("#send");
  await page.getByText(/inclusion pending/).waitFor({timeout:3000});
  assert.equal(calls.length,3);
  assert.deepEqual(calls[2],["/v1/broadcast",1,txText]);
  assert.equal(await page.inputValue("#signed"),"");
  assert.equal(await page.isVisible("#send"),false);
  await page.unroute(api+"/v1/simulate",reply);
  await page.unroute(api+"/v1/broadcast",reply);
  console.log("Local relay review, fee mismatch, masked simulation and explicit synthetic broadcast passed");
}
