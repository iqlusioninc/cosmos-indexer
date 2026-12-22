import test from "node:test";
import assert from "node:assert/strict";
import model from "../docs/cost-model.js";

test("25 chains include two Injective nodes, readers are priced independently",()=>{
  const launch=model.estimate("launch","base");
  const reuse=model.estimate("existing","base");
  assert.equal(launch.readers,4);
  assert.equal(launch.chainNodes,26);
  assert.equal(launch.total.toFixed(2),"3322.03");
  assert.equal(reuse.total.toFixed(2),"762.03");
  assert.equal(launch.costs["Chain nodes"],22*85+147*2+198*2);
  assert.equal(launch.monthlyFramesGB,1036.8);
  assert.equal(launch.opsA,5711160);
  assert.equal(launch.costs["R2 history and checkpoints"].toFixed(2),"30.53");
});

test("relay fees, archive retention, ingress, and plan changes",()=>{
  const estimate=inputs=>model.estimate("launch","base",inputs);
  assert.equal(estimate({sponsorships:20000,gasUSD:.05}).costs["Sponsored gas"],1000);
  assert.equal(estimate({checkpointDays:30}).retainedGB,4320);
  assert.equal(estimate({summaries:0,checkpointGB:0}).costs["R2 history and checkpoints"],0);
  assert.equal(estimate({perRegion:2}).costs["Regional readers"],200);
  assert.equal(estimate({perRegion:2}).costs["Cloudflare plan, LB and issuer"],76.5);
  for(const p of [{regions:0},{chains:4.5},{broker:-1},{solana:Infinity},{bogus:4}]){
    assert.throws(()=>estimate(p));
  }
});
