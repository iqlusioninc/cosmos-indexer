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
  assert.equal(launch.checkpointTB,4.32);
  assert.equal(launch.downloadSeconds,12);
  assert.equal(launch.tailMB,90);
  assert.equal(launch.opsA,5714040);
  assert.equal(launch.costs["R2 history and checkpoints"].toFixed(2),"30.53");
});

test("writer transfer allowance, download floor and checkpoint cadence",()=>{
  const quote=(inputs={})=>model.estimate("launch","base",{checkpointGB:8,...inputs});
  const r=quote({overagePerTB:5});
  assert.equal(r.checkpointTB,23.04);
  assert.equal(r.retainedGB,1536);
  assert.equal(r.writerUploadTB.toFixed(5),"23.05296");
  assert.equal(r.costs["Writer upload overage"].toFixed(3),"15.265");
  assert.equal(r.downloadSeconds,64);
  const slower=quote({checkpointMinutes:30,linkGbps:10});
  assert.equal(slower.downloadSeconds,6.4);
  assert.equal(slower.checkpointTB,11.52);
  assert.equal(slower.retainedGB,768);
  assert.equal(slower.tailMB,180);
  assert.equal(slower.overageTB,0);
  assert.equal(slower.opsA-5187000,(r.opsA-5187000)/2);
  for(const p of [{linkGbps:0},{checkpointMinutes:17},{overagePerTB:-1}])assert.throws(()=>quote(p));
});

test("R2 multipart size grows to keep uploads within 10,000 parts",()=>{
  const writes=bytes=>model.estimate("launch","base",{checkpointGB:bytes/1e9,summaries:0}).opsA;
  const part=8*1024*1024;
  assert.equal(writes(part-1),3000+2880*3);
  assert.equal(writes(part),3000+2880*5);
  assert.equal(writes(10000*part),3000+2880*10004);
  assert.equal(writes(10000*part+1),3000+2880*5005);
  assert.equal(writes(512*2**30),3000+2880*8196);
  assert.throws(()=>writes(512*2**30+1),/512/);
  assert.throws(()=>writes(Number.MAX_VALUE));
});

test("measured high-occupancy checkpoint and larger readers",()=>{
  const dense=model.estimate("dense","base");
  assert.equal(dense.total.toFixed(2),"3651.74");
  assert.equal(dense.costs["Regional readers"],340);
  assert.equal(dense.opsA,8153400);
  assert.equal(dense.checkpointTB,24.768);
  assert.equal(dense.downloadSeconds,68.8);
  assert.equal(model.estimate("dense","base",{checkpointMinutes:30}).total.toFixed(2),"3627.48");
  assert.equal(model.estimate("dense","base",{reuseNodes:true}).total.toFixed(2),"1091.74");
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
test("partial node reuse, dedicated setup and fenced spare capacity",()=>{
  const r=model.estimate("redundant","base",{setupMonths:1});
  assert.equal(r.chainNodes,50);
  assert.deepEqual(r.newNodes,{standard:44,busy:4,injective:2});
  assert.equal(r.total.toFixed(2),"5753.03");
  assert.equal(r.setup,5228);
  assert.equal(r.annualized.toFixed(0),"69036");
  const p=model.estimate("launch","base",{reuseStandard:10,reuseBusy:1,reuseInjective:1,setupMonths:.5});
  assert.equal(p.chainNodes,14);
  assert.equal(p.total.toFixed(2),"2127.03");
  assert.equal(p.setup,861);
  const all=model.estimate("launch","base",{reuseStandard:22,reuseBusy:2,reuseInjective:2});
  assert.equal(all.total,model.estimate("existing","base").total);
  for(const opts of [{copies:0},{reuseStandard:23},{reuseInjective:3},{reuseBusy:3},{writers:3},
    {setupMonths:-1},{sponsorships:1.5},{checkpointDays:1}])
    assert.throws(()=>model.estimate("launch","base",opts));
});
test("wallet traffic follows active users, time in the popup and delta syncs",()=>{
  const quote=overrides=>model.estimate("launch","base",overrides);
  const base=quote({});
  assert.equal(base.sessionKB,8.7);
  assert.equal(base.walletTrafficGB.toFixed(2),"13.05");
  assert.equal(base.usdPerThousandUsers.toFixed(2),"66.44");
  assert.equal(base.averageSyncs.toFixed(2),"1.74");
  assert.equal(base.averageStreams.toFixed(2),"17.36");
  assert.equal(quote({monthlyUsers:0}).usdPerThousandUsers,null);
  assert.equal(quote({opensPerUser:60}).averageSyncs,base.averageSyncs*2);
  assert.equal(quote({sessionSeconds:3,refreshes:0}).sessionKB,3.2);
  assert.equal(quote({sessionsMillions:1}).walletTrafficGB.toFixed(1),"8.7");
  assert.deepEqual(quote(model.inputs("launch","base")),base);
  for(const invalid of [{monthlyUsers:.5},{sessionSeconds:-1},{opensPerUser:-.1},
    {syncKB:-.1},{readerIncludedTB:-1},{monthlyUsers:10,sessionsMillions:1},
    {sessionsMillions:Infinity},{streamBytes:Number.MAX_VALUE}])assert.throws(()=>quote(invalid));
});

test("growth, fleet and large budgets, transfer allowances and user unit costs",()=>{
  for(const [name,users,readers,cost] of [
    ["growth",250000,6,"3425.83"],["fleet",2000000,16,"4523.23"],["large",10000000,20,"8120.59"]
  ]){
    const r=model.estimate(name,"base");
    assert.equal(r.readers,readers);
    assert.equal(r.total.toFixed(2),cost);
    assert.equal(r.averageSyncs,users*90/2592000);
    assert.equal(r.readerOverageTB,0);
    assert.equal(r.usdPerThousandUsers,r.total*1000/users);
  }
  const large=model.estimate("large","base",{readerIncludedTB:.1,readerOveragePerTB:10});
  assert.equal(large.walletTrafficGB,2610);
  assert.equal(large.readerOverageTB.toFixed(2),"0.61");
  assert.equal(large.costs["Reader transfer overage"].toFixed(2),"6.10");
  assert.equal(large.total.toFixed(2),"8126.69");
});
