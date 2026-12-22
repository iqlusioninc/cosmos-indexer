// USD planning inputs for a 30-day month. Replace assumptions with regional
// quotes and measurements. The same model runs in the browser and the CLI.
const CosmosCosts = (() => {
  const base = Object.freeze({
    chains: 25, reuseNodes: false, regions: 4, perRegion: 1, edge: 25,
    copies: 1, writers: 1, reuseStandard: 0, reuseBusy: 0, reuseInjective: 0,
    setupMonths: 0,
    standard: 85, busy: 147, injective: 198, broker: 70, writer: 147,
    observer: 8.50, operations: 60, plan: 25, dnsMillions: 2,
    monthlyUsers: 50000, opensPerUser: 30, alchemyMillions: 150, solana: 49,
    sessionSeconds: 30, refreshes: 2, syncKB: 2, streamBytes: 100,
    readerIncludedTB: 20, readerOveragePerTB: 0,
    summaries: 100, summaryBytes: 50, months: 12,
    checkpointGB: 1.5, checkpointDays: 2, checkpointMinutes: 15, classBMillions: 1,
    writerIncludedTB: 20, overagePerTB: 0, linkGbps: 1,
    r2GB: 0.0185, framesKBps: 100, extraTransit: 0,
    sponsorships: 0, gasUSD: 0,
  });
  const cases = {
    lean: {standard:70, busy:100, injective:147, broker:40, writer:85, operations:35,
      edge:23.37, observer:4.54, alchemyMillions:80, summaries:50, checkpointGB:0.6},
    base: {},
    high: {standard:150, busy:198, injective:300, broker:147, writer:250, operations:250,
      edge:65, observer:25, plan:250, alchemyMillions:500, solana:499,
      summaries:500, checkpointGB:4, extraTransit:150},
  };
  const scenarios = {
    pilot: {chains:4},
    launch: {chains:25},
    growth: {chains:25,regions:6,monthlyUsers:250000,dnsMillions:4,classBMillions:3,operations:100},
    dense: {chains:25,checkpointGB:8.6},
    existing: {chains:25, reuseNodes:true},
    redundant: {chains:25, perRegion:2, copies:2, writers:2},
    all: {chains:30},
    fleet: {chains:30, regions:8, perRegion:2, plan:250, monthlyUsers:2000000,
      dnsMillions:30, classBMillions:20, operations:180},
    large: {chains:30, regions:10, perRegion:2, plan:250, monthlyUsers:10000000,
      writers:2, checkpointGB:17.2, dnsMillions:150, classBMillions:100, operations:360},
  };
  const integer = (v, min, max) => Number.isInteger(v) && v>=min && v<=max;
  function inputs(scenario="launch", profile="base", overrides={}) {
    if(!Object.hasOwn(cases,profile) || !Object.hasOwn(scenarios,scenario))
      throw new Error("Unknown scenario or profile");
    // More memory per reader and at the writer for the measured workload
    // with 5M active wallets and 122M unsealed transaction summaries.
    const dense={lean:{edge:70,writer:147},base:{edge:85,writer:198},high:{edge:147,writer:300}};
    const large={lean:{edge:85,writer:198},base:{edge:147,writer:300},high:{edge:198,writer:450}};
    const options={...base,...cases[profile],...scenarios[scenario],
      ...(scenario==="dense"?dense[profile]:scenario==="large"?large[profile]:{}),...overrides};
    if(scenario==="growth"&&profile==="high"&&!Object.hasOwn(overrides,"operations"))
      options.operations=cases.high.operations;
    // Older override files supplied total sessions instead of a user count.
    if(Object.hasOwn(overrides,"sessionsMillions")){
      const sessions=overrides.sessionsMillions;
      if(!Number.isFinite(sessions)||sessions<0)throw new Error("Invalid monthly sessions");
      if(!Object.hasOwn(overrides,"monthlyUsers") && Number.isFinite(options.opensPerUser) && options.opensPerUser>0){
        options.monthlyUsers=Math.ceil(sessions*1e6/options.opensPerUser);
        if(options.monthlyUsers)options.opensPerUser=sessions*1e6/options.monthlyUsers;
      }
      if(Math.abs(sessions*1e6-options.monthlyUsers*options.opensPerUser)>.0001)
        throw new Error("Use a whole user count and consistent monthly sessions");
      delete options.sessionsMillions;
    }
    for(const [key,value] of Object.entries(options)){
      if(!Object.hasOwn(base,key) ||
        (key==="reuseNodes"? typeof value!=="boolean" : !Number.isFinite(value) || value<0))
        throw new Error("Invalid input "+key);
    }
    if(!integer(options.chains,4,30)||!integer(options.regions,1,10)||!integer(options.perRegion,1,2)||
       !integer(options.months,1,120)||!integer(options.checkpointDays,2,30))
      throw new Error("Use 4–30 chains, 1–10 regions, 1–2 readers, 1–120 months and 2–30 checkpoint days");
    if(!integer(options.copies,1,2)||!integer(options.writers,1,2))
      throw new Error("Use one or two node copies and one or two origin hosts");
    if(![5,10,15,20,30,60].includes(options.checkpointMinutes))
      throw new Error("Choose 5, 10, 15, 20, 30 or 60 minutes between checkpoints");
    if(options.checkpointGB>512*2**30/1e9)
      throw new Error("Checkpoint exceeds the 512 GiB maximum map size");
    if(options.linkGbps<=0)throw new Error("Enter a positive download speed");
    if(!Number.isSafeInteger(options.monthlyUsers))throw new Error("Enter a whole user count");
    if(!options.reuseNodes && (!integer(options.reuseStandard,0,(options.chains-3)*options.copies) ||
       !integer(options.reuseBusy,0,2*options.copies)||!integer(options.reuseInjective,0,2)))
      throw new Error("Existing nodes must be whole counts within the selected deployment");
    if(!Number.isSafeInteger(options.sponsorships))throw new Error("Enter a whole transaction count");
    return {...options,sessionsMillions:options.monthlyUsers*options.opensPerUser/1e6};
  }
  function estimate(scenario, profile, overrides) {
    const p=inputs(scenario,profile,overrides);
    const seconds=30*86400, readers=p.regions*p.perRegion;
    const standard=p.reuseNodes?0:(p.chains-3)*p.copies-p.reuseStandard;
    const busy=p.reuseNodes?0:2*p.copies-p.reuseBusy;
    const injective=p.reuseNodes?0:2-p.reuseInjective;
    const nodes=standard*p.standard+busy*p.busy+injective*p.injective;
    const origin=3*p.broker+p.writers*p.writer;
    const summaries=p.summaries*seconds;
    const pages=Math.ceil(summaries/50);
    const historyGB=summaries*p.summaryBytes/1e9*p.months;
    const perDay=1440/p.checkpointMinutes;
    const retainedGB=perDay*p.checkpointDays*p.checkpointGB;
    const checkpointTB=perDay*30*p.checkpointGB/1000;
    const writerUploadTB=checkpointTB+historyGB/p.months/1000;
    const overageTB=Math.max(0,writerUploadTB-p.writerIncludedTB);
    const downloadSeconds=8*p.checkpointGB/p.linkGbps;
    const tailMB=p.framesKBps*p.checkpointMinutes*60/1000;
    // Match s3transfer's ChunksizeAdjuster and the R2 limit of 10,000 parts.
    let chunks=p.checkpointGB*1e9/(8*1024*1024);
    while(chunks>10000)chunks/=2;
    // Includes the frame index, signed manifest and any multipart start and completion.
    const checkpointOps=perDay*30*(chunks===0?0:chunks<1?3:Math.ceil(chunks)+4);
    const opsA=pages+checkpointOps+3000;
    const r2=Math.ceil(Math.max(0,historyGB+retainedGB-10))*p.r2GB+
      Math.ceil(Math.max(0,opsA-1000000)/1000000)*4.5+
      Math.ceil(Math.max(0,p.classBMillions-10))*.36;
    const loadBalancer=5+Math.max(0,readers-2)*5+10+
      Math.ceil(Math.max(0,p.dnsMillions-.5)*2)*.5;
    const workerRequests=p.sessionsMillions*2;
    const worker=5+Math.max(0,workerRequests-10)*.30+Math.max(0,workerRequests*3-30)*.02;
    const sessions=p.sessionsMillions*1e6;
    const averageStreams=sessions*p.sessionSeconds/seconds;
    const averageSyncs=sessions*(1+p.refreshes)/seconds;
    // Decimal kB and GB. One initial sync, one stream handshake (1 kB),
    // then a budget for 2-second comments, notifications and delta syncs.
    const sessionKB=(1+p.refreshes)*p.syncKB+1+
      (Math.ceil(p.sessionSeconds/2)+p.refreshes)*p.streamBytes/1000;
    const walletTrafficGB=p.sessionsMillions*sessionKB;
    const readerOverageTB=Math.max(0,walletTrafficGB/1000-readers*p.readerIncludedTB);
    const evm=Math.min(300,p.alchemyMillions)*.50+Math.max(0,p.alchemyMillions-300)*.45;
    const costs={
      "Chain nodes":nodes,
      "Brokers and origin":origin,
      "Regional readers":readers*p.edge,
      "External listeners and RPC":4*p.observer+evm+p.solana,
      "Cloudflare plan, LB and issuer":p.plan+loadBalancer+worker,
      "R2 history and checkpoints":r2,
      "Writer upload overage":overageTB*p.overagePerTB,
      "Reader transfer overage":readerOverageTB*p.readerOveragePerTB,
      "Monitoring, backups and extra transit":p.operations+p.extraTransit,
      "Sponsored gas":p.sponsorships*p.gasUSD,
    };
    const total=Object.values(costs).reduce((a,b)=>a+b,0);
    const setup=(nodes+origin)*p.setupMonths;
    const monthlyFramesGB=readers*p.framesKBps*seconds/1e6;
    if(!Number.isFinite(total*12+setup+monthlyFramesGB+downloadSeconds+tailMB+writerUploadTB+
      averageStreams+averageSyncs+walletTrafficGB+sessionKB+opsA))
      throw new Error("Input too large");
    return {costs,total,setup,annualized:total*12,monthlyFramesGB,
      averageStreams,averageSyncs,walletTrafficGB,readerOverageTB,sessionKB,
      usdPerThousandUsers:p.monthlyUsers?total*1000/p.monthlyUsers:null,
      checkpointTB,writerUploadTB,overageTB,downloadSeconds,tailMB,
      historyGB,retainedGB,opsA,readers,chainNodes:standard+busy+injective,
      newNodes:{standard,busy,injective}};
  }
  return {base,cases,scenarios,inputs,estimate};
})();
if(typeof module!=="undefined")module.exports=CosmosCosts;
