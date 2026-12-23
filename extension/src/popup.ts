import {verifyBalance} from "./proof.ts";
import {Client,type Config,type Delivery} from "./client.ts";
import {hasher,rawAddress} from "./key.ts";
import {check,hex,unsigned} from "./wire.ts";
import {bonded,empty,formatUnits,lifecycle,rateId,reward,type Portfolio} from "./portfolio.ts";
import {fromBase64,reviewSigned,packetReference,Pending,RejectedTransaction,transactionHash,type RelayPlan} from "./relay.ts";
import {authorize,connect,forget} from "./session.ts";
import {enablePanel,watchVisible} from "./views.ts";
import type {HistoryBucket,TxSummary} from "./schema.ts";
import type {Reference} from "./planner.ts";

const $=<T extends HTMLElement=HTMLElement>(id:string)=>document.getElementById(id) as T;
const tabs=Array.from(document.querySelectorAll<HTMLButtonElement>("nav button"));
const list=$("list");
const pending=new Pending();
let page="assets";
let wallet:Portfolio|undefined;
let active=new AbortController();
declare const __COSMOS_CONFIG:Config;
const config=__COSMOS_CONFIG;
const localDemo=config.api==="http://127.0.0.1:8080" && config.cdn===config.api &&
  !config.auth && !config.backup && !config.relayHost &&
  config.chains[1]?.network==="hub-demo" && config.chains[4]?.network==="injective-demo";
const samples=["cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0","0x"+"11".repeat(20)];
let client:Client;
let access:ReturnType<typeof import("./permissions.ts").permissions>|undefined;
let loadingAccess:Promise<NonNullable<typeof access>>|undefined;
let editing=false;
type Review={chain:number;tx:Uint8Array;effects:Map<string,bigint>;gas:bigint;hash:string;ready:boolean};
let reviewed:Review|undefined;
let submission:{chain:number;hash:string}|undefined;
let receiptWatch=new AbortController();
let revision=0;
let localPlan:{close:()=>void;refresh:()=>void}|undefined;
let proofAttempt=new AbortController();
const pages=new Map<string,HistoryBucket>();
const profiles=new BroadcastChannel("cosmos-indexer:profiles");

function notice(message:string){
  $("notice").textContent=message;
  $("notice").hidden=!message;
}
function report(e:unknown){
  if(e instanceof Error && e.name==="AbortError")return;
  notice(e instanceof Error?e.message:"Unable to complete this operation");
}
function line(tag:string,value:string){
  const el=document.createElement(tag);
  el.textContent=value;
  return el;
}
function row(name:string,detail:string,value:string,note="",container:HTMLElement=list,first=false){
  const card=document.createElement("div");
  card.className="row";
  for(const [label,sub] of [[name,detail],[value,note]]){
    const cell=document.createElement("div");
    if(first && card.childElementCount===1)cell.setAttribute("elementtiming","holding");
    cell.append(line("b",label),line("small",sub));
    card.append(cell);
  }
  container.append(card);
}
function short(s:string){return s.length<=16?s:s.slice(0,8)+"…"+s.slice(-6);}
function network(id:number){return config.chains[id]?.network??"Chain "+id;}
function label(p:Portfolio,id:number){const d=p.metadata.get(id);return d?.symbol || short(d?.raw_denom??"Asset "+id);}
function badge(p:Portfolio,id:number){
  const meta=p.metadata.get(id);
  if(!meta)return "";
  switch(lifecycle(meta)){
    case "DEPRECATED_MIGRATE":return "Migration advised";
    case "PAUSED":return "Paused";
    case "PAUSED_MANUAL_REDEEM":return "Paused · check redemption eligibility";
    default:return "";
  }
}
function assets(p:Portfolio){
  if(p.balances.size)list.append(line("h3","Available in wallet"));
  let first=true;
  for(const [id,{chain,value}] of p.balances){
    const meta=p.metadata.get(value.denom_id);
    const amount=unsigned(value.amount);
    const estimate=pending.estimate(id,amount);
    const trace=meta?.ibc_trace;
    const route=trace?.match(/^transfer\/(channel-\d+)\//)?.[1];
    const detail=network(chain)+(route?" · IBC "+route:meta?.raw_denom.startsWith("ibc/")?" · IBC":"");
    row(label(p,value.denom_id),detail,formatUnits(estimate,meta?.decimals??0),
        estimate!==amount?"Pending":badge(p,value.denom_id),list,first);
    if(trace){
      const info=line("details","");
      info.append(line("summary","Token origin"),line("small",trace),line("small",meta.raw_denom));
      list.append(info);
    }
    first=false;
  }
  if(p.margin.size)list.append(line("h3","Exchange collateral"));
  for(const {chain,value} of p.margin.values()){
    const scale=(p.metadata.get(value.denom_id)?.decimals??0)+value.scale;
    const amount=unsigned(value.total)*(value.negative?-1n:1n);
    row(label(p,value.denom_id),network(chain)+" · #"+BigInt("0x"+hex(value.nonce)),
      formatUnits(amount,scale),value.scale?"Available "+formatUnits(unsigned(value.available),scale):"Net collateral");
  }
  if(p.staking.size)list.append(line("h3","Staking"));
  for(const {chain,value} of p.staking.values()){
    const id=value.denom_id,meta=p.metadata.get(id);
    const rate=p.rates.get(rateId(chain,value));
    const amount=bonded(value,rate),estimate=reward(value,rate);
    const shares=value.kind==="UNBONDING"?formatUnits(BigInt(value.shares),meta?.decimals??0):value.shares+" shares";
    const note=value.unlock_time_ms?new Date(Number(value.unlock_time_ms)).toLocaleDateString():
      estimate===null?"Rewards unavailable":"Est. rewards "+formatUnits(estimate,meta?.decimals??0);
    row(label(p,id)+" · "+value.kind.toLowerCase(),network(chain)+" · "+short(hex(value.validator)),amount===null?shares:formatUnits(amount,(meta?.decimals??0)+18),note);
  }
  if(!list.childElementCount)list.append(line("p",p.seq?"No indexed holdings for these accounts.":"Waiting for the first sync."));
}
function transfers(p:Portfolio){
  const pendingAck=new Set([...p.active,...p.recent].filter(j=>packetReference(j)?.ack));
  for(const [title,journeys] of [
      ["Acknowledgement pending",[...pendingAck]],
      ["In progress",p.active.filter(j=>!pendingAck.has(j))],
      ["Recent",p.recent.filter(j=>!pendingAck.has(j))],
    ] as const){
    if(journeys.length)list.append(line("h3",title));
    for(const j of journeys){
      const id=new TextDecoder().decode(j.ibc_id);
      const type=(j.cctp_id.length || j.stage==="BURNED_ON_SOURCE")?(id?"CCTP → IBC":"CCTP"):"IBC";
      row(type,short(j.source_tx || hex(j.uid)),j.stage.replaceAll("_"," ").toLowerCase(),
          id || short(j.destination_tx));
      const data=packetReference(j);
      if(data){
        const source=network(data.source_id);
        const reason=data.ack?"An acknowledgement was written. The source chain "+source+" still needs it. Check with the local ack command.":
          "Sent from "+source+". Check for a receive on the destination or a timeout on the source with the local relay tool.";
        const hint=line("div",reason);
        hint.className="hint";
        list.append(hint);
        const button=line("button","Save packet references") as HTMLButtonElement;
        button.className="ghost";
        button.onclick=()=>{
          const a=document.createElement("a");
          const url=URL.createObjectURL(new Blob([JSON.stringify(data,null,2)],{type:"application/json"}));
          a.href=url;a.download="ibc-"+data.channel+"-"+data.sequence+".json";a.click();
          setTimeout(()=>URL.revokeObjectURL(url),10000);
        };
        list.append(button);
        if(config.relayHost && config.chains[data.source_id]?.channels?.["transfer/"+data.channel]){
          const prepare=line("button","Prepare relay") as HTMLButtonElement;
          prepare.onclick=()=>void openPlanner(data).catch(report);
          list.append(prepare);
        }
      }
    }
  }
  if(!list.childElementCount)list.append(line("p","No tracked transfers yet."));
}
function addTransactions(entries:TxSummary[],container:HTMLElement){
  for(const tx of entries.slice().reverse()){
    row(network(tx.chain_id),short(hex(tx.tx_hash)),tx.code?"Failed":"Included","#"+tx.height,container);
    const details=line("details","");
    details.append(line("summary","Transaction details"),line("small",tx.kind),
      line("small",hex(tx.tx_hash)),line("small",new Date(Number(tx.time_ms)).toLocaleString()));
    container.append(details);
  }
}
function previous(id:Uint8Array,number:bigint,container:HTMLElement){
  while(number>=0n){
    const cached=pages.get(hex(id));
    if(!cached || cached.number!==number)break;
    addTransactions(cached.entries,container);
    id=cached.previous_bucket;
    number--;
  }
  if(number<0n)return;
  const key=hex(id);
  const button=line("button","Load 50 earlier transactions") as HTMLButtonElement;
  button.className="ghost";
  button.onclick=async()=>{
    button.disabled=true;
    try{
      const result=await client.history(id,number,active.signal);
      if(!button.isConnected)return;
      pages.set(key,result);
      button.remove();
      addTransactions(result.entries,container);
      previous(result.previous_bucket,number-1n,container);
    }catch(e){report(e);button.disabled=false;}
  };
  container.append(button);
}
async function changeAccess(enabled:boolean){
  const current=wallet;
  check(current && !current.profile.privateMode && !editing,"Select a standard wallet");
  if(!!current.profile.includeAuthority===enabled)return;
  stop();
  const updated=empty({...current.profile,id:crypto.randomUUID(),includeAuthority:enabled});
  await client.cache.reset(updated);
  profiles.postMessage("changed");
  if(wallet!==current)return;
  access?.clear();
  render(updated,false);
  start();
}
async function showAccess(){
  loadingAccess??=import("./permissions.js").then(module=>module.permissions(client,changeAccess,report));
  access=await loadingAccess;
  if(page==="access" && !editing && wallet && !wallet.profile.privateMode)access.render(wallet);
}

function render(p:Portfolio,fresh:boolean){
  wallet=p;
  localPlan?.refresh();
  pending.reconcile(p);
  if(submission)showInclusion(p);
  $("overview").hidden=false;
  $("settings").hidden=false;
  const chains=new Set([...p.balances.values(),...p.margin.values(),...p.staking.values()].map(x=>x.chain));
  $("summary").textContent=p.balances.size+" wallet asset"+(p.balances.size===1?"":"s");
  $("network").textContent=(p.profile.demo?"Demo · ":"")+chains.size+" network"+(chains.size===1?"":"s")+" · "+
    (p.profile.privateMode?"Prefix mode":p.profile.keys.length+" address key"+(p.profile.keys.length===1?"":"s"));
  const time=new Date(p.updated);
  $("updated").textContent=p.updated?[time.getHours(),time.getMinutes(),time.getSeconds()]
    .map(x=>String(x).padStart(2,"0")).join(":"):"First sync";
  $("live").textContent=fresh?"Synced":p.seq?"Cached":"Connecting";
  $("live").dataset.fresh=fresh?"yes":"no";
  if(fresh)notice(p.degraded.length?"Delayed chains · "+p.degraded.map(network).join(", "):"");
  for(const tab of tabs){
    tab.hidden=p.profile.privateMode && tab.dataset.page!=="assets";
    if(tab.dataset.page===page)tab.setAttribute("aria-current","page");
    else tab.removeAttribute("aria-current");
  }
  $("relay").hidden=page!=="relay";
  $("access").hidden=page!=="access" || p.profile.privateMode;
  if(!$("access").hidden)void showAccess().catch(report);
  $("verify").hidden=!config.proofs || p.profile.privateMode || page!=="assets";
  list.replaceChildren();
  if(page==="assets")assets(p);
  if(page==="transfers")transfers(p);
  if(page==="history"){
    for(const [i,head] of p.history.entries()){
      if(!head.entries.length && !head.sealed)continue;
      const container=line("section","");
      if(p.history.length>1)container.append(line("h3","Account "+(i+1)));
      list.append(container);
      addTransactions(head.entries,container);
      previous(head.latest_bucket,head.sealed-1n,container);
    }
    if(!list.childElementCount)list.append(line("p","No transactions indexed yet."));
  }
}
function stop(){
  access?.clear();
  clearProof();
  active.abort();
  receiptWatch.abort();
  active=new AbortController();
  revision++;
  reviewed=undefined;
  $("simulation").hidden=true;
  $("send").hidden=true;
  $("delivery-options").hidden=true;
}
function clearProof(){
  proofAttempt.abort();
  proofAttempt=new AbortController();
  $("verified").textContent="";
}
function start(){
  stop();
  if(!wallet || editing || document.hidden)return;
  const signal=active.signal;
  void watchVisible(client,wallet,signal,p=>{if(!signal.aborted)render(p,true);},why=>{
    if(signal.aborted)return;
    $("live").dataset.fresh="no";
    $("live").textContent=wallet?.seq?"Cached":"Offline";
    notice(why);
  }).catch(report);
}
function showDemoOption(){
  const prefix=$<HTMLInputElement>("private").checked;
  const permissions=$<HTMLInputElement>("include-authority");
  permissions.disabled=prefix;
  if(prefix)permissions.checked=false;
  $("try-demo").hidden=!localDemo || !!wallet || !!$<HTMLTextAreaElement>("addresses").value ||
    $<HTMLInputElement>("private").checked;
}
function manage(open:boolean){
  stop();
  editing=open;
  $("setup").hidden=!open;
  $("overview").hidden=open;
  $("settings").hidden=open;
  $("cancel").hidden=$("forget").hidden=!wallet;
  $("addresses").textContent="";
  $("profile").querySelector("textarea")!.value="";
  $<HTMLInputElement>("private").checked=!!wallet?.profile.privateMode;
  $<HTMLInputElement>("include-authority").checked=!!wallet?.profile.includeAuthority;
  showDemoOption();
  notice("");
  if(!open && wallet){render(wallet,false);start();}
}
function clearRelay(){
  revision++;
  receiptWatch.abort();
  reviewed=undefined;
  submission=undefined;
  $("send").hidden=true;
  $("delivery-options").hidden=true;
  $("simulation").hidden=true;
  $("estimate").textContent="";
  $("details").textContent="";
  $("receipt").textContent="";
  $("receipt").dataset.settled="no";
}
async function openPlanner(record:Reference){
  const profile=wallet?.profile.id;
  const current=()=>!!wallet && wallet.profile.id===profile && !wallet.profile.privateMode &&
    [...wallet.active,...wallet.recent].some(j=>JSON.stringify(packetReference(j))===JSON.stringify(record));
  const planner=await import("./planner.js");
  check(wallet && current() && page==="transfers","Packet status changed. Check Transfers again.");
  localPlan?.close();
  page="relay";
  $("connect").textContent="Relay access";
  render(wallet,$("live").dataset.fresh==="yes");
  localPlan=planner.open(config,record,current,clearRelay,()=>revision);
}
function relayError(error:unknown){
  if(error instanceof Error && error.name==="AbortError")return;
  $("receipt").textContent=error instanceof Error && !(error instanceof SyntaxError) && !(error instanceof TypeError)?
    error.message:"Cannot read this plan or transaction. Check both input files.";
}
function loadLocal(kind:"plan"|"signed"){
  const input=$<HTMLInputElement>(kind+"-file");
  $("load-"+kind).onclick=()=>input.click();
  input.onchange=()=>{
    const file=input.files?.[0];
    input.value="";
    if(!file)return;
    if(kind==="plan")localPlan?.close();
    clearRelay();
    const rev=revision;
    const text=$<HTMLTextAreaElement>(kind);
    text.value="";
    void (async()=>{
      check(file.size>0 && file.size<=text.maxLength,"File size is outside the allowed range");
      const value=(await file.text()).trim();
      if(rev!==revision)return;
      if(kind==="signed")fromBase64(value);
      else check(JSON.parse(value)?.message?.packet,"Expected an IBC relay plan");
      text.value=value;
    })().catch(e=>{if(rev===revision)relayError(e);});
  };
}

async function review(){
  clearRelay();
  const rev=revision;
  const plan:RelayPlan=JSON.parse($<HTMLTextAreaElement>("plan").value);
  const tx=fromBase64($<HTMLTextAreaElement>("signed").value.trim());
  const chain=config.chains[plan.chain_id];
  const signer=plan.message.signer;
  check(chain && plan.network===chain.network && signer.slice(0,signer.lastIndexOf("1"))===chain.hrp,"Signer or chain mismatch");
  const fee=reviewSigned(plan,tx);
  const packet=plan.message.packet;
  const transfer=JSON.parse(new TextDecoder("utf8",{fatal:true}).decode(fromBase64(packet.data)));
  check(typeof transfer.amount==="string" && /^[1-9]\d{0,77}$/.test(transfer.amount) &&
    (transfer.memo===undefined || (typeof transfer.memo==="string" && /^[ -~]{0,2048}$/.test(transfer.memo))) &&
    [transfer.sender,transfer.receiver,transfer.denom].every(v=>typeof v==="string" && /^[!-~]{1,256}$/.test(v)),"Unreadable transfer");
  const effects=new Map<string,bigint>();
  const [derive,hash]=await Promise.all([hasher(),transactionHash(tx)]);
  if(rev!==revision)return;
  const sender=hex(derive(chain.coin,rawAddress(signer)));
  check(wallet && !wallet.profile.privateMode,"Relay unavailable for this profile");
  check(!pending.records.has(hash),"This transaction is already pending");
  for(const [id,holding] of wallet.balances){
    if(holding.owner===sender && holding.chain===plan.chain_id &&
       wallet.metadata.get(holding.value.denom_id)?.raw_denom===fee.denom)effects.set(id,-BigInt(fee.amount));
  }
  $("details").textContent=[
    plan.network+" · "+plan.message["@type"].split(".").at(-1),
    packet.source_channel+" → "+packet.destination_channel+" · packet #"+packet.sequence,
    transfer.amount+" "+transfer.denom+" (base units)",
    "Sender "+transfer.sender,"Receiver "+transfer.receiver,"Relayer "+signer,
    "Proof height "+plan.message.proof_height.revision_number+"-"+plan.message.proof_height.revision_height,
    "Timeout height "+packet.timeout_height.revision_number+"-"+packet.timeout_height.revision_height,
    "Timeout timestamp (ns) "+packet.timeout_timestamp,
    ...(transfer.memo?["Packet memo "+JSON.stringify(transfer.memo)]:[]),
    "Fee "+fee.amount+" "+fee.denom+(plan.fee?"":" · plan has no fee quote"),
    "Gas limit "+fee.gas+" · account sequence "+fee.sequence,
    "Transaction hash "+hash,
    "The message matches the plan. Check the chain and signature in your signer.",
  ].join("\n");
  reviewed={chain:plan.chain_id,tx,effects,gas:fee.gas,hash,ready:false};
  $("simulation").hidden=false;
  $<HTMLButtonElement>("simulate").disabled=false;
  $("details").scrollIntoView({block:"nearest"});
}

async function simulate(){
  const item=reviewed;
  const button=$<HTMLButtonElement>("simulate");
  if(!item || item.ready || button.disabled)return;
  button.disabled=true;
  $("receipt").textContent="";
  $("estimate").textContent="Simulating with a blank signature…";
  try{
    const result=await client.submit(item.chain,item.tx,true,active.signal);
    if(item!==reviewed)return;
    check(result.code===0 && result.gas_used>0n,"Transaction simulation failed");
    check(result.gas_used<=item.gas,"Gas limit below simulated usage");
    item.ready=true;
    $("estimate").textContent="Estimated gas "+result.gas_used+" / "+item.gas+
      ". Broadcasting shares your signed transaction with the service.";
    $("simulation").hidden=true;
    $("delivery-options").hidden=false;
    deliveryHint();
    $("send").hidden=false;
    $("send").scrollIntoView({block:"nearest"});
  }catch(error){
    if(item===reviewed){
      $("estimate").textContent="";
      button.disabled=false;
      relayError(error);
    }
  }
}

function deliveryHint(){
  const hints={
    fast:"Send to a sentry and, when available, the predicted proposer.",
    reliable:"Also try a following proposer and backup sentries when available.",
    proposer:"Send only to the predicted proposer. If unavailable, stop. The validator can still share your transaction publicly.",
    sentry:"Send through the primary sentry for normal network propagation."
  };
  $("delivery-hint").textContent=hints[$<HTMLSelectElement>("delivery").value as Delivery];
}

function included(tx:TxSummary){
  const sent=submission;
  if(!sent || tx.chain_id!==sent.chain || hex(tx.tx_hash)!==sent.hash)return false;
  submission=undefined;
  receiptWatch.abort();
  pending.records.delete(sent.hash);
  $("receipt").textContent=(tx.code?"Transaction failed with code "+tx.code:"Transaction included")+
    " at height "+tx.height+" on "+network(tx.chain_id)+". Check the packet status in Transfers. "+sent.hash;
  $("receipt").dataset.settled=tx.code?"no":"yes";
  return true;
}
function showInclusion(p:Portfolio){
  if(submission)for(const head of p.history)for(const tx of head.entries)if(included(tx))return;
}

async function broadcast(){
  const item=reviewed;
  if(!item?.ready)return;
  const delivery=$<HTMLSelectElement>("delivery").value as Delivery;
  reviewed=undefined;
  $("send").hidden=true;
  $("delivery-options").hidden=true;
  $<HTMLTextAreaElement>("signed").value="";
  const sent={chain:item.chain,hash:item.hash};
  submission=sent;
  $("receipt").textContent="Submitting signed packet… "+sent.hash;
  try{
    await pending.broadcast(client,item.chain,item.tx,item.effects,active.signal,delivery);
    if(sent!==submission)return;
    const r=pending.records.get(sent.hash)?.receipt;
    const via=r?.accepted_by?(r.validator.length?
      " via "+r.accepted_by+" "+hex(r.validator).slice(0,10)+"… for height "+r.target_height:
      " via "+r.accepted_by+(r.fallback?" (proposer unavailable)":"")):"";
    $("receipt").textContent="CheckTx accepted"+via+" · inclusion pending · "+sent.hash;
    if(wallet)showInclusion(wallet);
    if(sent===submission && r?.accepted_by && r.fallback!=="not_configured"){
      receiptWatch.abort();
      receiptWatch=new AbortController();
      // Region changes and older edges can lack a receipt. Portfolio SSE
      // remains active and a lost stream never triggers another broadcast.
      void client.inclusion(item.chain,r.tx_hash,AbortSignal.any([active.signal,receiptWatch.signal]))
        .then(tx=>{if(sent===submission)included(tx);}).catch(()=>{});
    }
  }catch(error){
    if(sent!==submission)return;
    if(error instanceof RejectedTransaction){
      submission=undefined;
      relayError(error);
    }else if(delivery==="proposer" && error instanceof Error && error.message==="HTTP 503"){
      $("receipt").textContent="Proposer route unavailable. No sentry fallback was requested. Check the hash before retrying. "+sent.hash;
    }else{
      $("receipt").textContent="Submission unconfirmed. Check this transaction hash before retrying. "+sent.hash;
    }
  }
}

function discard(){
  localPlan?.close();
  stop();wallet=undefined;pages.clear();pending.records.clear();submission=undefined;
  document.querySelectorAll<HTMLInputElement|HTMLTextAreaElement>("textarea,input:not([type=checkbox])").forEach(e=>e.value="");
  list.replaceChildren();
  for(const id of ["summary","updated","network","verified"])$(id).textContent="";
  clearRelay();manage(true);
}
profiles.onmessage=({data})=>{
  if(data==="connected"){start();return;}
  if(data!=="changed")return;
  discard();
  location.reload();
};
async function main(){
  const {cache,saved}=await window.walletStartup;
  client=new Client(config,cache,authorize(config));
  void enablePanel($<HTMLButtonElement>("open-panel"),report).catch(report);
  $("endpoint").textContent=new URL(config.api).host;
  $("connect").hidden=!config.auth;
  $("connect").onclick=()=>{void connect(page==="relay").then(()=>{
    profiles.postMessage("connected");
    start();
  }).catch(report);};
  $("settings").onclick=()=>manage(true);
  $("cancel").onclick=()=>manage(false);
  $("forget").onclick=()=>void (async()=>{
    stop();
    await client.cache.reset();
    profiles.postMessage("changed");
    discard();
    await forget(config);
  })().catch(report);
  $("profile").oninput=showDemoOption;
  $("try-demo").onclick=()=>{
    showDemoOption();
    if(!$("try-demo").hidden)void watchAccounts(samples,true).catch(report);
  };
  $("profile").onsubmit=event=>{
    event.preventDefault();
    void watchAccounts($<HTMLTextAreaElement>("addresses").value.trim().split(/\s+/),false).catch(report);
  };
  let savingProfile=false;
  async function watchAccounts(lines:string[],demo:boolean){
    if(savingProfile)return;
    savingProfile=true;
    try{
      const privateMode=!demo && $<HTMLInputElement>("private").checked;
      check(lines.length>=1 && lines.length<=3,"Enter one to three addresses");
      const derive=await hasher();
      const keys=lines.map(line=>{
        if(/^0x/i.test(line))check(/^0x[0-9a-f]{40}$/i.test(line),"Enter a 20-byte public EVM address");
        const hrp=line.slice(0,line.lastIndexOf("1"));
        const coin=/^0x/i.test(line)?60:Object.values(config.chains).find(c=>c.hrp===hrp)?.coin;
        check(coin!==undefined,"Unrecognized address prefix");
        return derive(coin,rawAddress(line));
      });
      const distinct=[...new Map(keys.map(k=>[hex(k),k])).values()];
      const includeAuthority=demo || (!privateMode && $<HTMLInputElement>("include-authority").checked);
      const p=empty({id:crypto.randomUUID(),keys:distinct,network:config.api,privateMode,demo,includeAuthority});
      await client.cache.reset(p);
      profiles.postMessage("changed");
      localPlan?.close();
      pending.records.clear();pages.clear();clearRelay();
      document.querySelectorAll("textarea").forEach(e=>e.value="");
      $("verified").textContent="";
      page="assets";wallet=p;manage(false);
    }finally{savingProfile=false;}
  }
  for(const t of tabs)t.onclick=()=>{
    if(page==="access" && t.dataset.page!=="access")access?.clear();
    page=t.dataset.page!;
    $("connect").textContent=page==="relay"?"Relay access":"Connect";
    if(wallet)render(wallet,$("live").dataset.fresh==="yes");
  };
  $("proof-form").oninput=clearProof;
  $("proof-form").onsubmit=event=>{
    event.preventDefault();
    clearProof();
    const signal=proofAttempt.signal;
    $("verified").textContent="Checking historical proof…";
    void (async()=>{
      check(wallet,"Wallet missing");
      const header=JSON.parse($<HTMLTextAreaElement>("header").value);
      const denom=$<HTMLTextAreaElement>("denom").value.trim();
      const owner=$<HTMLTextAreaElement>("owner");
      const address=owner.value.trim();
      owner.value="";
      const amount=await verifyBalance(config,wallet,header,address,denom,signal);
      if(!signal.aborted)$("verified").textContent="Verified "+header.network+" at state height "+
        (BigInt(header.height)-1n)+" · "+amount+" "+denom+" (base units)";
    })().catch(e=>{
      if(!signal.aborted)$("verified").textContent=e instanceof Error?e.message:"Unable to verify proof";
    });
  };
  loadLocal("plan");loadLocal("signed");
  $("review").onsubmit=event=>{event.preventDefault();void review().catch(relayError);};
  $("review").oninput=event=>{
    if(event.target===$("plan"))localPlan?.close();
    clearRelay();
  };
  $("simulate").onclick=()=>void simulate();
  $("send").onclick=()=>void broadcast();
  $("delivery").onchange=deliveryHint;
  document.addEventListener("visibilitychange",()=>document.hidden?stop():start());
  window.addEventListener("pagehide",stop);
  wallet=saved?.profile.network===config.api?saved:undefined;
  if(location.hash==="#relay" && wallet && !wallet.profile.privateMode){
    page="relay";
    $("connect").textContent="Relay access";
    $("open-tab").hidden=true;
  }
  manage(!wallet);
  performance.mark("portfolio-rendered");
}
void main().catch(report);
