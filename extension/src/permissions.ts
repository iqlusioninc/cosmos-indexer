/** Lazy UI for chain permissions and opt-in local signature receipts. */
import type {Portfolio} from "./portfolio.ts";
import type {Client} from "./client.ts";
import type {Authority,AuthorityCoverage,Permission,AccountKey} from "./schema.ts";
import type {AuthorityQuery,AuthorityView,KeyPosition} from "./authority.ts";
import {verifyAdr36,receipt} from "./adr36.ts";
import {hasher,rawAddress} from "./key.ts";
import {check,hex} from "./wire.ts";

const $=<T extends HTMLElement=HTMLElement>(id:string)=>document.getElementById(id) as T;
const field=(id:string)=>$<HTMLInputElement>(id);
const select=(id:string)=>$<HTMLSelectElement>(id);
const short=(address:string)=>address?address.slice(0,10)+"…"+address.slice(-6):"Unknown signer";
const date=(ms:bigint)=>new Date(Number(ms)).toLocaleString();
const name=(url:string)=>url.split(".").at(-1) || "Custom";
function node(tag:string,text:string,style=""){
  const el=document.createElement(tag);
  // Chain-defined labels and memo restrictions may include control characters.
  el.textContent=text.replace(/[\u0000-\u001f\u007f\u202a-\u202e\u2066-\u2069]/g,"\ufffd");
  if(style)el.className=style;
  return el;
}
function entry(root:HTMLElement,title:string,lines:string[],open=false){
  const el=document.createElement("details");
  el.className="entry";
  el.open=open;
  el.append(node("summary",title));
  for(const line of lines)if(line)el.append(node("small",line));
  root.append(el);
}
function formatKey(k:AccountKey){
  if(!k.key_type)return "Signing key unavailable";
  return k.key_type.replace(/^\/cosmos\.crypto\./,"").replace(/\.PubKey$/,"")+
    (k.natural_address && k.natural_address!==k.address?" · distinct key address":"");
}

function permission(root:HTMLElement,g:Permission,outgoing:boolean){
  const lines=[
    "From "+g.granter,"To "+g.grantee,
    g.kind==="authz"?"Message "+g.message_type:"Fee allowance",
    "Type "+g.authorization_type,
    g.expires_ms?"Expires "+date(g.expires_ms):g.opaque?"Expiration unknown":"No expiration",
    g.opaque?"Custom permissions. Restrictions could not be decoded. Review on chain.":"",
    g.authorization_type==="/cosmos.authz.v1beta1.GenericAuthorization"?
      "Generic authorization covers the whole message type. Check what the chain permits.":"",
    /\/cosmos\.auth\.v1beta1\.Msg(Rotate|Change)PubKey$/.test(g.message_type)?
      "The ADR-034 draft restricts rotation to direct transactions. A grant alone does not establish rekey access.":"",
    g.allowed_messages.length?"Only these messages · "+g.allowed_messages.join(", "):"",
    g.period_ms?"Period "+g.period_ms+" ms · recorded reset "+date(g.period_reset_ms):"",
  ];
  for(const v of g.limits){
    const coins=v.coins.map(c=>c.amount+" "+c.denom).join(", ");
    const label=({spend:"Spend",stake:"Stake",transfer:"IBC transfer",period_limit:"Period limit",
      period_left:"Recorded period balance"} as Record<string,string>)[v.kind]??v.kind;
    lines.push(label+" · "+(coins || (v.kind==="period_left"?"None remaining":"No amount set")));
    if(v.port || v.channel)lines.push("Route "+v.port+"/"+v.channel);
    if(v.allow.length)lines.push("Allow only "+v.allow.join(", "));
    if(v.deny.length)lines.push("Exclude "+v.deny.join(", "));
    if(v.memos.length)lines.push("Packet data "+v.memos.map(m=>JSON.stringify(m)).join(", "));
  }
  lines.push("Last indexed change at block "+g.height);
  entry(root,(g.kind==="authz"?name(g.message_type):"Fees")+
    (outgoing?" to "+short(g.grantee):" from "+short(g.granter))+(g.opaque?" · unknown limits":""),lines);
}

function rows(root:HTMLElement,a:Authority,id:number){
  const heading=(title:string,n:number)=>{if(n)root.append(node("h3",title+" · "+n));};
  const chain=<T extends {chain_id:number}>(list:T[])=>list.filter(k=>k.chain_id===id);
  const keys=chain(a.keys),controlled=chain(a.controlled),withdrawals=chain(a.withdrawals);
  const rotations=a.rotations.filter(r=>r.keys[0].chain_id===id);
  const actions=chain(a.actions);
  heading("Signing keys",keys.length);
  for(const k of keys){
    entry(root,formatKey(k),["Account "+k.address,"Indexed from block "+k.height+
      (k.ordered?" · transaction "+k.tx_index:""),k.natural_address?"Key address "+k.natural_address:"",
      k.key_type?"Type "+k.key_type:"",k.key_bytes.length?"Public key protobuf "+hex(k.key_bytes):""]);
  }
  heading("Other accounts controlled by this key",controlled.length);
  for(const k of controlled)entry(root,short(k.address),["Stable account "+k.address,"Key address "+k.natural_address,
    "Use this account address to watch its portfolio separately."]);
  for(const outgoing of [true,false]){
    const grants=chain(outgoing?a.granted:a.received);
    heading(outgoing?"Granted by you":"Received by you",grants.length);
    for(const g of grants)permission(root,g,outgoing);
  }
  heading("Reward destinations",withdrawals.length);
  for(const w of withdrawals)entry(root,"Rewards to "+short(w.recipient),
    ["Delegator "+w.delegator,"Withdraw to "+w.recipient,"Last indexed change at block "+w.height]);
  heading("Key changes",rotations.length);
  for(const r of rotations){
    const [old,current]=r.keys;
    entry(root,"Block "+current.height+" · transaction "+current.tx_index,
      [date(r.time_ms),"Account "+current.address,"Previous "+old.natural_address,"New "+current.natural_address,
        "Transaction "+hex(r.tx_hash)]);
  }
  heading("Permission activity",actions.length);
  for(const m of actions){
    const kind=({execute:"Delegated execution",grant:"Grant",revoke:"Revocation",allow_fees:"Fee allowance",
      revoke_fees:"Fee revocation",set_withdraw:"Reward destination"} as Record<string,string>)[m.action]??m.action;
    entry(root,kind+" · "+name(m.message_type),[date(m.time_ms),"Block "+m.height+" · transaction "+
      m.tx_index+" · message "+m.msg_index+(m.action==="execute"?" · inner "+m.inner_index:""),
      m.message_type,"From "+(m.granter||"Signer unavailable for this message type"),"To "+m.grantee,"Transaction "+hex(m.tx_hash)]);
  }
}

function overview(a:Authority,c:AuthorityCoverage,delayed:boolean){
  const root=$("authority-summary");
  const opened=new Set(Array.from(root.querySelectorAll("details[open]"),e=>e.querySelector("summary")?.textContent));
  root.replaceChildren();
  const full=c.seeded && !c.partial && !delayed;
  const modules=c.modules.map(m=>({auth:"keys",authz:"authorizations",feegrant:"fees",withdraw:"rewards"} as Record<string,string>)[m]??m);
  root.append(node("span",delayed?"Delayed":full?"Seeded":"Partial",full?"tag":"caution"),
    node("p","Blocks "+c.since_height+"–"+c.height+" · "+modules.join(", "),"scope"));
  if(!full)root.append(node("p","Some permissions may be missing. Confirm on chain before relying on this view.","caution"));
  const changed=a.rotations.some(r=>r.keys[0].chain_id===c.chain_id);
  if(changed)root.append(node("p","Key changed. Existing authorizations, fee allowances and reward destinations can survive rotation. Review them separately.","caution"));
  if(a.truncated)root.append(node("p","This summary is limited. Browse the complete lists below.","caution"));
  const n=root.childElementCount;
  rows(root,a,c.chain_id);
  if(n===root.childElementCount)root.append(node("p","No records returned for these accounts in the listed modules."));
  for(const d of root.querySelectorAll("details"))if(opened.has(d.querySelector("summary")?.textContent))d.open=true;
}

function binary(value:string){
  check(/^[A-Za-z0-9+/]+={0,2}$/.test(value),"Use base64 without spaces or line breaks");
  const raw=atob(value);
  check(btoa(raw)===value,"Expected canonical base64");
  return Uint8Array.from(raw,c=>c.charCodeAt(0));
}

export function permissions(client:Client,change:(enabled:boolean)=>Promise<void>,report:(error:unknown)=>void){
  let p:Portfolio|undefined;
  let selected:AuthorityCoverage|undefined;
  let previous:AuthorityQuery|undefined;
  let verifyAttempt=new AbortController(),pageAttempt=new AbortController();
  const chain=select("access-chain"),form=$<HTMLFormElement>("adr36"),result=$("adr36-result");
  const scope=()=>p?.authority?.chains.find(c=>c.chain_id===Number(chain.value));
  function invalidate(){
    verifyAttempt.abort();verifyAttempt=new AbortController();
    result.textContent="";
    field("adr36-verify").disabled=false;
    const tx=select("adr36-position").value!=="end";
    $("adr36-index-label").hidden=!tx;
    field("adr36-index").required=field("adr36-height").required=tx;
  }
  function clearPage(){
    previous=undefined;pageAttempt.abort();pageAttempt=new AbortController();
    $("authority-page").replaceChildren();
    $("next-authority").hidden=true;
  }
  function reset(){
    form.reset();invalidate();clearPage();
    $("adr36-receipts").replaceChildren();
    field("adr36-save").checked=false;
    for(const id of ["signature-check","local-log","access-pages"])$<HTMLDetailsElement>(id).open=false;
  }
  function render(next:Portfolio){
    if(p?.profile.id!==next.profile.id){
      reset();selected=undefined;chain.replaceChildren();
      select("page-account").replaceChildren(...next.profile.keys.map((k,i)=>new Option((i+1)+" · "+hex(k).slice(0,8),String(i))));
    }
    const last=p?.authority;
    p=next;
    const enabled=p.profile.includeAuthority;
    $("access-toggle").textContent=enabled?"Disable":"Enable";
    const a=p.authority;
    $("access-status").textContent=!enabled?
      "Enable exact-key sync for permissions and key history. Switching this setting clears local receipts.":
      !a?.chains.length?"No coverage reported. These accounts may still have permissions.":
      "Showing the covered modules only. Disabling access clears local signature receipts.";
    $("access-body").hidden=!enabled || !a?.chains.length;
    if(!a?.chains.length){reset();selected=undefined;return;}
    if(last?.chains.map(c=>c.chain_id).join()!==a.chains.map(c=>c.chain_id).join() || !chain.length){
      const prior=chain.value;
      chain.replaceChildren(...a.chains.map(c=>new Option(c.network,String(c.chain_id))));
      if(a.chains.some(c=>String(c.chain_id)===prior))chain.value=prior;
    }
    const c=scope()!;
    const id=c.chain_id;
    if(selected?.chain_id!==id){
      reset();
      field("adr36-signer").value=a.keys.find(k=>k.chain_id===id)?.address??"";
    }
    selected=c;
    if(last!==a || $("authority-summary").dataset.chain!==chain.value || $("authority-summary").dataset.delayed!==String(p.degraded.includes(id))){
      overview(a,c,p.degraded.includes(id));
      $("authority-summary").dataset.chain=chain.value;
      $("authority-summary").dataset.delayed=String(p.degraded.includes(id));
    }
    $("access-pages").hidden=!a.truncated;
    const network=client.config.chains[id];
    $("adr36-example").hidden=!(p.profile.demo && c.network==="hub-demo" && id===1 &&
      client.config.api==="http://127.0.0.1:8080");
    $("signature-check").hidden=!c.seeded || c.partial || !c.modules.includes("auth") ||
      p.degraded.includes(id) || network?.network!==c.network || network.hrp!==c.hrp || network.coin!==c.coin_type;
    if($("signature-check").hidden)invalidate();
  }
  async function receipts(clear=false){
    if(!p || !client.cache.receipts)return;
    const id=p.profile.id;
    const log=await client.cache.receipts(id,clear?null:undefined);
    if(p?.profile.id!==id)return;
    const list=$("adr36-receipts");
    list.replaceChildren();
    $("adr36-clear").hidden=!log.length;
    if(!log.length)list.append(node("p","No local receipts. The chain cannot report off-chain signatures."));
    for(const r of log)entry(list,r.network+" · "+date(BigInt(r.observedAt)),[
      "Locally "+r.action+" for "+r.signer,"Block "+r.height+" · "+r.position+
        (r.txIndex===undefined?"":" transaction "+r.txIndex),"Sign-bytes SHA-256 "+r.signBytesSha256]);
  }
  async function verify(signal:AbortSignal){
    const wallet=p,c=selected;
    check(c && wallet && !$("signature-check").hidden,"Choose a network with complete key coverage");
    const signer=field("adr36-signer").value.trim();
    const data=field("adr36-message").value;
    const input=field("adr36-binary").checked?binary(data):data;
    const sig=JSON.parse(field("adr36-signature").value);
    const position=select("adr36-position").value as KeyPosition["position"];
    const height=field("adr36-height").value.trim(),index=field("adr36-index").value.trim();
    check(!height || /^[1-9]\d{0,19}$/.test(height),"Use a positive block height");
    check(position==="end" || (height && /^\d{1,10}$/.test(index)),"Supply a height and transaction index");
    const save=field("adr36-save").checked;
    field("adr36-save").checked=false;
    const derive=await hasher();
    const binding=await client.signingKey(wallet,{owner:derive(c.coin_type,rawAddress(signer)),chainId:c.chain_id,
      network:c.network,signer,height:height?BigInt(height):0n,position,
      txIndex:position==="end"?undefined:Number(index)},signal);
    const ok=await verifyAdr36(binding,input,sig);
    signal.throwIfAborted();
    if(ok && save && client.cache.receipts){
      const row=await receipt(binding,input,"verified");
      signal.throwIfAborted();
      await client.cache.receipts(wallet.profile.id,row);
      await receipts();
    }
    signal.throwIfAborted();
    result.dataset.ok=ok?"yes":"no";
    const point=binding.position==="end"?"at the end of block "+binding.height:
      binding.position+" transaction "+binding.txIndex+" in block "+binding.height;
    result.textContent=(ok?"Signature matches":"No match for")+" the indexed key "+point+".";
  }
  async function page(more:boolean){
    check(p && selected,"Select a network");
    const q=more?previous:{chainId:selected.chain_id,owner:p.profile.keys[Number(select("page-account").value)],
      view:select("page-view").value as AuthorityView};
    check(q,"Read the first page again");
    clearPage();
    const {signal}=pageAttempt;
    const result=await client.authority(p,q,signal);
    signal.throwIfAborted();
    const dest=$("authority-page");
    rows(dest,result,q.chainId);
    if(!dest.childElementCount)dest.append(node("p","No rows returned."));
    if(result.truncated){
      previous={...q,revision:result.revision,cursor:result.next_cursor};
      $("next-authority").hidden=false;
    }
  }
  $("access-toggle").onclick=()=>void change(!p?.profile.includeAuthority).catch(report);
  $("adr36-example").onclick=()=>{
    if($("adr36-example").hidden)return;
    field("adr36-signer").value="cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0";
    field("adr36-message").value="Cosmos Indexer demo only · block 100";
    field("adr36-binary").checked=false;
    field("adr36-signature").value=JSON.stringify({
      pub_key:{type:"tendermint/PubKeySecp256k1",value:"Ak1LbNE2EDLKm9KuudkAqk1F2erYCslCM3TEUaclTQdm"},
      signature:"4zXHQc8ETae+dBhDfRZ26akNeQlmPluYYXfDpzKwVfoQxobddS2EDHklSAYm21/yaIB124yzsO3sMaE+s6iy6g=="
    });
    field("adr36-save").checked=false;
    field("adr36-height").value="100";
    select("adr36-position").value="before";
    field("adr36-index").value="2";
    invalidate();
  };
  chain.onchange=()=>{if(p)render(p);};
  $("authority-pages").onchange=clearPage;
  $("authority-pages").onsubmit=e=>{e.preventDefault();void page(false).catch(report);};
  $("next-authority").onclick=()=>void page(true).catch(report);
  $("adr36-clear").onclick=()=>void receipts(true).catch(report);
  $("local-log").ontoggle=()=>{if($<HTMLDetailsElement>("local-log").open)void receipts().catch(report);};
  form.oninput=invalidate;
  form.onsubmit=e=>{
    e.preventDefault();invalidate();
    const {signal}=verifyAttempt;
    field("adr36-verify").disabled=true;
    result.textContent="Checking the indexed key…";
    delete result.dataset.ok;
    void verify(signal).catch(error=>{
      if(!signal.aborted)result.textContent=error instanceof SyntaxError?"Invalid signature JSON":
        error instanceof Error?error.message:"Unable to check signature";
    }).finally(()=>{if(!signal.aborted)field("adr36-verify").disabled=false;});
  };
  return {render,clear(){reset();p=undefined;selected=undefined;
    $("authority-summary").replaceChildren();chain.replaceChildren();select("page-account").replaceChildren();}};
}
