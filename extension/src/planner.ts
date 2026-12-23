// This module is loaded only on a user action in a build with a local helper.
// Chrome identifies the caller. No URL, key, file path or transaction signature
// is accepted by the one-shot host.
import type {Config} from "./client.ts";
import {rawAddress} from "./key.ts";
import {ibcBody,packetReference,fromBase64,type RelayPlan} from "./relay.ts";
import {check} from "./wire.ts";

export type Reference=NonNullable<ReturnType<typeof packetReference>>;
export type Action="recv"|"ack"|"timeout";
export type Request={action:Action;record:Reference;signer:string;fee:string;gas:string};
const possibilities={
  awaiting_delivery:"recv",timeout_reached:"timeout",ack_available:"ack",
  no_commitment:null,waiting_for_ack:null,send_unconfirmed:null
} as const;
type Status={state:keyof typeof possibilities;action:Action|null;signing_network:string|null;
  source:string;destination:string;source_height:string;destination_height:string;proof_verified:false};
type Reply={error?:string;plan?:RelayPlan;status?:Status};
type Host=(name:string,request:Request|{action:"status";record:Reference})=>Promise<Reply>;
declare const chrome:{runtime:{sendNativeMessage:Host}};

const actions={
  recv:["MsgRecvPacket","proof_commitment"],
  ack:["MsgAcknowledgement","acknowledgement","proof_acked"],
  timeout:["MsgTimeout","next_sequence_recv","proof_unreceived"],
};
const errors=new Map([
  ["node","A configured node is unavailable. Check the route and packet state."],
  ["early","The source client has not reached the timeout yet."],
  ["expired","This packet has expired. Check whether a timeout is available."],
  ["received","The destination has already received this packet."],
  ["commitment","The packet commitment is missing or has changed."],
  ["channel","This channel is missing from the local route catalog."],
  ["client","The counterparty client needs an update or recovery."],
  ["proof","The local verifier rejected the proof."],
]);

function fields(value:object,names:string[]){
  check(value && !Array.isArray(value) && Object.keys(value).sort().join("\0")===names.sort().join("\0")
        && names.every(k=>Object.hasOwn(value,k)),"Unexpected fields in local relay plan");
}

export async function inspectPacket(config:Config,record:Reference,host?:Host){
  const source=config.chains[record.source_id];
  const dest=source?.channels?.["transfer/"+record.channel];
  check(config.relayHost && dest && dest!==record.source_id && config.chains[dest],"Unconfigured relay route");
  const destination=config.chains[dest];
  const query={action:"status",record} as const;
  let reply:Reply;
  try{
    const name="org.iqlusion.cosmos_indexer_relay";
    reply=await (host?host(name,query):chrome.runtime.sendNativeMessage(name,query));
  }catch{
    throw new Error("Local helper unavailable. Check its registration for this extension.");
  }
  check(reply?.status && !reply.error,errors.get(reply?.error??"")??"Unable to check this packet with local nodes.");
  fields(reply,["status"]);
  const s=reply.status;
  fields(s,["state","action","signing_network","source","destination","source_height","destination_height","proof_verified"]);
  check(typeof s.state==="string" && Object.hasOwn(possibilities,s.state) && possibilities[s.state]===s.action &&
        s.source===source.network && s.destination===destination.network && s.proof_verified===false &&
        [s.source_height,s.destination_height].every(v=>typeof v==="string" && /^[1-9]\d{0,19}$/.test(v) && BigInt(v)<1n<<64n) &&
        s.signing_network===(s.action==="recv"?destination.network:s.action?source.network:null),
        "Inconsistent packet status");
  const messages={
    send_unconfirmed:"The source has not confirmed the send. Check again after the next block.",
    no_commitment:"No source commitment remains. Check delivery or refund in History before taking any action.",
    waiting_for_ack:"The destination received the packet. Wait for its acknowledgement.",
    ack_available:record.ack?"Choose Acknowledge on "+source.network+".":"An acknowledgement is available. Refresh Transfers to load its reference.",
    timeout_reached:"The deadline has passed. Check the timeout proof on "+source.network+".",
    awaiting_delivery:"The packet is awaiting delivery. Check the receive proof on "+destination.network+"."
  };
  const note=record.ack && (s.action==="recv" || s.action==="timeout")
    ?"The nodes disagree with the saved acknowledgement. Refresh Transfers before proceeding.":messages[s.state];
  return note+" Observed at "+source.network+" #"+s.source_height+" and "+destination.network+
    " #"+s.destination_height+".";
}
function route(config:Config,request:Request){
  const {record,action,signer,fee,gas}=request;
  check(config.relayHost && Object.hasOwn(actions,action) && (action==="ack")===!!record.ack,"Unsupported relay action");
  const dest=config.chains[record.source_id]?.channels?.["transfer/"+record.channel];
  check(dest && dest!==record.source_id && config.chains[dest],"Unconfigured relay route");
  const id=action==="recv"?dest:record.source_id;
  const target=config.chains[id];
  check(target && signer.slice(0,signer.lastIndexOf("1"))===target.hrp,"Use a public signer on "+target.network);
  rawAddress(signer);
  const quote=/^([1-9][0-9]{0,38})([a-zA-Z][a-zA-Z0-9/._:-]{2,127})$/.exec(fee);
  check(quote && /^[1-9][0-9]{0,19}$/.test(gas) && BigInt(gas)<1n<<64n,"Enter a positive fee coin and gas limit");
  return {id,dest,network:target.network,amount:quote[1],denom:quote[2]};
}

export async function prepare(config:Config,request:Request,host?:Host){
  const expected=route(config,request);
  const {record,action,gas,signer}=request;
  let reply:Reply;
  try{
    const name="org.iqlusion.cosmos_indexer_relay";
    reply=await (host?host(name,request):chrome.runtime.sendNativeMessage(name,request));
  }catch{
    throw new Error("Local helper unavailable. Check its registration for this extension or use files.");
  }
  check(reply?.plan && !reply.error,errors.get(reply?.error??"")??"Could not verify this packet with the local nodes.");
  const plan=reply.plan;
  fields(plan,["chain_id","network","message","fee"]);
  const {message:m,fee}=plan;
  const [type,...proof]=actions[action];
  check(m && fee && m["@type"]==="/ibc.core.channel.v1."+type && plan.network===expected.network &&
        plan.chain_id===expected.id && m.signer===signer,"Local reply changed the action, chain or signer");
  fields(m,["@type","signer","packet","proof_height",...proof]);
  fields(fee,["amount","denom","gas_limit"]);
  check(fee.amount===expected.amount && fee.denom===expected.denom && fee.gas_limit===gas,
        "Local reply changed the fee or gas limit");
  const p=m.packet;
  fields(p,["source_port","source_channel","destination_port","destination_channel","data",
            "sequence","timeout_height","timeout_timestamp"]);
  for(const h of [p.timeout_height,m.proof_height])fields(h,["revision_number","revision_height"]);
  check(p.source_channel===record.channel && p.sequence===record.sequence &&
        config.chains[expected.dest].channels?.["transfer/"+p.destination_channel]===record.source_id,
        "Local reply changed the packet route");
  check([p.data,m.proof_acked,m.proof_commitment,m.proof_unreceived,m.acknowledgement]
        .every(value=>value===undefined || typeof value==="string"),"Invalid proof or packet data");
  check(ibcBody(plan).length<256*1024 && JSON.stringify(plan).length<=524288,"Relay plan is too large");
  const transfer=JSON.parse(new TextDecoder("utf8",{fatal:true}).decode(fromBase64(p.data)));
  check(typeof transfer?.amount==="string" && /^[1-9]\d{0,77}$/.test(transfer.amount) &&
        [transfer.sender,transfer.receiver,transfer.denom].every(v=>typeof v==="string" && /^[!-~]{1,256}$/.test(v)) &&
        (transfer.memo===undefined || (typeof transfer.memo==="string" && /^[ -~]{0,2048}$/.test(transfer.memo))),
        "Unreadable transfer");
  const unsigned={
    body:{messages:[m],memo:"",timeout_height:"0",extension_options:[],non_critical_extension_options:[]},
    auth_info:{signer_infos:[],fee:{amount:[{amount:fee.amount,denom:fee.denom}],gas_limit:gas,payer:"",granter:""}},
    signatures:[],
  };
  return {plan,unsigned,transfer};
}

function save(file:string,value:object){
  const a=document.createElement("a");
  const url=URL.createObjectURL(new Blob([JSON.stringify(value,null,2)],{type:"application/json"}));
  a.href=url;
  a.download=file;
  a.click();
  setTimeout(()=>URL.revokeObjectURL(url),10000);
}

export function open(config:Config,record:Reference,current:()=>boolean,clear:()=>void,version:()=>number){
  const $=<T extends HTMLElement=HTMLElement>(id:string)=>document.getElementById(id) as T;
  const panel=$("local-prepare"),status=$("prepare-status"),files=$("prepared-files");
  const form=$<HTMLFormElement>("prepare"),choice=$<HTMLSelectElement>("packet-action");
  const button=$<HTMLButtonElement>("prepare-packet");
  const inspect=$<HTMLButtonElement>("inspect-packet"),observed=$("packet-state");
  const plan=$<HTMLTextAreaElement>("plan"),signed=$<HTMLTextAreaElement>("signed");
  const source=config.chains[record.source_id];
  const destination=config.chains[source.channels!["transfer/"+record.channel]];
  check(source && destination && current(),"Unknown or outdated route");
  const field=(id:string)=>$<HTMLInputElement>("relay-"+id);
  let active=true,generation=0;
  function forgetQuote(){
    generation++;
    files.hidden=true;
    $("save-plan").onclick=$("save-unsigned").onclick=null;
    button.disabled=false;
    status.textContent="";
  }
  function reset(){
    clear();
    forgetQuote();
    plan.value=signed.value="";
    const target=choice.value==="recv"?destination:source;
    $("signer-label").textContent=target.network+" public signer ("+target.hrp+"1…)";
  }
  function close(){
    if(!active)return;
    active=false;
    forgetQuote();
    panel.hidden=true;
    $("relay-guide").hidden=false;
    form.reset();
    form.onsubmit=form.oninput=null;
    inspect.onclick=null;
    observed.textContent="";
    $("cancel-prepare").onclick=null;
    $("packet-label").textContent="";
  }
  function refresh(){
    if(!active || current())return;
    forgetQuote();
    status.textContent="Packet status changed. Select the latest action in Transfers.";
    button.disabled=true;
    observed.textContent="";
    inspect.disabled=true;
  }
  form.reset();
  choice.replaceChildren();
  if(record.ack)choice.add(new Option("Acknowledge on "+source.network,"ack"));
  else{
    choice.add(new Option("Receive on "+destination.network,"recv"));
    choice.add(new Option("Timeout on "+source.network,"timeout"));
  }
  panel.hidden=false;
  $("relay-guide").hidden=true;
  $("packet-label").textContent=source.network+" · "+record.channel+" · #"+record.sequence;
  inspect.disabled=false;
  observed.textContent="";
  inspect.onclick=async()=>{
    if(!active || !current() || inspect.disabled)return;
    inspect.disabled=true;
    observed.textContent="Checking both chains…";
    try{
      const text=await inspectPacket(config,record);
      if(active && current())observed.textContent=text;
    }catch{
      if(active && current())observed.textContent="Could not check packet status. Verify your local helper and node settings.";
    }finally{
      if(active && current())inspect.disabled=false;
    }
  };
  $("cancel-prepare").onclick=()=>{reset();close();};
  form.oninput=()=>{reset();refresh();};
  reset();
  form.onsubmit=event=>{
    event.preventDefault();
    reset();
    if(!current()){refresh();return;}
    const rev=version(),attempt=generation;
    const request:Request={record,action:choice.value as Action,signer:field("signer").value.trim(),
                           fee:field("fee").value.trim(),gas:field("gas").value.trim()};
    const valid=()=>active && generation===attempt && rev===version() && current();
    status.textContent="Checking with the local helper…";
    button.disabled=true;
    void prepare(config,request).then(result=>{
      if(!valid())return;
      plan.value=JSON.stringify(result.plan);
      const {transfer}=result;
      status.textContent="Proof checked for "+result.plan.network+". Transfer of "+transfer.amount+" "+
        transfer.denom+" to "+transfer.receiver+". Fee "+request.fee+", gas limit "+request.gas+".";
      const download=(name:string,data:object)=>{
        if(active && current() && plan.value===JSON.stringify(result.plan))save(name,data);
        else refresh();
      };
      $("save-plan").onclick=()=>download("plan.json",result.plan);
      $("save-unsigned").onclick=()=>download("unsigned.json",result.unsigned);
      files.hidden=false;
    }).catch(error=>{
      if(valid())status.textContent=error instanceof Error && !(error instanceof SyntaxError) &&
        !(error instanceof TypeError)?error.message:"Unreadable reply from the local helper.";
    }).finally(()=>{
      if(active && generation===attempt && button.disabled && current()){
        button.disabled=false;
        if(rev!==version())status.textContent="Inputs changed. Check the proof again.";
      }
    });
  };
  panel.scrollIntoView({block:"start"});
  return {close,refresh};
}
