import type { Balance, Stake, Subaccount, ValRewardRate, SyncResponse, DenomMeta,
  CrossChainJourney, HistoryHead, ChainTip, Authority } from "./schema.ts";
import {checkAuthority} from "./authority.ts";
import {check,hex,unsigned} from "./wire.ts";

export interface Profile {
  id:string;
  keys:Uint8Array[];
  privateMode:boolean;
  includeAuthority?:boolean;
  network:string;
  demo?:boolean;
  epoch?:string;
}
export interface Holding<T>{owner:string; chain:number; value:T;}
export type Portfolio={
  profile:Profile; seq:bigint; dictionary:number; updated:number;
  balances:Map<string,Holding<Balance>>;
  staking:Map<string,Holding<Stake>>;
  margin:Map<string,Holding<Subaccount>>;
  rates:Map<string,ValRewardRate>;
  metadata:Map<number,DenomMeta>;
  active:CrossChainJourney[];
  recent:CrossChainJourney[];
  history:HistoryHead[];
  prefixSeq?:Map<string,bigint>;
  degraded:number[];
  tips:ChainTip[];
  authority?:Authority;
};

export function empty(profile:Profile):Portfolio{
  return {profile,seq:0n,dictionary:0,updated:0,
    balances:new Map(),staking:new Map(),margin:new Map(),rates:new Map(),metadata:new Map(),
    active:[],recent:[],history:[],degraded:[],tips:[]};
}

export function assetId(owner:string,chain:number,id:number){return [owner,chain,id].join("/");}
export function rateId(chain:number,x:Stake|ValRewardRate){return [chain,hex(x.validator),x.denom_id].join("/");}

// Every patch is built separately. A malformed record leaves the visible and
// persisted snapshots intact. UNCHANGED still advances the global cursor.
export function patch(old:Portfolio,r:SyncResponse,dictionary:Map<number,DenomMeta>,now=Date.now()):Portfolio{
  check(r.global_seq>=old.seq,"Replica behind local cache");
  check(r.denom_dict_ver>=old.dictionary,"Dictionary regressed");
  check(r.status===2 || (old.seq>0n && (r.status===0 || r.status===1)),"Invalid snapshot status");
  const permissions=r.authority??[];
  check(!r.authority_unchanged || (!permissions.length && r.status===1 && old.authority &&
    old.profile.includeAuthority && !old.profile.privateMode),"Missing cached permissions");
  check(!permissions.length || (permissions.length===1 && r.status!==0 &&
    old.profile.includeAuthority && !old.profile.privateMode && permissions[0].global_seq===r.global_seq),
    "Unexpected permissions data");
  if(permissions.length)checkAuthority(permissions[0],old.profile.keys);
  const common={seq:r.global_seq,dictionary:r.denom_dict_ver,metadata:dictionary,
    updated:now,degraded:r.degraded_chains,tips:r.tips.length?r.tips:old.tips};
  if(r.status===0){
    check(!r.chains.length && old.dictionary===r.denom_dict_ver,"Malformed unchanged response");
    return {...old,...common};
  }
  const base=r.status===2?empty(old.profile):old;
  const next={...base,...common,balances:new Map(base.balances),staking:new Map(base.staking),
    margin:new Map(base.margin),rates:new Map(base.rates),active:r.active_journeys,
    recent:r.recent_journeys,history:r.history,authority:r.authority_unchanged?old.authority:permissions[0]};
  const allowed=new Set(old.profile.keys.map(hex));
  for(const c of r.chains){
    const owner=hex(c.addr_key),chain=c.chain_id;
    check(allowed.has(owner) && chain>0 && chain<=65535,"Unexpected portfolio owner");
    for(const x of [...c.balances,...c.staking,...c.subaccounts]){
      check(x.denom_id>0 && (!next.dictionary || dictionary.get(x.denom_id)?.chain_id===chain),"Unknown asset");
    }
    for(const value of c.balances){
      const id=assetId(owner,chain,value.denom_id);
      if(unsigned(value.amount)===0n)next.balances.delete(id);
      else next.balances.set(id,{owner,chain,value});
    }
    for(const value of c.subaccounts){
      check(value.nonce.length===12 && unsigned(value.available)<=unsigned(value.total) && value.scale<=36,"Invalid subaccount");
      const id=assetId(owner,chain,value.denom_id)+"/"+hex(value.nonce);
      if(unsigned(value.total)===0n)next.margin.delete(id);
      else next.margin.set(id,{owner,chain,value});
    }
    for(const value of c.staking){
      check(value.validator.length===20,"Invalid validator");
      const id=[owner,rateId(chain,value),value.kind,hex(value.position_id)].join("/");
      if(!value.shares)next.staking.delete(id);
      else next.staking.set(id,{owner,chain,value});
    }
  }
  const wanted=new Set([...next.staking.values()].filter(x=>x.value.kind==="DELEGATION").map(x=>rateId(x.chain,x.value)));
  for(const key of next.rates.keys())if(!wanted.has(key))next.rates.delete(key);
  for(const rate of r.val_rates){
    const key=rateId(rate.chain_id,rate);
    if(rate.removed)next.rates.delete(key);
    else if(wanted.has(key))next.rates.set(key,rate);
  }
  for(const head of next.history)check(allowed.has(hex(head.addr_key)) && head.entries.length<50,"Invalid transaction head");
  for(const j of [...next.active,...next.recent])check(j.addr_keys.some(k=>allowed.has(hex(k))),"Unexpected journey");
  return next;
}

export function formatUnits(amount:bigint,scale:number):string{
  check(Number.isInteger(scale) && scale>=0 && scale<=80,"Invalid scale");
  const sign=amount<0n?"−":"";
  const value=(amount<0n?-amount:amount).toString().padStart(scale+1,"0");
  const integer=(scale?value.slice(0,-scale):value).replace(/\B(?=(\d{3})+(?!\d))/g,",");
  const fraction=scale?value.slice(-scale).replace(/0+$/,""):"";
  return sign+integer+(fraction?"."+fraction:"");
}

const UNIT=10n**18n;
function scaled(raw:string){
  check(/^\d{1,78}(?:\.\d{1,18})?$/.test(raw),"Invalid reward decimal");
  const [n,d=""]=raw.split(".");
  return BigInt(n)*UNIT+BigInt(d.padEnd(18,"0"));
}

export function bonded(stake:Stake,rate?:ValRewardRate):bigint|null{
  if(!rate?.total_shares || !rate.tokens || rate.removed || stake.kind!=="DELEGATION")return null;
  const shares=scaled(rate.total_shares);
  if(shares===0n || !/^\d{1,78}$/.test(rate.tokens))return null;
  return BigInt(rate.tokens)*scaled(stake.shares)*UNIT/shares;
}

export function reward(stake:Stake,rate?:ValRewardRate):bigint|null{
  if(stake.kind!=="DELEGATION" || !rate || rate.removed || !stake.start_ratio || !stake.reward_stake)return null;
  if(stake.denom_id!==rate.denom_id || hex(stake.validator)!==hex(rate.validator))return null;
  let basis=scaled(stake.reward_stake),ratio=scaled(stake.start_ratio),period=stake.start_period??0n;
  let accrued=0n;
  for(const event of rate.slashes??[]){
    if(event.height<stake.start_height || event.period<=period)continue;
    const ending=scaled(event.reward_ratio),fraction=scaled(event.fraction);
    if(ending<ratio || fraction>UNIT || event.period>=rate.period)return null;
    // SDK truncates after each multiplication, including loss of stake.
    accrued+=basis*(ending-ratio)/UNIT;
    basis=basis*(UNIT-fraction)/UNIT;
    period=event.period;
    ratio=ending;
  }
  const current=bonded(stake,rate);
  if(current!==null && basis>current){
    if(basis-current>3n)return null;
    basis=current;
  }
  const diff=scaled(new TextDecoder().decode(rate.reward_ratio))-ratio;
  if(diff<0n)return null;
  // Distribution ratios are already net of commission.
  return (accrued+basis*diff/UNIT)/UNIT;
}
export function lifecycle(meta:DenomMeta,now=Date.now()){
  if(meta.lifecycle!=="DEPRECATED_MIGRATE" || !meta.pause_at_ms || BigInt(now)<meta.pause_at_ms)
    return meta.lifecycle;
  return meta.manual_redeem_at_ms && BigInt(now)<meta.manual_redeem_at_ms?"PAUSED":"PAUSED_MANUAL_REDEEM";
}
