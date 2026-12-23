/** Opt-in, per-account authority reads. Never use prefix buckets for these. */
import {check,hex} from "./wire.ts";
import type {Portfolio} from "./portfolio.ts";
import type {Authority,AuthorityRequest,AuthorityCoverage,AccountKey} from "./schema.ts";

export type AuthorityView="key"|"controlled"|"granted"|"received"|"withdrawals"|"rotations"|"actions";
export type KeyPosition={height?:bigint;position?:"end"|"before"|"after";txIndex?:number};
export type AuthorityQuery={owner:Uint8Array;chainId:number;view:AuthorityView;
  cursor?:Uint8Array;revision?:bigint} & KeyPosition;
export type KeyQuery={owner:Uint8Array;chainId:number;network:string;signer:string} & KeyPosition;
export type SigningKey={scope:AuthorityCoverage;key:AccountKey;height:bigint;
  position:"end"|"before"|"after";txIndex?:number;globalSeq:bigint};

const sizes:Record<AuthorityView,number>={key:0,controlled:16,granted:48,received:48,
  withdrawals:0,rotations:16,actions:24};

export function authorityRequest(p:Portfolio,q:AuthorityQuery):AuthorityRequest{
  check(p.profile.includeAuthority && !p.profile.privateMode,"Enable permissions in exact-key mode");
  check(q.owner instanceof Uint8Array && p.profile.keys.some(k=>hex(k)===hex(q.owner)),"Unwatched account");
  check(Number.isInteger(q.chainId) && q.chainId>=1 && q.chainId<=65535 &&
    Object.hasOwn(sizes,q.view),"Choose a chain and permissions view");
  const {cursor=new Uint8Array(),revision=0n,height=0n,position="",txIndex=0}=q;
  check(typeof revision==="bigint" && revision>=0n && revision<1n<<64n && cursor instanceof Uint8Array &&
    (revision===0n?cursor.length===0:sizes[q.view]>0 && cursor.length===sizes[q.view]),"Invalid permission cursor");
  check(typeof height==="bigint" && height>=0n && height<1n<<64n &&
    (q.view==="key" || (height===0n && !position)) &&
    (position==="before" || position==="after"?height>0n && q.txIndex!==undefined &&
      Number.isInteger(txIndex) && txIndex>=0 && txIndex<=0xffffffff:
      (position==="" || position==="end") && !txIndex),"Invalid historical key position");
  return {addr_key:q.owner.slice(),chain_id:q.chainId,view:q.view,height,position,tx_index:txIndex,
    cursor:cursor.slice(),revision,minimum_seq:p.seq};
}

export function checkAuthority(a:Authority,owners:readonly Uint8Array[],q?:AuthorityRequest){
  const scopes=new Map(a.chains.map(c=>[c.chain_id,c]));
  check(scopes.size===a.chains.length && a.chains.every(c=>c.chain_id>0 && c.chain_id<=65535 &&
    c.network && c.hrp && c.coin_type>0 && c.since_height>0n && c.height>=c.since_height &&
    c.time_ms>0n && c.modules.length && new Set(c.modules).size===c.modules.length),"Invalid permissions coverage");
  const watched=new Set(owners.map(hex));
  const covered=(id:number,mod:string,h:bigint)=>{
    const c=scopes.get(id);
    check(c && c.modules.includes(mod) && h>=c.since_height && h<=c.height,"Uncovered permissions row");
    return c;
  };
  const key=(k:AccountKey,reverse=false)=>{
    const c=covered(k.chain_id,"auth",k.height);
    check(!k.removed && k.addr_key.length===16 && (reverse || watched.has(hex(k.addr_key))) &&
      (!k.witnessed_before || (q?.view==="key" && q.position==="before" &&
        k.height===q.height && k.ordered && k.tx_index===q.tx_index)) &&
      k.address.startsWith(c.hrp+"1") && !!k.key_type===!!k.key_bytes.length,"Invalid account key");
  };
  for(const k of a.keys)key(k);
  for(const k of a.controlled)key(k,true);
  for(const r of a.rotations){
    check(r.keys.length===2 && r.tx_hash.length===32 && r.keys.every(k=>k.ordered && k.key_type) &&
      r.keys[0].address===r.keys[1].address && r.keys[0].chain_id===r.keys[1].chain_id &&
      r.keys[0].height===r.keys[1].height && r.keys[0].tx_index===r.keys[1].tx_index,"Invalid rotation");
    for(const k of r.keys)key(k);
  }
  for(const g of [...a.granted,...a.received]){
    const c=covered(g.chain_id,g.kind,g.height);
    check(["authz","feegrant"].includes(g.kind) && !g.removed && g.authorization_type &&
      g.granter.startsWith(c.hrp+"1") && g.grantee.startsWith(c.hrp+"1") &&
      (!g.expires_ms || g.expires_ms>c.time_ms),"Invalid active permission");
  }
  for(const w of a.withdrawals)covered(w.chain_id,"withdraw",w.height);
  for(const m of a.actions)check(scopes.has(m.chain_id) && m.tx_hash.length===32,"Invalid permission activity");
  if(q){
    const c=scopes.get(q.chain_id);
    const view=q.view as AuthorityView;
    check(c && scopes.size===1 && a.global_seq>=q.minimum_seq &&
      (!q.revision || q.revision===a.revision) && (a.truncated?
        sizes[view]>0 && a.next_cursor.length===sizes[view] && hex(a.next_cursor)!==hex(q.cursor) && a.revision>0n:
        !a.next_cursor.length),"Invalid permissions page");
    const sections={key:a.keys,controlled:a.controlled,granted:a.granted,received:a.received,
      rotations:a.rotations,withdrawals:a.withdrawals,actions:a.actions};
    for(const [kind,items] of Object.entries(sections))check(kind===view || !items.length,"Mixed permissions views");
    if(view==="key"){
      check(!q.height || (c.since_height<=q.height && q.height<=c.height),"Key height outside coverage");
      check(a.keys.length<=1 && (!a.keys.length || !q.height || a.keys[0].height<=q.height),"Invalid signing key");
      const k=a.keys[0];
      if(k && !k.witnessed_before && k.height===q.height && (q.position==="before" || q.position==="after"))
        check(k.ordered && (q.position==="before"?k.tx_index<q.tx_index:k.tx_index<=q.tx_index),"Ambiguous signing key");
    }
  }
}

// A lookup authenticates a key at a chain position. ADR-036 itself signs
// neither the chain nor the height, and cannot establish when a user signed.
export function signingKey(q:KeyQuery,a:Authority):SigningKey{
  const scope=a.chains[0],key=a.keys[0];
  check(scope?.seeded && !scope.partial && scope.chain_id===q.chainId && scope.network===q.network &&
    scope.modules.includes("auth"),"A complete account-key index is required");
  check(key?.key_type && key.address===q.signer && key.chain_id===q.chainId &&
    hex(key.addr_key)===hex(q.owner),"No indexed signing key for this account at that position");
  return {scope,key,globalSeq:a.global_seq,height:q.height || scope.height,
    position:q.position??"end",txIndex:q.txIndex};
}
