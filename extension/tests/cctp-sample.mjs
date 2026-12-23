import {expected as e,replay} from "./sample.mjs";
import {check,hex,unsigned} from "../src/wire.ts";

const decode=bytes=>new TextDecoder().decode(bytes);
const stages=["","BURNED_ON_SOURCE","ATTESTATION_READY","COMPLETED"];
function verify(p,i){
  const before=BigInt(e.before),after=BigInt(e.after);
  const rows=[...p.balances.values()].filter(r=>r.owner===e.receiver && r.chain===4 &&
    p.metadata.get(r.value.denom_id)?.raw_denom===e.denom);
  const amount=rows.length?unsigned(rows[0].value.amount):0n;
  check(rows.length<=1 && amount===(i===3?after:before),"Wrong or duplicate MTS credit");
  const all=[...p.active,...p.recent].filter(j=>hex(j.uid)===e.uid || decode(j.cctp_id)===e.cctp_id);
  if(i===0){
    check(!all.length,"Transfer already present before burn");
    return;
  }
  check(all.length===1,"Missing or duplicate CCTP journey");
  const j=all[0],done=i===3;
  check(hex(j.uid)===e.uid && j.addr_keys.length===1 && hex(j.addr_keys[0])===e.receiver,
        "Incorrect journey identity or participant");
  check(j.stage===stages[i] && j.terminal===done && (done?p.recent:p.active).includes(j) &&
        j.ibc_id.length===0 && decode(j.cctp_id)===(i>=2?e.cctp_id:""),"Incorrect CCTP stage");
  check(j.source_tx===e.burn_tx && j.destination_tx===(done?e.mint_tx:""),"Unrelated transaction");
}
check(BigInt(e.before)+BigInt(e.amount)===BigInt(e.after) &&
      BigInt(e.amount)+BigInt(e.fee)===BigInt(e.burned),"Invalid expected net mint");
await replay("cctp",[e.receiver],[1,2,3,4],verify);
