import {expected,replay} from "./sample.mjs";
import {packetReference} from "../src/relay.ts";
import {check,hex,unsigned} from "../src/wire.ts";

const {report}=expected;
const keys=[...new Set([expected.sender,expected.receiver])].sort();
let identity;
function verify(p,received,acknowledged){
  const matches=[...p.active,...p.recent].filter(j=>new TextDecoder().decode(j.ibc_id)===expected.packet);
  check(matches.length===1,"Missing or duplicate transfer");
  const j=matches[0];
  identity??=hex(j.uid);
  check(hex(j.uid)===identity && j.addr_keys.map(hex).sort().join()===keys.join(),"Wallet identity changed");
  check(j.stage===(received?"COMPLETED":"IBC_IN_FLIGHT") && j.terminal===received &&
        j.ibc_acknowledged===acknowledged,"Incorrect packet stage");
  const ref=packetReference(j);
  if(acknowledged)check(!ref,"Acknowledged packet still actionable");
  else{
    check(ref?.packet.hash===expected.send_tx && ref.packet.height===String(report.send_height) &&
          ref.channel===report.channel && ref.source_id===report.source &&
          ref.sequence===expected.packet.split("/").at(-1),"Wrong send reference");
    if(received)check(ref.ack?.hash===expected.receive_tx &&
                      ref.ack.height===String(report.receive_height),"Wrong acknowledgement reference");
    else check(ref.ack===null,"Premature acknowledgement");
  }
  const rows=[...p.balances.values()].filter(r=>r.owner===expected.receiver && r.chain===report.destination &&
    p.metadata.get(r.value.denom_id)?.raw_denom===expected.denom);
  const amount=rows.length?unsigned(rows[0].value.amount):0n;
  check(rows.length<=1 && amount===BigInt(received?expected.after:expected.before),"Incorrect bank credit");
}
check(BigInt(expected.before)+BigInt(expected.amount)===BigInt(expected.after),"Invalid expected amount");
await replay("ibc",keys,[2,3,report.blocks],(p,i)=>verify(p,i>=1,i===2));
