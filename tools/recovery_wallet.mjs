import {readFileSync} from "node:fs";
import assert from "node:assert/strict";
import {decode,unsigned} from "../extension/src/wire.ts";

const {key,snapshot_seq,frames,amounts}=JSON.parse(process.argv[2]);
const wallet=decode("SyncResponse",readFileSync(0));
assert.equal(wallet.global_seq,BigInt(snapshot_seq+frames));
assert.equal(wallet.status,2);
assert.equal(wallet.chains.length,25);
assert.equal(new Set(wallet.chains.map(c=>c.chain_id)).size,25);
for(const item of wallet.chains){
  assert.deepEqual([...item.addr_key],key);
  assert.equal(item.balances.length,1);
  assert.equal(item.balances[0].denom_id,item.chain_id);
  assert.equal(unsigned(item.balances[0].amount),BigInt(amounts[item.chain_id-1]));
}
