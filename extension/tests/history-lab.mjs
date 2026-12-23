// Fetch the unsealed head and every older page through the public SDK after
// checkpoint replay. The sender submitted a known sequence of local payments.
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {Client} from "../src/client.ts";
import {empty} from "../src/portfolio.ts";
import {hex,unhex} from "../src/wire.ts";

const [port,owner]=process.argv.slice(2);
assert.ok(["8080","18080"].includes(port));
const api="http://127.0.0.1:"+port;
const expected=JSON.parse(readFileSync(0));
const client=new Client({api,cdn:api},{dictionary:async()=>null,commit:async()=>true});
const signal=AbortSignal.timeout(20000);
const profile={id:"sender",network:api,keys:[unhex(owner)],privateMode:false};
const {history:[head]}=await client.sync(empty(profile),signal);
assert.equal(head.sealed,BigInt(Math.floor(expected.length/50)));
const txs=[...head.entries];
let cursor=head.latest_bucket;
for(let page=head.sealed;page>0n;page--){
  const bucket=await client.history(cursor,page-1n,signal);
  txs.unshift(...bucket.entries);
  cursor=bucket.previous_bucket;
}
assert.equal(cursor.length,0);
assert.ok(txs.every(tx=>tx.code===0));
assert.deepEqual(txs.map(tx=>hex(tx.tx_hash)),expected);
console.log("Verified",txs.length,"actual transaction hashes across",String(head.sealed),"sealed pages and head");
