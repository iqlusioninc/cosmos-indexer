// An isolated Injective VM fixture. Only a public address and one creation
// transaction leave this process. This file is never part of the extension.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";

const [library, holder] = process.argv.slice(2);
assert.match(holder, /^0x[0-9a-f]{40}$/);
const source = readFileSync(library);
assert.equal(createHash("sha256").update(source).digest("hex"),
  "2cf48c79d5f9136499527d43e5dc662071d41a000fd822de105533ab7502e950",
  "expected the ethers v6.16.0 browser ESM build");
const { Wallet, id, getCreateAddress, Transaction, keccak256 } =
  await import("data:text/javascript;base64,"+source.toString("base64"));
const signer = Wallet.createRandom();
const contract = getCreateAddress({from:signer.address,nonce:0}).toLowerCase();
const topic = id("Transfer(address,address,uint256)").slice(2);
const address = holder.slice(2);
const byte = value => {
  assert.ok(Number.isSafeInteger(value) && value >= 0 && value < 256);
  return value.toString(16).padStart(2,"0");
};
// Create two mint logs for one holder in the same SDK transaction. Store
// each uint256 amount at memory offset 0, then LOG3(topic, zero, holder).
const mint = value => "61"+value.toString(16).padStart(4,"0")+"600052"+
  "73"+address+"60007f"+topic+"60206000a3";
const logs = mint(400)+mint(17);
// Minimal balanceOf test double. Return 417 only for the holder encoded in
// calldata after the 4-byte selector, otherwise return 0. No mutable state.
const runtime = "60043573"+address+"146101a10260005260206000f3";
const size = byte(runtime.length/2);
// Copy the runtime after a 12-byte codecopy/return suffix.
const data = "0x"+logs+"60"+size+"60"+byte(logs.length/2+12)+"60003960"+size+"6000f3"+runtime;
const raw = await signer.signTransaction({type:0,chainId:31337,nonce:0,
  gasLimit:500000,gasPrice:200000000000n,value:0,data});
const tx = Transaction.from(raw);
assert.equal(tx.from, signer.address);
assert.equal(tx.chainId,31337n);
assert.equal(tx.to,null);
assert.equal(tx.data,data);
assert.equal(tx.hash,keccak256(raw));
console.log(JSON.stringify({signer:signer.address,contract,raw}));
