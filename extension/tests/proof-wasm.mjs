import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {pathToFileURL} from "node:url";
import {verifyProof} from "../src/proof.ts";

// This is the same wasm_exec shim and verifier used for an opt-in browser build.
// The input vectors are written by the native Go tests.
const [shim, wasm, fixtures] = process.argv.slice(2);
await import(pathToFileURL(shim));
const go = new globalThis.Go();
const {instance} = await WebAssembly.instantiate(await readFile(wasm), go.importObject);
void go.run(instance);
const verify = globalThis.verifyCosmosProof;
const {cases} = JSON.parse(await readFile(fixtures, "utf8"));
assert.equal(typeof verify, "function");

for (const [name, {request}] of Object.entries(cases)) {
  assert.equal(verify(JSON.stringify(request)), true, name);
  const changed = {...request, root:Buffer.alloc(32).toString("base64")};
  assert.equal(verify(JSON.stringify(changed)), false);
  if (request.store !== "bank") continue;
  const header = {height:"200", network:"cosmoshub-4",
    app_hash:Buffer.from(request.root, "base64").toString("hex")};
  const key = Buffer.from(request.key,"base64");
  const bundle = {value:request.value, proof:request.proof, absent:request.absent};
  assert.equal(verifyProof(verify, header, key, bundle), name === "bank" ? 42000000n : 0n);
  assert.throws(()=>verifyProof(verify, {...header, app_hash:"00".repeat(32)}, key, bundle));
}
console.log("Go WASM verified the same two-level membership and absence proofs as native Go");
