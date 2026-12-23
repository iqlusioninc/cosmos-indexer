// This module is bundled at build time and loaded only on a local ADR-036 check.
import {secp256k1} from "@noble/curves/secp256k1.js";

export function verifyCompact(signature, bytes, key) {
  return secp256k1.verify(signature,bytes,key,{prehash:true,lowS:true,format:"compact"});
}
