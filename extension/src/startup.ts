// A classic script at the head of the popup starts the IndexedDB read before
// any UI code is parsed. This promise lives only as long as the popup.
import {openCache, type Cache} from "./cache.ts";
import type {Portfolio} from "./portfolio.ts";

declare global {
  interface Window {
    walletStartup: Promise<{cache:Cache;saved?:Portfolio}>;
  }
}
performance.mark("cache-open-start");
window.walletStartup=openCache().then(async cache=>{
  const saved=await cache.load();
  performance.mark("cache-loaded");
  return {cache,saved};
});
// The UI reports errors once the popup script has loaded.
void window.walletStartup.catch(()=>{});
