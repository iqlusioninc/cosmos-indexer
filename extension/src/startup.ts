// This small module is loaded before the rest of the popup's dependency graph.
// Keep the wallet in a single IndexedDB transaction and out of localStorage.
import {openCache} from "./cache.ts";
import type {Config} from "./client.ts";

performance.mark("cache-open-start");
export const startup=Promise.all([
  fetch("config.json").then(r=>r.json() as Promise<Config>),
  openCache().then(async cache=>({cache,saved:await cache.load()}))
]).then(result=>{
  performance.mark("cache-loaded");
  return result;
});
// A slow module load must not cause an unhandled rejection before main() awaits us.
void startup.catch(()=>{});
