import { cpSync, mkdirSync, readdirSync, readFileSync, writeFileSync, rmSync } from "node:fs";
import { buildSync, transformSync } from "esbuild";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { resolve } from "node:path";
import { validateBackup } from "./src/readers.ts";

const args=process.argv.slice(2);
if(args.length && (args.length!==2 || args[0]!=="--out-dir" || !args[1]))
  throw new Error("Expected --out-dir followed by a new directory");
const output=args.length?resolve(args[1]):undefined;
process.chdir(fileURLToPath(new URL(".",import.meta.url)));
const { EDGE_URL = "http://127.0.0.1:8080", CDN_URL = EDGE_URL, AUTH_URL = "",
  EDGE_BACKUP_URL="", CHAIN_REGISTRY="../examples/registry.json" } = process.env;
function endpoint(url) {
  const u = new URL(url);
  if ((u.protocol !== "https:" && !(u.protocol === "http:" && u.hostname === "127.0.0.1")) ||
      u.pathname !== "/" || u.username || u.password || u.search || u.hash)
    throw new Error("Set a TLS or loopback origin without path or credentials");
  return u.origin;
}
const api = endpoint(EDGE_URL), cdn = endpoint(CDN_URL), auth = AUTH_URL && endpoint(AUTH_URL);
const backup = EDGE_BACKUP_URL && endpoint(EDGE_BACKUP_URL);
validateBackup(api,backup);
const origins = [...new Set([api,cdn,auth,backup].filter(Boolean))];
const registry = JSON.parse(readFileSync(CHAIN_REGISTRY));
const relayHost = process.env.WITH_RELAY_HOST==="1";
const chains = Object.fromEntries(registry.chains.map(c=>[c.id,{network:c.network,hrp:c.hrp,coin:c.coin_type,
  ...(relayHost?{channels:c.channels??{}}:{})}]));
const dist=output??resolve("dist");
if(!output)rmSync(dist,{recursive:true,force:true});
// A caller-supplied output must be fresh. Never clear a custom path.
mkdirSync(dist);
cpSync("static",dist,{recursive:true});
for(const name of ["LICENSE","LICENSE-APACHE","LICENSE-MIT"])cpSync("../"+name,resolve(dist,name));
cpSync(resolve(dist,"popup.html"),resolve(dist,"sidepanel.html"));
const manifest = {
  manifest_version:3, version:"0.2.0", minimum_chrome_version:"123",
  name:"Cosmos Indexer",description:"View a watch-only Cosmos portfolio and relay signed IBC transactions.",
  action:{default_popup:"popup.html",default_title:"Cosmos Indexer"},
  ...(auth?{background:{service_worker:"background.js",type:"module"}}:{}),
  side_panel:{default_path:"sidepanel.html"},
  permissions:["sidePanel",...(auth?["identity","storage"]:[]),...(relayHost?["nativeMessaging"]:[])],
  host_permissions:origins.map(origin=>new URL(origin).protocol+"//"+new URL(origin).hostname+"/*"),
  content_security_policy:{extension_pages:
    "script-src 'self' 'wasm-unsafe-eval'; object-src 'none'; connect-src 'self' "+origins.join(" ")+"; base-uri 'none'; frame-src 'none'; style-src 'self';"}
};
writeFileSync(resolve(dist,"manifest.json"),JSON.stringify(manifest,null,2));
const proofs = process.env.WITH_PROOFS==="1";
if(proofs){
  const goRoot=process.env.GOROOT;
  if(!goRoot)throw new Error("Set GOROOT to the directory returned by go env GOROOT");
  execFileSync("go",["build","-mod=readonly","-trimpath","-o",resolve(dist,"proof.wasm"),"./cmd/wasm"],
    {cwd:"../services/proofs",env:{...process.env,GOOS:"js",GOARCH:"wasm"},stdio:"inherit"});
  cpSync(resolve(goRoot,"lib/wasm/wasm_exec.js"),resolve(dist,"wasm_exec.js"));
}
const config=JSON.stringify({api,backup,cdn,auth,chains,proofs,relayHost});
writeFileSync(resolve(dist,"config.json"),config);
// Keep the SDK modules individually importable by tools and integration tests.
const notices=["curves","hashes"].map(name=>"@noble/"+name+"\n"+readFileSync("node_modules/@noble/"+name+"/LICENSE","utf8"));
buildSync({absWorkingDir:process.cwd(),entryPoints:["src/secp256k1.js"],outfile:resolve(dist,"secp256k1.js"),
  bundle:true,platform:"browser",format:"esm",target:"chrome123",minify:true,
  banner:{js:"/*!\n"+notices.join("\n")+"*/"}});
for (const file of readdirSync("src").filter(f=>f.endsWith(".ts") && !f.endsWith(".d.ts"))) {
  if(file==="popup.ts" || file==="startup.ts")continue;
  const source = transformSync(readFileSync("src/"+file,"utf8"),{loader:"ts",target:"chrome123"}).code;
  writeFileSync(resolve(dist,file.replace(/\.ts$/,".js")),source.replace(/(from "\.\/[-\w]+)\.ts"/g,'$1.js"'));
}
for (const entry of ["startup","popup"]){
  buildSync({
    absWorkingDir:process.cwd(),
    entryPoints:["src/"+entry+".ts"],outfile:resolve(dist,entry+".js"),
    bundle:true,platform:"browser",format:entry==="startup"?"iife":"esm",
    target:"chrome123",minifySyntax:true,minifyWhitespace:true,
    define:{__COSMOS_CONFIG:config},external:["./planner.js","./permissions.js","./secp256k1.js"],
  });
}
execFileSync("zig",["build-exe","key.zig","-target","wasm32-freestanding","-O","ReleaseSmall",
  "-fno-entry","-rdynamic","-femit-bin="+resolve(dist,"key.wasm"),"--global-cache-dir",resolve("../target/zig")],{stdio:"inherit"});
