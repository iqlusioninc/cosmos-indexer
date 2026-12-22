// Turnstile is an abuse control. It cannot identify a binary or prove wallet ownership.
const base = {
  "Cache-Control": "private, no-store",
  "Referrer-Policy": "no-referrer",
  "X-Content-Type-Options": "nosniff",
  "Content-Security-Policy": "default-src 'none'; script-src https://challenges.cloudflare.com; frame-src https://challenges.cloudflare.com; base-uri 'none'; frame-ancestors 'none'; form-action 'self' https://*.chromiumapp.org",
};
const reject = status => new Response(null, {status, headers: base});
const hex = array => [...array].map(v=>v.toString(16).padStart(2,"0")).join("");

export async function issue(scope, key, now = Date.now()) {
  const bytes = Uint8Array.from(key.match(/../g), part=>parseInt(part,16));
  const secret = await crypto.subtle.importKey("raw", bytes,
    {name:"HMAC", hash:"SHA-256"}, false, ["sign"]);
  const nonce = hex(crypto.getRandomValues(new Uint8Array(16)));
  const claims = ["v1",scope,Math.floor(now/1000)+300,nonce].join(".");
  const mac = await crypto.subtle.sign("HMAC", secret, new TextEncoder().encode(claims));
  return claims+"."+hex(new Uint8Array(mac));
}

export async function challenge(request, env, verify = fetch) {
  const url = new URL(request.url);
  if (url.protocol!=="https:" || url.host!==env.HOST || url.pathname!=="/challenge") return reject(404);
  if (!/^[a-p]{32}$/.test(env.EXTENSION_ID) || !/^[0-9a-f]{64}$/i.test(env.TOKEN_KEY)
      || !/^[\w-]{8,100}$/.test(env.SITE_KEY) || !env.TURNSTILE_SECRET) return reject(503);
  const scope = url.searchParams.get("scope");
  const state = url.searchParams.get("state");
  if (!["relay","read"].includes(scope) || (scope==="relay" && env.ALLOW_RELAY!=="true")
      || !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(state)
      || url.searchParams.size!==2) return reject(400);
  if (request.method==="GET") {
    const title = scope==="read" ? "Read portfolio" : "Read portfolio and submit signed transactions";
    const html = `<!doctype html><html lang="en"><meta charset="utf-8">
      <meta name="viewport" content="width=device-width,initial-scale=1"><title>Cosmos Indexer</title>
      <script src="https://challenges.cloudflare.com/turnstile/v0/api.js" async defer></script>
      <main><h1>${title}</h1><p>Grant five minutes of access to your extension. The service never needs your private keys.</p>
      <form method="post"><div class="cf-turnstile" data-sitekey="${env.SITE_KEY}"
      data-action="${scope}" data-cdata="${state}"></div><button>Continue</button></form></main></html>`;
    return new Response(html, {headers:{...base,"Content-Type":"text/html; charset=utf-8"}});
  }
  if (request.method!=="POST" || request.headers.get("Origin")!==url.origin
      || request.headers.get("Content-Type")!=="application/x-www-form-urlencoded") return reject(403);
  const length = Number(request.headers.get("Content-Length"));
  if (!(length>0 && length<=8192)) return reject(413);
  const form = new URLSearchParams(await request.text());
  const response = form.get("cf-turnstile-response");
  if (!response || response.length>2048 || form.size!==1) return reject(400);
  const body = new URLSearchParams({secret:env.TURNSTILE_SECRET,response});
  const ip = request.headers.get("CF-Connecting-IP");
  if (ip) body.set("remoteip",ip);
  const result = await verify("https://challenges.cloudflare.com/turnstile/v0/siteverify",
    {method:"POST",body,redirect:"error",signal:AbortSignal.timeout(6000)});
  if (!result.ok) return reject(502);
  const data = await result.json();
  if (data.success!==true || data.hostname!==env.HOST || data.action!==scope || data.cdata!==state)
    return reject(403);
  const fragment = new URLSearchParams({state,token:await issue(scope,env.TOKEN_KEY)});
  return new Response(null,{status:303,headers:{...base,
    Location:"https://"+env.EXTENSION_ID+".chromiumapp.org/edge#"+fragment}});
}

export default {fetch:async(request,env)=>{
  try {return await challenge(request,env)} catch {return reject(503)}
}};
