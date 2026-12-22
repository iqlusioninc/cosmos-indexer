import {challenge} from "./worker.mjs";
import test from "node:test";
import assert from "node:assert/strict";
import {createHmac} from "node:crypto";
const env={HOST:"auth.test",SITE_KEY:"site_key",TOKEN_KEY:"01".repeat(32),
  TURNSTILE_SECRET:"secret",EXTENSION_ID:"a".repeat(32)};
const state=crypto.randomUUID();
const url="https://auth.test/challenge?state="+state+"&scope=";
const req=(scope="read")=>new Request(url+scope,{method:"POST",headers:{
  Origin:"https://auth.test","Content-Type":"application/x-www-form-urlencoded",
  "Content-Length":"23"
},body:"cf-turnstile-response=x"});
const verified={success:true,hostname:env.HOST,cdata:state,action:"read"};
test("only a successful one-time challenge for the requested scope and state issues a token",async()=>{
  for(const bad of [{success:false},{hostname:"malicious.test"},{action:"relay"},{cdata:"other"}]){
    const denied=await challenge(req(),env,async()=>Response.json({...verified,...bad}));
    assert.equal(denied.status,403);
  }
  const response=await challenge(req(),env,async(endpoint,init)=>{
    assert.equal(endpoint,"https://challenges.cloudflare.com/turnstile/v0/siteverify");
    assert.equal(init.body.get("response"),"x");
    return Response.json(verified);
  });
  assert.equal(response.status,303);
  const redirect=new URL(response.headers.get("location"));
  assert.equal(redirect.origin+redirect.pathname,"https://"+env.EXTENSION_ID+".chromiumapp.org/edge");
  const params=new URLSearchParams(redirect.hash.slice(1));
  assert.equal(params.get("state"),state);
  const token=params.get("token");
  const [version,scope,exp,session,sig]=token.split(".");
  assert.equal(version,"v1");
  assert.equal(scope,"read");
  assert.ok(Math.abs(Number(exp)-Date.now()/1000-300)<5);
  assert.match(session,/^[0-9a-f]{32}$/);
  assert.equal(createHmac("sha256",Buffer.from(env.TOKEN_KEY,"hex"))
    .update(token.slice(0,-65)).digest("hex"),sig);
});
test("scopes, callbacks, hosts and HTML are restricted",async()=>{
  assert.equal((await challenge(req("relay"),env)).status,400);
  assert.equal((await challenge(req("read&callback=evil"),env)).status,400);
  assert.equal((await challenge(req(),{...env,HOST:"elsewhere.test"})).status,404);
  const page=await challenge(new Request(url+"read"),env);
  assert.equal(page.status,200);
  assert.match(page.headers.get("cache-control"),/no-store/);
  assert.ok(!(await page.text()).includes(env.TOKEN_KEY));
});
