import {check} from "./wire.ts";
import type {Config,Authorize} from "./client.ts";

type Session={token:string;expires:number};
declare const chrome:{
  storage:{session:{get:(key:string)=>Promise<{access?:Session}>;set:(data:{access:Session})=>Promise<void>;clear:()=>Promise<void>}};
  identity:{getRedirectURL:(path:string)=>string;launchWebAuthFlow:(params:{url:string;interactive:boolean})=>Promise<string|undefined>};
  runtime:{sendMessage:(msg:{action:string;scope:string})=>Promise<{ok:boolean}>};
};

export function authorize(config:Config):Authorize{
  return async scope=>{
    const headers:Record<string,string>={};
    if(!config.auth)return headers;
    const {access}=await chrome.storage.session.get("access");
    check(access && access.expires>Date.now()+5000,"Session expired. Connect to refresh.");
    check(scope==="read" || access.token.startsWith("v1.relay."),"Connect with relay access.");
    headers.Authorization="Bearer "+access.token;
    return headers;
  };
}
export async function connect(relay:boolean){
  const result=await chrome.runtime.sendMessage({action:"connect",scope:relay?"relay":"read"});
  check(result?.ok,"Connection cancelled");
}
export async function forget(config:Config){
  if(config.auth)await chrome.storage.session.clear();
}

// Runs only in the MV3 service worker and only following a user gesture.
export async function login(scope:string){
  check(scope==="read" || scope==="relay","Unknown permission");
  const config:Config=await (await fetch("config.json")).json();
  check(config.auth,"Missing auth issuer");
  const nonce=crypto.randomUUID();
  const url=new URL("/challenge",config.auth);
  url.searchParams.set("state",nonce);
  url.searchParams.set("scope",scope);
  const callback=await chrome.identity.launchWebAuthFlow({url:url.toString(),interactive:true});
  const redirect=chrome.identity.getRedirectURL("edge");
  check(callback?.startsWith(redirect+"#"),"Untrusted callback");
  const params=new URLSearchParams(new URL(callback!).hash.slice(1));
  const token=params.get("token");
  check(params.get("state")===nonce && token && token.startsWith("v1."+scope+"."),"Invalid session");
  const expires=Number(token.split(".")[2])*1000;
  check(expires>Date.now() && expires<=Date.now()+600000,"Invalid expiry");
  await chrome.storage.session.set({access:{token,expires}});
}
