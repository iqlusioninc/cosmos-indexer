import type {Client} from "./client.ts";
import type {Portfolio} from "./portfolio.ts";

// Only visible extension documents participate. The lock is released by
// document teardown even if pagehide never runs. Messages carry no balances,
// account identifiers, authentication material or relay transaction bytes.
export async function watchVisible(
  client:Pick<Client,"watch"|"cache">, initial:Portfolio, signal:AbortSignal,
  paint:(state:Portfolio)=>void, offline:(reason:string)=>void
):Promise<void>{
  if(signal.aborted)return;
  if(typeof navigator==="undefined"||!navigator.locks||typeof BroadcastChannel==="undefined"){
    return client.watch(initial,signal,paint,offline);
  }
  // A profile ID is a random local generation. A replacement wallet can
  // never inherit the previous view's subscription or cache notifications.
  const group="cosmos-indexer:watch:"+initial.profile.id;
  const channel=new BroadcastChannel(group);
  let leader=false,ready:boolean|undefined,revision=0,current=initial;
  const notify=()=>channel.postMessage(ready?"committed":"offline");
  channel.onmessage=({data})=>{
    if(signal.aborted)return;
    if(leader){
      if(data==="hello" && ready!==undefined)notify();
      return;
    }
    if(data!=="committed" && data!=="offline")return;
    const request=++revision;
    if(data==="offline"){offline("Waiting for a live connection");return;}
    void client.cache.load().then(p=>{
      if(signal.aborted||leader||request!==revision||!p||p.profile.id!==initial.profile.id||
          p.profile.network!==initial.profile.network||p.seq<current.seq)return;
      current=p;
      paint(p);
    }).catch(()=>{
      if(!signal.aborted&&!leader&&request===revision)offline("Unable to read the updated portfolio");
    });
  };
  channel.postMessage("hello");
  try {
    await navigator.locks.request(group,{signal},async()=>{
      if(signal.aborted)return;
      leader=true;
      await client.watch(current,signal,p=>{
        if(signal.aborted)return;
        current=p;ready=true;
        paint(p);
        notify();
      },message=>{
        if(signal.aborted)return;
        ready=false;
        offline(message);
        notify();
      });
    });
  } catch(e) {
    if(!signal.aborted)throw e;
  } finally {
    revision++;
    channel.close();
  }
}

declare const chrome:{
  windows:{getCurrent():Promise<{id?:number}>};
  sidePanel?:{open(options:{windowId:number}):Promise<void>};
};

// Resolve the current window before a click. Chrome requires open() itself
// to run during the user gesture, including from an extension action popup.
export async function enablePanel(button:HTMLButtonElement,report:(error:unknown)=>void){
  if(location.pathname!=="/popup.html" || !chrome.sidePanel?.open)return;
  const windowId=(await chrome.windows.getCurrent()).id;
  if(windowId===undefined)return;
  button.onclick=()=>{void chrome.sidePanel!.open({windowId}).catch(report);};
  button.hidden=false;
}
