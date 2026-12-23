// Only the configured read endpoints can receive a read token. The relay and
// CDN have separate call paths and never participate in regional retries.
const unavailable=new Set([502,503,504,521,522,523,524,525,526]);

export function validateBackup(api:string,backup?:string){
  if(!backup)return;
  const main=new URL(api),spare=new URL(backup);
  const local=main.hostname==="127.0.0.1" && spare.hostname===main.hostname;
  const regional=main.protocol==="https:" && main.hostname.startsWith("edge.") &&
    spare.hostname==="backup."+main.hostname.slice(5) && main.port===spare.port;
  if(api!==main.origin || backup!==spare.origin || api===backup || main.protocol!==spare.protocol ||
    !(regional || local && ["http:","https:"].includes(main.protocol))){
    throw new Error("Use distinct edge and backup origins in the same zone or two loopback ports");
  }
}

export class StaleRead extends Error{}

export class Readers {
  private primary:string;
  private backup?:string;
  private preferBackupUntil=0;
  private request:typeof fetch;

  constructor(primary:string,backup:string|undefined,request:typeof fetch){
    validateBackup(primary,backup);
    this.primary=primary;
    this.backup=backup;
    this.request=request;
  }

  async read<T>(path:string,body:Uint8Array|undefined,headers:Record<string,string>,
                signal:AbortSignal,consume:(response:Response)=>Promise<T>):Promise<T>{
    const stream=path==="/v1/stream";
    if(body?!(stream || path==="/v1/sync" || path==="/v1/authority"):!/^\/v1\/bucket\/[0-9a-f]{5}$/.test(path))
      throw new Error("Invalid read route");
    const origins=[this.primary];
    if(this.backup){
      origins.push(this.backup);
      if(this.preferBackupUntil>performance.now())origins.reverse();
    }
    for(const [index,origin] of origins.entries()){
      signal.throwIfAborted();
      const controller=new AbortController();
      const timeout=origins.length===1?8000:index===0?1800:3500;
      const timer=setTimeout(()=>controller.abort(new Error("Read timed out")),timeout);
      let accepted=false;
      try{
        const response=await this.request(origin+path,{
          method:body?"POST":"GET",body:body?Uint8Array.from(body):undefined,
          headers:body?{"Content-Type":"application/x-protobuf",...headers}:headers,
          signal:AbortSignal.any([signal,controller.signal]),
          credentials:"omit",cache:"no-store",redirect:"error",referrerPolicy:"no-referrer"
        });
        if(unavailable.has(response.status)){
          void response.body?.cancel().catch(()=>{});
          throw new Error("HTTP "+response.status);
        }
        accepted=true;
        if(!response.ok){
          void response.body?.cancel().catch(()=>{});
          if(response.status===404 && !body)throw new Error("Prefix group unavailable. Exact keys were not sent.");
          if(path==="/v1/authority" && response.status===404)throw new Error("Permissions unavailable for this chain or height");
          if(path==="/v1/authority" && response.status===409)throw new Error("Permissions changed. Restart this list.");
          throw new Error("HTTP "+response.status);
        }
        const result=await consume(response);
        signal.throwIfAborted();
        if(origin===this.primary)this.preferBackupUntil=0;
        else if(index===1)this.preferBackupUntil=performance.now()+30000;
        return result;
      }catch(error){
        signal.throwIfAborted();
        // Never turn policy errors, malformed data or throttling into a retry.
        if(index+1===origins.length || (accepted && !controller.signal.aborted &&
          !(error instanceof StaleRead)))throw error;
      }finally{clearTimeout(timer);}
    }
    throw new Error("No reader configured");
  }
}
