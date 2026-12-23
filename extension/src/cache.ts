import type {Portfolio} from "./portfolio.ts";
import type {DenomMeta} from "./schema.ts";
import type {Adr36Receipt} from "./adr36.ts";

export interface Cache {
  load():Promise<Portfolio|undefined>;
  reset(wallet?:Portfolio):Promise<void>;
  commit(snapshot:Portfolio,full?:Map<number,DenomMeta>):Promise<boolean>;
  dictionary(network:string,version:number):Promise<Map<number,DenomMeta>|undefined>;
  // Omit the second argument to read, pass null to clear. This log is
  // profile-local and never participates in portfolio sync or broadcasts.
  receipts?(id:string,change?:Adr36Receipt|null):Promise<Adr36Receipt[]>;
}

export interface WalletCache extends Cache {
  // Only initialize an empty slot. A concurrent open must see the same
  // profile ID, and opening the wrong slot must never overwrite its owner.
  claim(initial:Portfolio):Promise<Portfolio>;
  close():void;
}

function canCommit(old:Portfolio|undefined,snapshot:Portfolio){
  if(!old || old.profile.id!==snapshot.profile.id || old.seq>snapshot.seq ||
    old.dictionary>snapshot.dictionary)return false;
  if(old.prefixSeq){
    for(const [key,seq] of old.prefixSeq){
      if((snapshot.prefixSeq?.get(key)??0n)<seq)return false;
    }
  }
  return true;
}

// Default for the read-only SDK. Match IndexedDB's snapshot isolation so
// edits a UI makes to a returned object cannot affect the next delta.
export function memoryCache():WalletCache{
  let state:Portfolio|undefined,metadata:Map<number,DenomMeta>|undefined;
  let log:Adr36Receipt[]=[];
  return {
    async load(){return structuredClone(state);},
    async claim(initial){
      state??=structuredClone(initial);
      return structuredClone(state);
    },
    async reset(wallet){state=structuredClone(wallet);metadata=undefined;log=[];},
    async receipts(id,change){
      if(id!==state?.profile.id)throw new Error("Wallet changed");
      if(change===null)log=[];
      else if(change)log=[structuredClone(change),...log].slice(0,50);
      return structuredClone(log);
    },
    async commit(snapshot,full){
      if(!canCommit(state,snapshot))return false;
      if(state?.dictionary!==snapshot.dictionary)metadata=structuredClone(full);
      state=structuredClone(snapshot);
      return true;
    },
    async dictionary(network,version){
      if(state?.profile.network===network && state.dictionary===version)return structuredClone(metadata);
    },
    close(){state=undefined;metadata=undefined;log=[];}
  };
}

function get<T>(r:IDBRequest<T>):Promise<T>{
  return new Promise((resolve,reject)=>{
    r.onerror=()=>reject(r.error);
    r.onsuccess=()=>resolve(r.result);
  });
}
function done(t:IDBTransaction):Promise<void>{
  return new Promise((resolve,reject)=>{
    t.oncomplete=()=>resolve();
    t.onabort=()=>reject(t.error??new Error("Cache transaction aborted"));
  });
}

export async function openCache(slot?:string):Promise<WalletCache>{
  if(slot!==undefined && (typeof slot!=="string" || !/^[A-Za-z0-9_-]{1,64}$/.test(slot)))
    throw new Error("Use an opaque cache name of 1–64 letters, digits, underscores or dashes");
  const db=indexedDB.open(slot===undefined?"cosmos-indexer-v2":"cosmos-indexer-sdk-v1:"+slot,1);
  db.onupgradeneeded=()=>{
    db.result.createObjectStore("wallet");
    db.result.createObjectStore("denoms");
  };
  const connection=await get(db);
  connection.onversionchange=()=>connection.close();
  return {
    close(){connection.close();},
    async claim(initial){
      const t=connection.transaction(["wallet","denoms"],"readwrite");
      const wallet=t.objectStore("wallet");
      const current=wallet.get("current");
      current.onsuccess=()=>{
        if(current.result!==undefined)return;
        t.objectStore("denoms").clear();
        wallet.add(initial,"current");
      };
      await done(t);
      return current.result??initial;
    },
    load(){
      return get(connection.transaction("wallet").objectStore("wallet").get("current"));
    },
    async receipts(id,change){
      const tx=connection.transaction("wallet",change===undefined?"readonly":"readwrite");
      const store=tx.objectStore("wallet");
      const current=store.get("current"),log=store.get("adr36");
      let result:Adr36Receipt[]|undefined;
      log.onsuccess=()=>{
        if(current.result?.profile.id!==id)return;
        result=log.result??[];
        if(change===null){store.delete("adr36");result=[];}
        else if(change){result=[change,...result!].slice(0,50);store.put(result,"adr36");}
      };
      await done(tx);
      if(!result)throw new Error("Wallet changed");
      return result;
    },
    reset(wallet){
      const t=connection.transaction(["wallet","denoms"],"readwrite");
      t.objectStore("wallet").clear();
      t.objectStore("denoms").clear();
      if(wallet)t.objectStore("wallet").put(wallet,"current");
      return done(t);
    },
    async commit(snapshot,full){
      const t=connection.transaction(["wallet","denoms"],"readwrite");
      const wallet=t.objectStore("wallet");
      const denoms=t.objectStore("denoms");
      const current=wallet.get("current");
      let saved=false;
      current.onsuccess=()=>{
        const old:Portfolio|undefined=current.result;
        if(!old || !canCommit(old,snapshot))return;
        if(old.dictionary!==snapshot.dictionary){
          denoms.clear();
          if(full)denoms.put(full,[snapshot.profile.network,snapshot.dictionary]);
        }
        wallet.put(snapshot,"current");
        saved=true;
      };
      await done(t);
      return saved;
    },
    dictionary(network,version){
      return get(connection.transaction("denoms").objectStore("denoms").get([network,version]));
    }
  };
}
