import type {Portfolio} from "./portfolio.ts";
import type {DenomMeta} from "./schema.ts";

export interface Cache {
  load():Promise<Portfolio|undefined>;
  reset(wallet?:Portfolio):Promise<void>;
  commit(snapshot:Portfolio,full?:Map<number,DenomMeta>):Promise<boolean>;
  dictionary(network:string,version:number):Promise<Map<number,DenomMeta>|undefined>;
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

export async function openCache():Promise<Cache>{
  const db=indexedDB.open("cosmos-indexer-v2",1);
  db.onupgradeneeded=()=>{
    db.result.createObjectStore("wallet");
    db.result.createObjectStore("denoms");
  };
  const connection=await get(db);
  connection.onversionchange=()=>connection.close();
  return {
    load(){
      return get(connection.transaction("wallet").objectStore("wallet").get("current"));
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
        if(!old || old.profile.id!==snapshot.profile.id || old.seq>snapshot.seq ||
          old.dictionary>snapshot.dictionary)return;
        if(old.prefixSeq){
          for(const [key,seq] of old.prefixSeq){
            if((snapshot.prefixSeq?.get(key)??0n)<seq)return;
          }
        }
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
