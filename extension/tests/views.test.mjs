import test from "node:test";
import assert from "node:assert/strict";
import {setTimeout as wait} from "node:timers/promises";
import {watchVisible} from "../dist/views.js";

async function until(check){
  for(let i=0;i<400;i++){
    if(await check())return;
    await wait(5);
  }
  assert.fail("visible document did not observe an expected update");
}

function views(t){
  const id=crypto.randomUUID(),profile={id,network:"demo"};
  let cached={profile,seq:1n};
  const all=[],watches=[];
  t.after(async()=>{
    for(const view of all)view.controller.abort();
    await Promise.all(all.map(v=>v.done));
  });
  function add(initial=cached,load=async()=>cached){
    const controller=new AbortController(),painted=[],errors=[];
    const client={cache:{load},async watch(start,signal,paint,offline){
      const done=Promise.withResolvers();
      const w={start,offline,active:true,commit(seq){
        cached={profile,seq};
        paint(cached);
      }};
      watches.push(w);
      signal.addEventListener("abort",()=>{w.active=false;done.resolve();},{once:true});
      await done.promise;
    }};
    const done=watchVisible(client,initial,controller.signal,p=>painted.push(p.seq),m=>errors.push(m));
    const view={controller,done,painted,errors,async stop(){controller.abort();await done;}};
    all.push(view);
    return view;
  }
  return {add,watches,profile};
}

test("popup and panel share committed updates and hand off the stream on close",async t=>{
  const {add,watches}=views(t);
  const popup=add();
  await until(()=>watches.length===1);
  watches[0].commit(2n);
  const panel=add();
  await until(()=>panel.painted.includes(2n));
  watches[0].commit(3n);
  await until(()=>panel.painted.includes(3n));
  assert.equal(watches.length,1);
  assert.deepEqual(popup.painted,[2n,3n]);
  const transient=add();
  await until(()=>transient.painted.includes(3n));
  await transient.stop();
  await popup.stop();
  await until(()=>watches.length===2);
  assert.equal(watches[1].start.seq,3n);
  assert.equal(watches.filter(w=>w.active).length,1);
  watches[1].commit(4n);
  assert.equal(panel.painted.at(-1),4n);
  assert.equal(transient.painted.at(-1),3n);
  assert.equal(popup.painted.at(-1),3n);
  await panel.stop();
  assert.ok(watches.every(w=>!w.active));
});

test("offline state reaches new followers and an old cache read cannot paint over a newer view",async t=>{
  const {add,watches,profile}=views(t);
  const popup=add();
  await until(()=>watches.length===1);
  watches[0].offline("no connection");
  const reads=[];
  const panel=add(undefined,()=>{
    const read=Promise.withResolvers();
    reads.push(read);
    return read.promise;
  });
  await until(()=>panel.errors.length===1);
  watches[0].commit(2n);
  await until(()=>reads.length===1);
  watches[0].commit(3n);
  await until(()=>reads.length===2);
  reads[1].resolve({profile,seq:3n});
  await until(()=>panel.painted.length===1);
  reads[0].resolve({profile,seq:2n});
  watches[0].commit(4n);
  await until(()=>reads.length===3);
  reads[2].resolve({profile:{...profile,id:"replacement"},seq:5n});
  watches[0].commit(5n);
  await until(()=>reads.length===4);
  await panel.stop();
  reads[3].resolve({profile,seq:5n});
  await popup.stop();
  assert.deepEqual(panel.painted,[3n]);
  assert.equal(watches.length,1);
});

test("a different profile does not wait for the previous wallet's stream",async t=>{
  const {add,watches}=views(t);
  add();
  add({profile:{id:crypto.randomUUID(),network:"demo"},seq:0n});
  await until(()=>watches.length===2);
  assert.equal(new Set(watches.map(w=>w.start.profile.id)).size,2);
});
