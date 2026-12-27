'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),{EventEmitter}=require('node:events');
const {attach}=require('../src/bedrock-inbox');
function packet(i,bytes=6){
 const b=Buffer.alloc(bytes);b[0]=0x12;b.writeUInt32LE(i,1);return b;
}
function fixture(){
 const c=new EventEmitter(),seen=[],tasks=new Set();
 let live=true,time=0;
 c.readPacket=buf=>seen.push(buf.readUInt32LE(1));
 const input=attach(c,()=>live,{clock:()=>time,schedule:fn=>{tasks.add(fn);return fn;},cancel:fn=>tasks.delete(fn)});
 const turn=()=>{const f=[...tasks][0];tasks.delete(f);f();};
 return {c,seen,input,tasks,turn,retire:()=>live=false,advance:n=>time+=n};
}
test('100,000 queued game packets preserve order, bound pending memory and yield for other work',()=>{
 const {c,seen,tasks,turn,input}=fixture();
 for(let i=0;i<100000;i++)c.readPacket(packet(i));
 assert.equal(tasks.size,1);assert.ok(seen.length<100000);
 const stats=input.stats();assert.equal(stats.received,100000);assert.ok(stats.peak<=32768);
 assert.ok(stats.forced>0);assert.equal(stats.bytes,stats.pending*6);
 while(tasks.size)turn();
 assert.equal(input.stats().drained,100000);assert.equal(input.stats().bytes,0);
 for(let i=0;i<100000;i++)assert.equal(seen[i],i);
});
test('slow listener yields without losing player packets and tracks delay separately from the network',()=>{
 const {c,seen,turn,advance,input}=fixture();
 for(let i=0;i<8;i++)c.readPacket(packet(1));advance(6);
 const p=packet(2);c.readPacket(p);p.fill(0);c.readPacket(packet(3));
 assert.deepEqual(seen,Array(8).fill(1));advance(16);turn();assert.deepEqual(seen.slice(8),[2,3]);
 assert.equal(input.stats().maxWaitMs,16);assert.equal(input.stats().rate,10);
 advance(1500);assert.equal(input.stats().rate,0);
});
test('flush queued data before kick and cancel all deferred callbacks on close or client replacement',()=>{
 for(const stop of ['close','retire','dispose']){
  const {c,seen,advance,input,tasks,turn,retire}=fixture();
  for(let i=0;i<8;i++)c.readPacket(packet(1));advance(5);c.readPacket(packet(2));const kick=packet(3);kick[0]=5;
  c.readPacket(kick);assert.deepEqual(seen.slice(8),[2,3]);
  for(let i=0;i<6;i++)c.readPacket(packet(3));
  advance(6);c.readPacket(packet(4));assert.equal(input.stats().pending,1);
  if(stop==='close')c.emit('close');else if(stop==='dispose')input.dispose();else retire();
  while(tasks.size)turn();
  c.readPacket(packet(5));assert.equal(seen.length,16);assert.ok(!seen.includes(4)&&!seen.includes(5));assert.equal(input.stats().bytes,0);
 }
});
test('a real second client gets a turn before an inbound burst finishes and no frame is reordered',async()=>{
 const c=new EventEmitter(),other=new EventEmitter();let n=0,second=0;
 c.readPacket=buf=>assert.equal(buf.readUInt32LE(1),n++);
 other.readPacket=()=>{second=n;};
 const a=attach(c,()=>true),b=attach(other,()=>true);
 for(let i=0;i<20000;i++)c.readPacket(packet(i));
 await new Promise(resolve=>setImmediate(()=>{other.readPacket(packet(0));resolve();}));
 assert.ok(second>0&&second<20000);
 while(a.stats().pending)await new Promise(setImmediate);
 assert.equal(n,20000);a.dispose();b.dispose();
});
