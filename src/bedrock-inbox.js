'use strict';
// Only intercept a complete game packet, after RakNet, decryption and
// decompression. Maintain original protocol order across every frame.
// Normal packets travel directly. A long burst yields between slices so
// the same process can still handle timers, commands and other clients.
const {performance}=require('node:perf_hooks');
const MAX_PACKETS=32768,MAX_BYTES=32*1024*1024;
function attach(c,current,{clock=()=>performance.now(),schedule=setImmediate,cancel=clearImmediate}={}){
 const read=c.readPacket;
 if(typeof read!=='function')return null;
 let queue=[],head=0,bytes=0,task=null,stopped=false,running=false;
 let start=0,used=0,peak=0,wait=0,received=0,drained=0,forced=0;
 const bins=new Uint32Array(4);
 let period=Math.floor(clock()/250),index=0;
 function roll(now){
  const p=Math.floor(now/250);
  if(p<=period)return;
  for(let i=0;i<Math.min(4,p-period);i++){index=(index+1)%4;bins[index]=0;}
  period=p;
 }
 function live(){return !stopped&&!c._closed&&current();}
 function clear(){
  if(task!==null)cancel(task);
  task=null;head=bytes=used=0;queue=[];
 }
 function dispose(){
  stopped=true;clear();
  c.removeListener('close',dispose);
 }
 function deliver(buf){
  drained++;used++;
  return read.call(c,buf);
 }
 function scheduleTurn(){
  if(task!==null||!live())return;
  task=schedule(()=>{
   task=null;used=0;
   if(!live()){dispose();return;}
   if(queue.length>head){
    try{drain(false);if(!queue.length)used=0;}catch(err){dispose();if(c.listenerCount('error'))c.emit('error',err);else c.close?.();}
   }
  });
 }
 function drain(all){
  if(running)return;
  running=true;
  try{
   start=clock();used=0;
   while(head<queue.length&&live()){
    const item=queue[head];queue[head++]=null;bytes-=item.buf.length;
    wait=Math.max(wait,clock()-item.at);
    deliver(item.buf);
    if(!all&&(used>=512||clock()-start>=4))break;
   }
   if(head===queue.length){queue=[];head=0;}
   else if(head>=2048&&head>=queue.length/2){queue=queue.slice(head);head=0;}
  }finally{running=false;}
  if(!live())dispose();
  else if(queue.length>head)scheduleTurn();
 }
 function receive(buf){
  if(!live())return;
  const now=clock();roll(now);bins[index]++;received++;
  if(!used)start=now;
  scheduleTurn();
  // A slow initial listener or GC pause is not a flood. Keep the first
  // few small packets synchronous (inventory failures can arrive in threes).
  if(!running&&head===queue.length&&used<512&&
     ((used<8&&buf.length<=4096)||now-start<4))return deliver(buf);
  // Never grow without bound or silently drop packets. Catch up inline
  // if pressure persists. Never reorder a kick ahead of a queued update.
  if(!running&&(queue.length-head>=MAX_PACKETS||bytes+buf.length>MAX_BYTES||
      (queue[head]&&now-queue[head].at>=150)||buf[0]===5)){
   forced++;drain(true);
   if(live())return deliver(buf);
   return;
  }
  // Packet views can retain an entire decompressed frame. Keep only the
  // queued slice and release its storage immediately when consumed.
  const copy=Buffer.from(buf);
  queue.push({buf:copy,at:now});bytes+=copy.length;
  peak=Math.max(peak,queue.length-head);
 }
 c.readPacket=receive;c.once('close',dispose);
 return {dispose,flush(){if(live())drain(true);},stats(){
  roll(clock());
  return {received,drained,pending:queue.length-head,bytes,peak,forced,
   maxWaitMs:Math.round(wait),rate:bins[0]+bins[1]+bins[2]+bins[3]};
 }};
}
module.exports={attach};
