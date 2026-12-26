// usage: node e1.mjs <slot> <seconds> <label>
// On every pgoutput COMMIT: (1) immediately read on an open READ COMMITTED connection, (2) poll pg_visible_in_snapshot, (3) read again.
import pg from 'pg'; import { LogicalReplicationService, PgoutputPlugin } from 'pg-logical-replication';
const [slot, secs, label] = process.argv.slice(2);
const cfg = { host:'127.0.0.1', user:'postgres', database:'postgres' };
const N = +(process.env.CONNS||32), conns = [];
for (let i=0;i<N;i++){ const c=new pg.Client(cfg); await c.connect(); await c.query('select 1'); conns.push(c); }
const free=[...conns], q=[];
const s={label, commits:0, upd:0, del:0, staleUpd:0, staleDel:0, notVisibleAtFirstRead:0, staleButVisibleTrue:0, waited:0, polls:0, staleAfterWait:0, maxWaitMs:0, maxQueue:0, errors:0};
let done=false; const waits=[];
const stale=(ch,rows)=> ch.del ? rows.length>0 : (rows.length===0 || BigInt(rows[0].v) < ch.v);
const sql=ch=> ch.del ? {name:'d',text:'SELECT id, pg_visible_in_snapshot($2::text::xid8, pg_current_snapshot()) vis FROM d WHERE id=$1'}
                      : {name:'t',text:'SELECT v, pg_visible_in_snapshot($2::text::xid8, pg_current_snapshot()) vis FROM t WHERE id=$1'};
async function handle(c, tx){
  const ch=tx.ch, t0=performance.now();
  let r=await c.query({...sql(ch), values:[ch.id, tx.xid]});
  s.commits++; ch.del?s.del++:s.upd++;
  const st=stale(ch,r.rows);
  if(st){ ch.del?s.staleDel++:s.staleUpd++; if(r.rows[0]?.vis) s.staleButVisibleTrue++; }
  if(r.rows[0] && !r.rows[0].vis) s.notVisibleAtFirstRead++;
  let n=0;
  for(;;){ n++; const v=await c.query({name:'vis',text:'SELECT pg_visible_in_snapshot($1::text::xid8, pg_current_snapshot()) v',values:[tx.xid]}); if(v.rows[0].v)break; await new Promise(r=>setTimeout(r,1)); }
  if(n>1){ s.waited++; const w=performance.now()-t0; waits.push(w); }
  s.polls+=n;
  r=await c.query({...sql(ch), values:[ch.id, tx.xid]});
  if(stale(ch,r.rows)) s.staleAfterWait++;
}
function pump(){ while(free.length&&q.length){ const c=free.pop(), tx=q.shift(); handle(c,tx).catch(e=>{s.errors++;s.lastErr=e.message}).finally(()=>{free.push(c);pump();}); } }
let cur;
const svc=new LogicalReplicationService(cfg,{acknowledge:{auto:true,timeoutSeconds:2}});
svc.on('data',(lsn,m)=>{
  if(m.tag==='begin') cur={xid:String(m.xid)};
  else if(m.tag==='update') cur.ch={id:m.new.id,v:BigInt(m.new.v)};
  else if(m.tag==='delete') cur.ch={del:true,id:m.key.id};
  else if(m.tag==='commit'&&!done&&cur.ch){ if(process.env.SAMPLE&&!free.length){ s.skipped=(s.skipped||0)+1; return; } q.push(cur); if(q.length>s.maxQueue)s.maxQueue=q.length; pump(); }
});
svc.on('error',e=>{ if(!done) console.error('svc',e.message)});
svc.subscribe(new PgoutputPlugin({protoVersion:1,publicationNames:['p']}),slot).catch(e=>{if(!done)console.error(e.message)});
setTimeout(async()=>{ done=true; while(q.length||free.length<N) await new Promise(r=>setTimeout(r,50));
  waits.sort((a,b)=>a-b); s.waitP50=waits[waits.length>>1]?.toFixed(1); s.maxWaitMs=waits.at(-1)?.toFixed(1);
  console.log(JSON.stringify(s)); process.exit(0); }, secs*1000);
