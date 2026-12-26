import pg from 'pg';
const OS='http://ssexp-os:9200', cfg=h=>({host:h,user:'postgres',database:'postgres'});
const mk=async h=>{const c=new pg.Client(cfg(h));await c.connect();return c};
const [adm,W,A,B,S]=[await mk('127.0.0.1'),await mk('127.0.0.1'),await mk('127.0.0.1'),await mk('127.0.0.1'),await mk('ssexp-standby')];
const os=async(m,p,b)=>{const r=await fetch(OS+p,{method:m,headers:{'content-type':'application/json'},body:b&&JSON.stringify(b)});return{status:r.status,body:await r.json()}};
const log=(...a)=>console.log('  ',...a), sleep=ms=>new Promise(r=>setTimeout(r,ms));
await os('DELETE','/docs'); await os('PUT','/docs',{settings:{number_of_replicas:0}});
await adm.query(`drop table if exists prod; create table prod(id int primary key, price int, stock int); drop sequence if exists ver; create sequence ver start 10`);
const read=async c=>(await c.query('select price,stock from prod where id=1')).rows[0];
const next=async c=>(await c.query('select nextval(\'ver\')::int v')).rows[0].v;
const vis=async(c,x)=>(await c.query('select pg_visible_in_snapshot($1::text::xid8,pg_current_snapshot()) v',[x])).rows[0].v;
const put=async(who,v,d)=>{const r=await os('PUT',`/docs/_doc/1?version=${v}&version_type=external`,d);log(`${who} writes v${v} ${JSON.stringify(d)} -> HTTP ${r.status} ${r.body.error?.type??r.body.result}`)};
async function run(waitFirst){
  await W.query(`set synchronous_commit=on`); 
  await adm.query('truncate prod; alter sequence ver restart 10'); await adm.query('insert into prod values(1,100,5)'); await os('DELETE','/docs/_doc/1?version=1&version_type=external');
  await W.query('update prod set stock=6 where id=1'); log('change D (stock 5->6) committed and visible; its event goes to worker B');
  await S.query('select pg_wal_replay_pause()'); await W.query("set synchronous_commit=remote_apply");
  const slotLsn=(await adm.query('select pg_current_wal_lsn()::text l')).rows[0].l;
  await W.query('begin'); await W.query('update prod set price=200 where id=1'); const C=(await W.query('select pg_current_xact_id()::text x')).rows[0].x;
  const committed=W.query('commit').then(()=>'done');
  // wait until logical decoding has actually emitted C's COMMIT while it is still invisible
  let seen; do{ await sleep(20); seen=(await adm.query(`select data from pg_logical_slot_peek_changes('s3',null,null) where data=$1`,['COMMIT '+C])).rowCount; }while(!seen);
  log(`change C (price 100->200, xid ${C}) emitted by logical slot; visible=${await vis(adm,C)}`);
  if(!waitFirst){
    const va=await next(A); let da=await read(A); log(`A: nextval=${va}, reads ${JSON.stringify(da)}, C visible=${await vis(A,C)} -> A waits`);
    const vb=await next(B), db=await read(B); log(`B: nextval=${vb}, reads ${JSON.stringify(db)}`); await put('B',vb,db);
    await S.query('select pg_wal_replay_resume()'); while(!await vis(A,C)) await sleep(2); log('C visible now');
    da=await read(A); log(`A: re-reads ${JSON.stringify(da)}`); await put('A',va,da);
  } else {
    log(`A: C visible=${await vis(A,C)} -> A waits, no version taken yet`);
    const vb=await next(B), db=await read(B); log(`B: nextval=${vb}, reads ${JSON.stringify(db)}`); await put('B',vb,db);
    await S.query('select pg_wal_replay_resume()'); while(!await vis(A,C)) await sleep(2); log('C visible now');
    const va=await next(A), da=await read(A); log(`A: nextval=${va}, reads ${JSON.stringify(da)}`); await put('A',va,da);
  }
  await committed; const f=(await os('GET','/docs/_doc/1')).body, db=await read(adm);
  log(`FINAL store v${f._version} ${JSON.stringify(f._source)} | database ${JSON.stringify(db)} => ${JSON.stringify(f._source)===JSON.stringify(db)?'CONVERGED':'DIVERGED (lost update)'}`);
}
await adm.query("select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name='s3'"); await adm.query("select pg_create_logical_replication_slot('s3','test_decoding')");
for(let i=1;i<=3;i++){ console.log(`run ${i}: version first`); await run(false); console.log(`run ${i}: visibility wait, then nextval, then read`); await os('DELETE','/docs'); await os('PUT','/docs',{settings:{number_of_replicas:0}}); await run(true); await os('DELETE','/docs'); await os('PUT','/docs',{settings:{number_of_replicas:0}});}
await adm.query("select pg_drop_replication_slot('s3')");
// E4
console.log('E4'); await W.query('set synchronous_commit=local'); await adm.query('update prod set price=1');
const e4=async(label,f)=>{await adm.query('update prod set price=1');log(label,'price read =',await f(),'| database price =',(await read(adm)).price)};
const change=()=>W.query('update prod set price=2');
await e4('RR: BEGIN; nextval; [commit elsewhere]; read     ->',async()=>{await A.query('begin isolation level repeatable read');await next(A);await change();const r=await read(A);await A.query('commit');return r.price});
await e4('RR: BEGIN; [commit elsewhere]; nextval; read     ->',async()=>{await A.query('begin isolation level repeatable read');await change();await next(A);const r=await read(A);await A.query('commit');return r.price});
await e4('autocommit nextval; [commit]; RR txn read       ->',async()=>{await next(A);await change();await A.query('begin isolation level repeatable read');const r=await read(A);await A.query('commit');return r.price});
await e4('READ COMMITTED: BEGIN; nextval; [commit]; read   ->',async()=>{await A.query('begin');await next(A);await change();const r=await read(A);await A.query('commit');return r.price});
process.exit(0);
