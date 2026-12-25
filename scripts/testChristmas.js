const assert = require('node:assert/strict');
const gifts = require('../modules/christmas');
async function test() {
  let records = [], calls = 0, amount = 25, reject = false;
  const pool = { async query(sql, [collector, discord, recipient, balance_before, realm, currency]) {
    const rows = records.filter(x => x.collector === collector || x.discord === discord || x.recipient === recipient);
    if (sql.startsWith('SELECT')) return { rows };
    if (sql.startsWith('INSERT')) {
      if (rows.length) return {rows: []};
      const row = {collector,discord,recipient,balance_before,realm,currency};
      records.push(row);
      return {rows:[row]};
    }
    if (sql.startsWith('DELETE')) records = records.filter(x=>x.collector !== collector);
    else if (sql.includes('SET attempted')) rows[0].attempted = true;
    else rows[0].paid_at = true;
  }};
  let target = 'member';
  const {miracle, miracleStatus} = gifts({pool, enabled:true, sleep:async()=>{},
    inputs:async()=>({settings:{drip_realm_id:'realm', currency_id:'coin'}}),
    recipientFor:async()=>target, balance:async()=>amount,
    payout:async(id,n)=>{ calls++; assert.equal(n,5000); if(reject)return {rejected:true};
      if(calls===1){amount+=n;throw Error('receipt unavailable');} return {}; }
  });
  const claim = (requestId='A', discord='1')=>miracle('guild',discord,{requestId});
  const results = await Promise.all(Array.from({length:20},()=>claim()));
  assert.equal(calls,1);
  assert.deepEqual(results.find(x=>x.before),{before:25,after:5025});
  assert.equal(await claim('B','2'),'paid');
  target='other';
  assert.equal(await claim('A','2'),'paid');
  assert.equal(await claim('B','1'),'paid');
  assert.equal(calls,1);
  amount=null;
  assert.equal(await claim('B','2'),'retry');
  assert.equal(calls,1);
  amount=0; reject=true;
  assert.equal(await claim('B','2'),'retry');
  reject=false;
  assert.equal(await claim('B','2'),'pending');
  amount=4999;
  assert.equal(await claim('B','2'),'pending');
  amount=5000;
  assert.equal(await miracleStatus('guild','2',{requestId:'B'}),'paid');
  assert.equal(await claim('B','2'),'paid');
  assert.equal(calls,3);
  console.log('Christmas claim checks passed');
}
test().catch(err=>{console.error(err);process.exitCode=1});

async function testTransfer() {
  const settings = {currency_id:'charm',drip_realm_id:'realm'};
  let reads = 0, sends = 0;
  const adapter = require('../modules/christmas-transfer')({
    senderFor:()=> 'treasury',
    search:async (realm,type,id)=>{
      assert.equal(type,'discord');
      assert.equal(id,'user');
      reads++;
      return [{id:'member',balances:[{currencyId:'other',balance:123},
        {currencyId:'charm',balance:sends?'5000':'0'}]}];
    },
    transfer:async(url,config,body)=>{
      sends++;
      assert.equal(url,'https://api.drip.re/api/v1/realms/realm/members/treasury/transfer');
      assert.deepEqual(body,{recipientId:'member',currencyId:'charm',amount:5000});
      return {status:204};
    }
  });
  const {miracle}=gifts({...adapter,enabled:true,inputs:async()=>({settings}),
    recipientFor:async()=> 'member',
    pool:{query:async sql=>({rows:sql.startsWith('INSERT')?
      [{collector:'A',recipient:'member',discord:'user',balance_before:0}]:[]})}});
  assert.deepEqual(await miracle('guild','user',{requestId:'A'}),{before:0,after:5000});
  assert.equal(reads,2);
  assert.equal(sends,1);
  assert.equal(await adapter.balance(settings,'wrong','user'),null);
  assert.equal(await adapter.balance({...settings,currency_id:'missing'},'member','user'),null);
  console.log('Direct gift transfer checks passed');
}
testTransfer().catch(err=>{console.error(err);process.exitCode=1});
