const assert = require('node:assert/strict');
const {webBuy,webStore} = require('../modules/marketplaceCommand');
async function test(timeout) {
  let order, charges=0;
  const messages=[];
  const pool={connect:async()=>pool,release(){},async query(sql,args){
    const rows=[];
    if(sql.includes('SELECT id FROM') && order) rows.push(order);
    if(sql.includes('SELECT id,item_name') && order) rows.push(order);
    if(sql.includes('INSERT INTO')) order={id:'1',user_id:args[1],item_key:args[2],item_name:args[3],price:args[4],month_key:args[5],wallet_address:args[6],status:'reserved',web_request:args[7],created_at:new Date()};
    if(sql.includes("SET status='web_payment'")) order.status='web_payment';
    if(sql.includes("SET status = 'paid_pending_delivery'")) order.status='paid_pending_delivery';
    if(sql.includes('SET delivery_message_id')) order.delivery_message_id=args[1];
    if(sql.includes('RETURNING *') || sql.includes("SET status='web_payment'")) rows.push(order);
    return {rows,rowCount:rows.length};
  }};
  const deps={marketplacePool:pool,getMarketplaceSpendableBalance:async()=>({ok:true,settings:{drip_realm_id:'realm',currency_id:'charm',drip_api_key:'mock'},memberIds:['buyer'],botMemberId:'bot'}),
    extractDripCurrencyAmountFromPayload:()=>40000,getWalletLinks:async()=>[{verified:true,drip_member_id:'buyer'}],
    webTransport:{buildDripHeaders:()=>({}),fetchWithTimeout:async(url,options)=>{
      charges++;assert.ok(url.endsWith('/members/buyer/transfer'));
      assert.deepEqual(JSON.parse(options.body),{amount:20000,currencyId:'charm',recipientId:'bot'});
      if(timeout)throw Error('unknown');
      return {ok:true,status:200,json:async()=>({success:true})};
    }}};
  const thread={id:'123',members:{add:async()=>{}},send:async msg=>{messages.push(msg);return {id:'999'}}};
  const user='826581856400179210';
  const guild={members:{cache:new Map(),fetch:async()=>({user:{id:user,username:'owner'}})},channels:{fetch:async()=>({threads:{create:async()=>thread}})}};
  const input={requestId:'a'.repeat(36),wallet:'0x'+'b'.repeat(40),item:'common',price:20000};
  const buy=data=>webBuy(deps,{guilds:{fetch:async()=>guild}},'123',user,data);
  await buy({...input,price:10});
  assert.equal(charges,0);
  await buy(input);
  await buy(input);
  assert.equal(charges,1);
  assert.equal(order.web_request,input.requestId);
  assert.equal(order.wallet_address,input.wallet);
  assert.equal(order.status,timeout?'web_payment':'paid_pending_delivery');
  if(!timeout) assert.ok(messages.some(m=>m.components?.length));
  if(!timeout) assert.ok(messages.at(-1).allowedMentions.users.includes(user));
  const snapshot=await webStore(deps,'123',user);
  assert.equal(snapshot.orders[0].status,order.status);
  assert.equal(snapshot.items.length,7);
}
test(false).then(()=>test(true)).then(()=>console.log('Web checkout tests passed'));
