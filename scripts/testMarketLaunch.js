const assert=require('node:assert/strict');
const {live,redirect,schedule}=require('../modules/marketLaunch');
const market=require('../modules/marketplaceCommand');
async function test(){
 const reset=Date.parse('2027-01-01T05:00:00Z');
 assert(!live(reset-1));assert(live(reset));
 assert.notEqual(market.getMarketplaceMonthKey(new Date(reset-1)),market.getMarketplaceMonthKey(new Date(reset)));
 const original=Date.now,network=global.fetch;
 const channelId='1523396142321242153';
 let sent=0,edits=0;
 const row={channel_id:channelId,panel_id:'old'};
 const pool={query:async sql=>{
 if(sql.includes('SET post_id'))row.post_id='sent';
 if(sql.includes('SET updated'))row.updated=true;
 return {rows:[row]};
 }};
 const panel={author:{id:'bot'},embeds:[{title:'Malformed Marketplace'}],components:[{components:[{customId:'marketplace_open'}]}],edit:async()=>edits++};
 const client={user:{id:'bot'},guilds:{fetch:async()=>({channels:{fetch:async id=>{
 assert.equal(id,channelId);
 return {messages:{fetch:async key=>key==='old'?panel:[]},send:async payload=>{
 assert.equal(payload.components[0].components[0].url,'https://uglydex.com/marketplace');sent++;return {id:'sent'}
 }};
 }}})}};
 try{
 Date.now=()=>reset-1;
 await schedule(client,'test',pool);assert.equal(sent,0);
 global.fetch=async()=>({ok:true,json:async()=>({items:[]})});
 Date.now=()=>reset;
 await schedule(client,'test',pool);await schedule(client,'test',pool);
 assert.equal(sent,1);assert.equal(edits,1);
 for(const customId of ['marketplace_open','marketplace_confirm_yes:123456abcdef','marketplace_buy_common','marketplace_select_item']){
 let reply;
 const fn=customId.includes('select')?market.handleMarketplaceSelectMenu:market.handleMarketplaceButton;
 await fn({customId,reply:async x=>reply=x},{});
 assert.deepEqual(reply,{...redirect(),flags:64});
 }
 }finally{Date.now=original;global.fetch=network}
}
test().then(()=>console.log('Launch checks passed'));
