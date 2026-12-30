const assert = require('node:assert/strict');
const { createHash, createHmac, randomBytes } = require('node:crypto');
const { once } = require('node:events');
const { startClaimPortalApi, validSignature } = require('../modules/claim-portal-api');
const { confirmation, decodeConfirmation } = require('../modules/passive-claim-service');
const route = '/internal/claims/quote';

async function run() {
  const secret = randomBytes(32).toString('hex');
  const admin = '123456789012345678', guild = '234567890123456789';
  const body = JSON.stringify({ discordId: admin });
  const now = Date.now();
  const signed = (path, text, stamp = Date.now()) => {
    const nonce = randomBytes(24).toString('hex');
    const digest = createHash('sha256').update(text).digest('hex');
    const signature = createHmac('sha256', secret)
      .update(['uglybot-claim-v1', 'POST', path, String(stamp), nonce, digest].join('\n')).digest('hex');
    return { 'x-claim-timestamp': String(stamp), 'x-claim-nonce': nonce, 'x-claim-signature': signature };
  };
  const headers = signed(route, body, now);
  assert.equal(validSignature(headers, body, [secret], now), true);
  assert.equal(validSignature(headers, body, [secret], now + 60001), false);
  assert.equal(validSignature(headers, body + ' ', [secret], now), false);
  assert.equal(validSignature(headers, body, [secret], now, '/internal/claims/status'), false);
  const token = confirmation(guild, admin, {
    quotedAt: new Date(now), payoutType: 'per_up', payoutAmount: 1,
    claimableAmount: 10, nftEntries: [],
  }, 'recipient', { drip_realm_id: 'realm', currency_id: 'currency' }, secret);
  assert.ok(decodeConfirmation(guild, admin, token, secret, now));
  assert.equal(decodeConfirmation(guild, guild, token, secret, now), null);
  assert.equal(decodeConfirmation(guild, admin, token, secret, now + 300001), null);

  const seen = new Set();
  const pool = { async query(query, args) {
    if (!query.includes('INSERT INTO claim_portal_nonces')) return {};
    if (seen.has(args[0])) return { rowCount: 0 };
    seen.add(args[0]);
    return { rowCount: 1 };
  } };
  const env = { CHARM_CLAIM_PORTAL_ENABLED: '1', CHARM_CLAIM_SHARED_SECRET: secret,
    CHARM_CLAIM_PORTAL_ADMIN_DISCORD_ID: admin, CHARM_CLAIM_INTERNAL_PORT: '55921' };
  let executions = 0;
  let quoteCalls = 0;
  const server = await startClaimPortalApi({
    pool, guildId: guild, env,
    quote: async (g, d) => {
      quoteCalls++;
      assert.equal(g, guild);
      assert.equal(d, admin);
      await new Promise((done) => setTimeout(done, 5100));
      return { claimableAmount: 10 };
    },
    execute: async () => { executions++; return { status: 'completed' }; },
  });
  try {
    const post = (path, data, auth, extra) => fetch(`http://[::1]:${env.CHARM_CLAIM_INTERNAL_PORT}${path}`, {
      method: 'POST', headers: { 'content-type': 'application/json', ...auth, ...extra }, body: data,
    });
    assert.equal((await post(route, body)).status, 403);
    assert.equal((await post(route, body, headers, { origin: 'https://uglydex.com' })).status, 404);
    assert.equal((await post(route, body, signed(route, body, now - 61000))).status, 403);
    const spoofed = JSON.stringify({ discordId: guild });
    assert.equal((await post(route, spoofed, signed(route, spoofed))).status, 403);
    const [response, joined] = await Promise.all([
      post(route, body, headers),
      post(route, body, signed(route, body)),
    ]);
    assert.equal(joined.status, 200);
    assert.deepEqual(await joined.json(), { claimableAmount: 10 });
    assert.equal(quoteCalls, 1);
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { claimableAmount: 10 });
    await new Promise((done) => setTimeout(done, 1300));
    assert.equal((await post(route, body, headers)).status, 403);
    const execute = '/internal/claims/execute';
    const request = { discordId: admin, requestId: 'a-valid-test-request', confirmed: token };
    const modified = JSON.stringify({ ...request, amount: 5000 });
    assert.equal((await post(execute, modified, signed(execute, modified))).status, 400);
    const valid = JSON.stringify(request);
    assert.equal((await post(execute, valid, signed(execute, valid))).status, 200);
    assert.equal(executions, 1);
  } finally {
    server.close();
    await once(server, 'close');
  }
  const holderEnv = { ...env, CHARM_CLAIM_HOLDERS_ENABLED: '1', CHARM_CLAIM_INTERNAL_PORT: '55922' };
  const holderServer = await startClaimPortalApi({
    pool, guildId: guild, env: holderEnv,
    browse:async()=>({items:[]}), inventory:async()=>({ok:true}), shelf:async()=>({ok:true}),
    store: async () => ({ok:true}), buy: async () => ({ok:true}),
    quote: async (g, d) => {
      assert.equal(g, guild);
      return { caller: d };
    },
    status: async (g, d) => ({ guild: g, caller: d }),
  });
  try {
    const postHolder = (path, data, auth) => fetch(`http://[::1]:${holderEnv.CHARM_CLAIM_INTERNAL_PORT}${path}`, {
      method: 'POST', headers: { 'content-type': 'application/json', ...auth }, body: data,
    });
    const member = '345678901234567890';
    const memberBody = JSON.stringify({ discordId: member });
    const clock=Date.now;
    try{
    for(const open of [false,true]){
    Date.now=()=>Date.parse('2027-01-01T05:00:00Z')+(open?0:-2000);
    const browse='/internal/claims/browse', guest=JSON.stringify({discordId:'guest'});
    assert.equal((await postHolder(browse,guest,signed(browse,guest))).status,open?200:403);
    for (const action of ["store","buy","inventory","shelf"]) {
      const endpoint = "/internal/claims/"+action;
      for(const discordId of [member,admin]) {
        const data=JSON.stringify({discordId,...(action==="buy"?{item:"nft1v1",wallet:"0x"+"a".repeat(40),price:20000,requestId:"a-valid-test-request"}:action==="inventory"?{action:"read"}:{})});
        assert.equal((await postHolder(endpoint,data,signed(endpoint,data))).status,discordId===admin || (open && ["buy","shelf"].includes(action))?200:403);
      }
    }
    }
    }finally{Date.now=clock}
    const [ownerQuote, memberQuote] = await Promise.all([
      postHolder(route, body, signed(route, body)),
      postHolder(route, memberBody, signed(route, memberBody)),
    ]);
    assert.deepEqual(await ownerQuote.json(), { caller: admin });
    assert.deepEqual(await memberQuote.json(), { caller: member });
    assert.equal((await postHolder(route, memberBody, signed(route, body))).status, 403);
    const path = '/internal/claims/status';
    const status = JSON.stringify({ discordId: member, requestId: 'a-valid-test-request' });
    assert.deepEqual(await (await postHolder(path, status, signed(path, status))).json(), { guild, caller: member });
  } finally {
    holderServer.close();
    await once(holderServer, 'close');
  }
  console.log('Private claim transport checks passed.');
}
run().catch((error) => { console.error(error); process.exitCode = 1; });
