const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const path = require('node:path');
const os = require('node:os');
const vm = require('node:vm');
const { Pool } = require('pg');
const { createPassiveClaimService } = require('../modules/passive-claim-service');
const {
  ClaimConflict, ensurePassiveClaimLedger, reservePassiveClaim,
  transitionPassiveClaim, recordPaidPassiveClaim,
} = require('../modules/passive-claim-ledger');

async function run() {
  const fixtureModule = process.env.CLAIM_TEST_EMBEDDED_POSTGRES || 'embedded-postgres';
  const { default: EmbeddedPostgres } = await import(fixtureModule);
  const root = await fs.mkdtemp(path.join(os.tmpdir(), 'passive-claims-'));
  const pg = new EmbeddedPostgres({
    databaseDir: path.join(root, 'db'),
    user: 'fixture', password: 'fixture', port: 55917,
    persistent: false, postgresFlags: ['-h', '127.0.0.1', '-k', '', '-c', 'io_method=sync'],
    onLog() {},
  });
  let pool;
  try {
    await pg.initialise();
    await pg.start();
    pool = new Pool({ host: '127.0.0.1', port: 55917, user: 'fixture', password: 'fixture', database: 'postgres' });
    const index = await fs.readFile(path.join(__dirname, '../index.js'), 'utf8');
    const schema = index.slice(index.indexOf('async function ensureClaimsSchema'), index.indexOf('async function ensureMarketplaceSchema'));
    await vm.runInNewContext(`${schema}; ensureClaimsSchema()`, {
      claimsPool: pool, DATABASE_URL_CLAIMS: true, console: { log() {} },
    });
    await ensurePassiveClaimLedger(pool);
    await ensurePassiveClaimLedger(pool);

    const entry = { chain: 'ethereum', contractAddress: '0xabc', tokenId: '77', walletAddress: 'wallet', unitValue: 50, claimableAmount: 50 };
    const nftKey = (chain, contract, token) => `${chain}:${contract}:${token}`;
    const readClaimStates = async (guild, entries, client) => {
      const { rows } = await client.query('SELECT * FROM nft_claims WHERE guild_id = $1', [guild]);
      return new Map(rows.map((row) => [nftKey(row.chain, row.contract_address, row.token_id), row]));
    };
    const quote = { nftEntries: [entry], totalNfts: 1, payoutType: 'per_up', payoutAmount: 1, claimableAmount: 50, quotedAt: '2026-01-02T00:00:00.000Z' };
    const command = (source, requestId, discordId = 'holder', forQuote = quote) => (
      reservePassiveClaim(pool, { guildId: 'guild', discordId, source, requestId, quote: forQuote, readClaimStates, nftKey })
    );

    const competing = await Promise.allSettled([command('discord', 'd1'), command('uglydex', 'w1', 'other-holder')]);
    assert.equal(competing.filter((result) => result.status === 'fulfilled').length, 1);
    assert.ok(competing.find((result) => result.status === 'rejected').reason instanceof ClaimConflict);
    const { operation } = competing.find((result) => result.status === 'fulfilled').value;
    const duplicate = await command(operation.source, operation.request_id, operation.discord_id);
    assert.equal(duplicate.created, false);
    assert.equal(duplicate.operation.id, operation.id);

    assert.equal((await transitionPassiveClaim(pool, operation.id, 'reserved', 'processing')).status, 'processing');
    assert.equal(await transitionPassiveClaim(pool, operation.id, 'reserved', 'processing'), null);
    await transitionPassiveClaim(pool, operation.id, 'processing', 'reconciliation');
    await assert.rejects(command('uglydex', 'refresh'), ClaimConflict);
    await assert.rejects(recordPaidPassiveClaim(pool, operation.id), /lacks payout confirmation/);

    await transitionPassiveClaim(pool, operation.id, 'reconciliation', 'paid', 'provider-1');
    await assert.rejects(command('uglydex', 'before-record'), ClaimConflict);
    const completions = await Promise.all([recordPaidPassiveClaim(pool, operation.id), recordPaidPassiveClaim(pool, operation.id)]);
    assert.ok(completions.every((value) => value.status === 'completed'));
    const { rows: events } = await pool.query('SELECT * FROM claim_events');
    assert.deepEqual(events.map((event) => [event.amount, event.source]), [['50', operation.source]]);
    await assert.rejects(command('uglydex', 'stale'), ClaimConflict);
    const next = await command('uglydex', 'fresh', 'other-holder', {
      ...quote,
      nftEntries: [{ ...entry, lastClaimedAt: quote.quotedAt }],
      quotedAt: '2026-01-03T00:00:00.000Z',
    });
    assert.equal(next.created, true);
    await transitionPassiveClaim(pool, next.operation.id, 'reserved', 'failed');
    assert.equal((await pool.query('SELECT * FROM passive_claim_reservations')).rowCount, 0);
    const settings = { drip_api_key: 'fixture', drip_realm_id: 'realm', currency_id: 'charm' };
    let mode = 'settles';
    let sends = 0;
    let receiptAttempts = 0;
    let liveQuote = {
      ...quote, quotedAt: new Date().toISOString(), scoringErrors: [],
      nftEntries: [{ ...entry, tokenId: '78', rewardStartAt: new Date(0) }],
    };
    const service = createPassiveClaimService({
      pool, inputs: async () => ({ links: [{ id: 'fixture-wallet' }], settings }),
      calculate: async () => structuredClone(liveQuote),
      recipientFor: async () => 'recipient',
      senderId: () => 'sender',
      payout: async () => {
        sends++;
        if (mode === 'ambiguous') throw new Error('Provider response was interrupted');
        return mode === 'declines' ? { rejected: true } : { reference: 'fixture-reference-2' };
      },
      postReceipt: async () => { receiptAttempts++; throw new Error('Discord offline'); },
      readClaimStates, nftKey, confirmationSecret: 'fixture-secret-only-used-in-tests',
    });
    const getConfirmation = () => service.confirmation('guild', 'holder', [{ id: 'wallet' }], settings, liveQuote);
    const execute = async (source, requestId, supplied) => service.execute({
      guildId: 'guild', discordId: 'holder', source, requestId, confirmed: supplied,
    });

    const stale = await getConfirmation();
    liveQuote = { ...liveQuote, claimableAmount: 51 };
    assert.equal((await execute('uglydex', 'web-stale-id-00001', stale)).status, 'refresh');
    assert.equal(sends, 0);
    const click = await getConfirmation();
    const completed = await execute('uglydex', 'web-confirmed-00001', click);
    assert.equal(completed.status, 'completed');
    assert.equal((await execute('uglydex', 'web-confirmed-00001', click)).id, completed.id);
    assert.equal(receiptAttempts, 1);
    assert.equal(sends, 1);
    assert.equal((await service.status('guild', 'other-holder', 'web-confirmed-00001')), null);

    mode = 'ambiguous';
    liveQuote = { ...liveQuote, nftEntries: [{ ...entry, tokenId: '79', rewardStartAt: new Date(0) }] };
    const uncertain = await execute('discord', 'discord-ambiguous-01');
    assert.equal(uncertain.status, 'reconciliation');
    assert.equal((await execute('uglydex', 'web-overlap-000001', await getConfirmation())).status, 'conflict');
    assert.equal(sends, 2);

    mode = 'declines';
    liveQuote = { ...liveQuote, nftEntries: [{ ...entry, tokenId: '80', rewardStartAt: new Date(0) }] };
    assert.equal((await execute('uglydex', 'web-rejected-000001', await getConfirmation())).status, 'failed');
    assert.equal((await pool.query('SELECT * FROM passive_claim_reservations WHERE token_id = $1', ['80'])).rowCount, 0);
    console.log('Passive claim PostgreSQL ledger and mocked payout checks passed.');
  } finally {
    if (pool) await pool.end();
    await pg.stop().catch(() => {});
    await fs.rm(root, { recursive: true, force: true });
  }
}
run().catch((error) => { console.error(error); process.exitCode = 1; });
