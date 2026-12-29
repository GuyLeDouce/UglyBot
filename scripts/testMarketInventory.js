// Offline integration fixture. Requires @electric-sql/pglite installed locally (--no-save).
const { PGlite } = require('@electric-sql/pglite');
const inv = require('../modules/marketInventory');
const market = require('../modules/marketplaceCommand');
const assert = require('node:assert/strict');
(async () => {
  const db = new PGlite();
  const pool = {
    connect: async () => pool,
    release() {},
    async query(sql, args) {
      if (!args && sql.includes('CREATE TABLE')) return db.exec(sql);
      const r = await db.query(sql, args);
      r.rowCount = r.affectedRows || r.rows.length;
      return r;
    },
  };
  const guild = '123',
    contract = { address: '0x8c9a02c0585200c4c65608df6b8def543d33792a' };
  const nft = { contract, tokenId: '1', tokenType: 'ERC721' };
  const page = async (key) =>
    key
      ? { ownedNfts: [{ ...nft, tokenId: '2' }] }
      : { ownedNfts: [nft], pageKey: 'more' };
  await market.ensureMarketplaceTables({ marketplacePool: pool });
  await inv.setup(pool);
  await inv.refresh(pool, guild, page);
  const all = () => inv.list(pool, guild);
  const live = () => inv.list(pool, guild, true);
  assert.equal((await all()).length, 2);
  assert.equal((await live()).length, 0);
  const publish = async (key) =>
    inv.edit(
      pool,
      guild,
      { key, publish: true, price: 1000 },
      async () => true,
    );
  await publish('nft1v1');
  const one = (await live())[0];
  assert.equal(one.key, 'nft1v2');
  assert.match(await publish('nft1v1'), /changed/);
  await assert.rejects(inv.refresh(pool, guild, async () => ({})));
  assert.equal((await live()).length, 1);
  const user = '826581856400179210';
  let debits = 0;
  const deps = {
    marketplacePool: pool,
    inventoryOwner: async () => true,
    getMarketplaceSpendableBalance: async () => ({
      ok: true,
      settings: {
        drip_realm_id: 'realm',
        currency_id: 'charm',
        drip_api_key: 'mock',
      },
      memberIds: ['buyer'],
      botMemberId: 'bot',
    }),
    extractDripCurrencyAmountFromPayload: () => 40000,
    getWalletLinks: async () => [{ verified: true, drip_member_id: 'buyer' }],
    webTransport: {
      buildDripHeaders: () => ({}),
      fetchWithTimeout: async () => {
        debits++;
        return { ok: true, status: 200, json: async () => ({ success: true }) };
      },
    },
  };
  const thread = {
    id: '123',
    members: { add: async () => {} },
    send: async () => ({ id: '999' }),
    setArchived: async () => {},
  };
  const client = {
    guilds: {
      fetch: async () => ({
        members: {
          cache: new Map(),
          fetch: async () => ({ user: { id: user, username: 'owner' } }),
        },
        channels: {
          fetch: async () => ({ threads: { create: async () => thread } }),
        },
      }),
    },
  };
  const buy = (asset, price = 1000) =>
    market.webBuy(deps, client, guild, user, {
      wallet: '0x' + 'a'.repeat(40),
      requestId: crypto.randomUUID(),
      item: asset.key,
      price,
    });
  await buy(one, 999);
  assert.equal(debits, 0);
  console.log(await buy(one));
  assert.equal(debits, 1);
  assert.equal((await live()).length, 0);
  await buy(one);
  assert.equal(debits, 1);
  assert.match(await publish((await all())[0].key), /reserved/);
  await publish((await all())[1].key);
  deps.inventoryOwner = async () => false;
  console.log(await buy((await live())[0]));
  assert.equal(debits, 1);
  await inv.refresh(pool, guild, async () => ({ ownedNfts: [] }));
  assert.equal((await all()).length, 0);
  await inv.refresh(pool, guild, page);
  assert.equal((await live()).length, 0);
  await db.close();
  console.log('Database checkout tests passed');
})().catch((e) => {
  console.error(e.message, e.stack?.slice(0, 400));
  process.exit(1);
});
