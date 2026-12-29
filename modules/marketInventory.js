'use strict';
const { JsonRpcProvider, Contract } = require('ethers');
const wallet = '0x511cacd02bfa82807655c8f178125e2bea217991';
const squigs = '0x8c9a02c0585200c4c65608df6b8def543d33792a';
const keyPattern = /^nft([1-9]\d{0,18})v([1-9]\d{0,9})$/;
const table = 'malformed_wallet_stock';
const orders = 'malformed_marketplace_purchases';
const locked = [
  'reserved',
  'web_payment',
  'paid_pending_delivery',
  'delivered',
];
const format = (r) => ({
  key: 'nft' + r.id + 'v' + r.version,
  contract: r.contract,
  token: r.token,
  standard: r.standard,
  collection: r.contract === squigs ? 'Squigs' : r.collection,
  name: (r.contract === squigs ? 'Squig' : r.collection) + ' #' + r.token,
  image: r.image,
  price: r.price,
  published: r.published,
  quantity: r.quantity,
  state: locked.includes(r.status)
    ? r.status
    : r.published
      ? 'listed'
      : 'private',
  cap: 1,
  remaining: 1,
});
async function setup(pool) {
  await pool.query(`CREATE TABLE IF NOT EXISTS ${table}(
 id BIGSERIAL PRIMARY KEY, guild TEXT NOT NULL, contract TEXT NOT NULL, token TEXT NOT NULL,
 standard TEXT NOT NULL, collection TEXT NOT NULL, image TEXT, quantity TEXT NOT NULL,
 held BOOLEAN NOT NULL DEFAULT true, published BOOLEAN NOT NULL DEFAULT false,
 price INTEGER CHECK(price>0), version INTEGER NOT NULL DEFAULT 1,
 purchase BIGINT, UNIQUE(guild,contract,token));
 CREATE TABLE IF NOT EXISTS malformed_wallet_sync(guild TEXT PRIMARY KEY, refreshed TIMESTAMPTZ NOT NULL)`);
}
async function holdings(getPage) {
  const seen = new Set(),
    items = new Map();
  let cursor;
  do {
    const page = await getPage(cursor);
    if (!Array.isArray(page?.ownedNfts) || seen.has(cursor))
      throw Error('Incomplete inventory');
    seen.add(cursor);
    for (const n of page.ownedNfts) {
      const contract = String(n.contract?.address).toLowerCase();
      if (!/^0x[a-f0-9]{40}$/.test(contract) || n.tokenId == null)
        throw Error('Invalid holding');
      const token = BigInt(n.tokenId).toString(),
        quantity = BigInt(n.balance ?? 1).toString();
      if (BigInt(quantity) < 1n) continue;
      const standard = String(
        n.tokenType || n.contract.tokenType || 'UNKNOWN',
      ).toUpperCase();
      const image =
        [n.image?.cachedUrl, n.image?.thumbnailUrl, n.image?.pngUrl].find(
          (url) =>
            typeof url === 'string' &&
            url.startsWith('https://') &&
            url.length < 1200,
        ) || null;
      const collection =
        String(n.contract.name || n.contract.symbol || 'NFT')
          .replace(/[^a-zA-Z0-9 .-]/g, '')
          .trim()
          .slice(0, 55) || 'NFT';
      items.set(contract + ':' + token, {
        contract,
        token,
        quantity,
        standard,
        collection,
        image,
      });
    }
    cursor = page.pageKey;
  } while (cursor);
  return [...items.values()];
}
async function chainOwns(asset) {
  const rpc =
    process.env.ETH_RPC_URL ||
    'https://eth-mainnet.g.alchemy.com/v2/' + process.env.ALCHEMY_API_KEY;
  const provider = new JsonRpcProvider(rpc);
  try {
    if ((await provider.getNetwork()).chainId !== 1n)
      throw Error('Wrong chain');
    const token = new Contract(
      asset.contract,
      [
        'function ownerOf(uint256) view returns(address)',
        'function balanceOf(address,uint256) view returns(uint256)',
      ],
      provider,
    );
    if (asset.standard === 'ERC721')
      return (await token.ownerOf(asset.token)).toLowerCase() === wallet;
    if (asset.standard === 'ERC1155')
      return (await token.balanceOf(wallet, asset.token)) > 0n;
    return false;
  } finally {
    provider.destroy();
  }
}
async function refresh(pool, guild, getPage) {
  const db = await pool.connect();
  try {
    await db.query('BEGIN');
    await db.query(
      "SELECT pg_advisory_xact_lock(hashtext('market-wallet'),hashtext($1))",
      [guild],
    );
    const items = await holdings(getPage);
    const payload = JSON.stringify(items);
    await db.query(
      `INSERT INTO ${table}(guild,contract,token,standard,collection,image,quantity)
   SELECT $1,contract,token,standard,collection,image,quantity FROM jsonb_to_recordset($2::jsonb)
   AS a(contract text,token text,standard text,collection text,image text,quantity text)
   ON CONFLICT(guild,contract,token) DO UPDATE SET held=true,quantity=excluded.quantity,
    image=COALESCE(excluded.image,${table}.image),standard=excluded.standard,collection=excluded.collection`,
      [guild, payload],
    );
    await db.query(
      `UPDATE ${table} s SET held=false,published=false,version=version+1
   WHERE s.guild=$1 AND held AND NOT EXISTS(SELECT 1 FROM jsonb_to_recordset($2::jsonb)
   AS a(contract text,token text) WHERE a.contract=s.contract AND a.token=s.token)`,
      [guild, payload],
    );
    await db.query(
      'INSERT INTO malformed_wallet_sync VALUES($1,NOW()) ON CONFLICT(guild) DO UPDATE SET refreshed=NOW()',
      [guild],
    );
    await db.query('COMMIT');
  } catch (e) {
    await db.query('ROLLBACK');
    throw e;
  } finally {
    db.release();
  }
}
async function list(pool, guild, onlyListed = false) {
  const r = await pool.query(
    `SELECT s.*,p.status FROM ${table} s LEFT JOIN ${orders} p ON p.id=s.purchase
 WHERE s.guild=$1 AND s.held AND ($2=false OR s.published) ORDER BY s.contract,s.token::numeric`,
    [guild, onlyListed],
  );
  return r.rows.map(format).filter((x) => !onlyListed || x.state === 'listed');
}
async function edit(pool, guild, input, owns = chainOwns) {
  const match = keyPattern.exec(input.key);
  if (
    !match ||
    !Number.isSafeInteger(input.price) ||
    input.price < 1 ||
    input.price > 2147483647 ||
    typeof input.publish !== 'boolean'
  )
    throw Error('Invalid listing');
  const args = [guild, match[1], match[2]];
  if (input.publish) {
    const asset = (
      await pool.query(
        `SELECT * FROM ${table} WHERE guild=$1 AND id=$2 AND version=$3 AND held`,
        args,
      )
    ).rows[0];
    if (!asset) return 'Listing changed. Check its current status.';
    if (!(await owns(asset)))
      return 'Ownership could not be verified. Refresh the wallet.';
  }
  const result = await pool.query(
    `UPDATE ${table} s SET version=version+1,price=$4,published=$5
 WHERE guild=$1 AND id=$2 AND version=$3 AND held AND NOT EXISTS
 (SELECT 1 FROM ${orders} p WHERE p.id=s.purchase AND p.status=ANY($6::text[]))`,
    [...args, input.price, input.publish, locked],
  );
  return !result.rowCount
    ? 'Listing changed or reserved. Check its current status.'
    : input.publish
      ? 'Published to buyer preview.'
      : 'Saved privately.';
}
async function reserve(db, guild, item, purchase) {
  const [, id, version] = keyPattern.exec(item.key);
  const result = await db.query(
    `UPDATE ${table} SET published=false,purchase=$5,version=version+1
 WHERE guild=$1 AND id=$2 AND version=$3 AND price=$4 AND held AND published`,
    [guild, id, version, item.price, purchase],
  );
  if (!result.rowCount) throw Error('Listing changed');
}
async function inventory(deps, guild, input) {
  const pool = deps.marketplacePool;
  await setup(pool);
  let message = '';
  if (input.action === 'sync') {
    await refresh(pool, guild, deps.inventoryPage);
    message = 'Wallet refreshed.';
  } else if (input.action === 'edit') {
    message = await edit(pool, guild, input);
  } else if (input.action !== 'read') throw Error('Invalid action');
  const stamp = await pool.query(
    'SELECT refreshed FROM malformed_wallet_sync WHERE guild=$1',
    [guild],
  );
  return {
    wallet,
    message,
    refreshed: stamp.rows[0]?.refreshed || null,
    items: await list(pool, guild),
  };
}
module.exports = {
  inventory,
  setup,
  holdings,
  refresh,
  edit,
  list,
  reserve,
  chainOwns,
  keyPattern,
  wallet,
};
