const {live}=require('./marketLaunch');
const { createServer } = require('node:http');
const { createHash, createHmac, timingSafeEqual } = require('node:crypto');

const defaultRoute = '/internal/claims/quote';
const actions = new Map([
  ['/internal/claims/browse','browse'],
  ['/internal/claims/inventory', 'inventory'],
  ['/internal/claims/shelf', 'shelf'],
  ['/internal/claims/store', 'store'],
  ['/internal/claims/buy', 'buy'],
  ['/internal/claims/miracle', 'miracle'],
  ['/internal/claims/miracleStatus', 'miracleStatus'],
  [defaultRoute, 'quote'],
  ['/internal/claims/execute', 'execute'],
  ['/internal/claims/status', 'status'],
]);
const requestIdPattern = /^[a-zA-Z0-9_-]{16,100}$/;
const confirmationPattern = /^\d{13}\.[a-f0-9]{64}\.[a-f0-9]{64}$/;
const skew = 60_000;
const maximumResponseBytes = 2 * 1024 * 1024;
const identity = /^[0-9]{17,22}$/;

function validSignature(headers, body, secrets, now, route = defaultRoute) {
  const timestamp = headers['x-claim-timestamp'];
  const nonce = headers['x-claim-nonce'];
  const signature = headers['x-claim-signature'];
  if (
    typeof timestamp !== 'string' || !/^\d{13}$/.test(timestamp) ||
    Math.abs(now - Number(timestamp)) > skew ||
    typeof nonce !== 'string' || !/^[a-f0-9]{48}$/.test(nonce) ||
    typeof signature !== 'string' || !/^[a-f0-9]{64}$/.test(signature)
  ) return false;

  const hash = createHash('sha256').update(body).digest('hex');
  const input = ['uglybot-claim-v1', 'POST', route, timestamp, nonce, hash].join('\n');
  return secrets.some((secret) => timingSafeEqual(
    createHmac('sha256', secret).update(input).digest(), Buffer.from(signature, 'hex')
  ));
}

async function startClaimPortalApi({ pool, quote, execute, status, inventory, browse, shelf, store, buy, miracle, miracleStatus, guildId, env = process.env }) {
  if (env.CHARM_CLAIM_PORTAL_ENABLED !== '1') return;
  const adminId = env.CHARM_CLAIM_PORTAL_ADMIN_DISCORD_ID;
  const holdersEnabled = env.CHARM_CLAIM_HOLDERS_ENABLED === '1';
  const secrets = [env.CHARM_CLAIM_SHARED_SECRET, env.CHARM_CLAIM_PREVIOUS_SECRET].filter(Boolean);
  const port = Number(env.CHARM_CLAIM_INTERNAL_PORT || 8061);
  if (
    !identity.test(adminId ?? '') || !identity.test(guildId ?? '') ||
    !secrets.length || secrets.some((secret) => secret.length < 32) ||
    !Number.isInteger(port) || port < 1024 || port > 65535 || port === Number(env.PORT)
  ) throw new Error('Invalid claim portal configuration');

  await pool.query(`
    CREATE TABLE IF NOT EXISTS christmas_miracle_2026 (
      collector TEXT PRIMARY KEY, discord TEXT UNIQUE NOT NULL, recipient TEXT UNIQUE NOT NULL,
      reserved_at TIMESTAMPTZ NOT NULL DEFAULT now(), paid_at TIMESTAMPTZ, receipt TEXT
    );
    ALTER TABLE christmas_miracle_2026
      ADD COLUMN IF NOT EXISTS balance_before DOUBLE PRECISION,
      ADD COLUMN IF NOT EXISTS balance_after DOUBLE PRECISION,
      ADD COLUMN IF NOT EXISTS attempted BOOLEAN NOT NULL DEFAULT false,
      ADD COLUMN IF NOT EXISTS realm TEXT,
      ADD COLUMN IF NOT EXISTS currency TEXT;
    CREATE TABLE IF NOT EXISTS claim_portal_nonces (
      nonce TEXT PRIMARY KEY,
      expires_at TIMESTAMPTZ NOT NULL
    );
    CREATE INDEX IF NOT EXISTS claim_portal_nonces_expiration
      ON claim_portal_nonces (expires_at);
  `);
  const handlers = { quote, execute, status, inventory, browse, shelf, store, buy, miracle, miracleStatus };
  const active = new Set();
  const nextAllowed = new Map();
  const quotes = new Map();
  let quoteMinute = 0;
  let quoteCount = 0;
  const quoteConcurrency = holdersEnabled ? 4 : 1;
  function sharedQuote(discordId, input) {
    const cursor = input.historyBefore || '';
    const now = Date.now();
    for (const [id, work] of quotes) {
      if (work.expiresAt <= now) quotes.delete(id);
    }
    const prior = quotes.get(discordId);
    if (prior?.cursor === cursor) return prior.promise;
    if (prior?.expiresAt === Infinity) return null;
    const running = [...quotes.values()].filter((work) => work.expiresAt === Infinity);
    if (running.length >= quoteConcurrency) return null;
    const work = { cursor, expiresAt: Infinity };
    work.promise = Promise.resolve().then(() => quote(guildId, discordId, input));
    quotes.set(discordId, work);
    work.promise.then(
      () => { work.expiresAt = Date.now() + 1250; },
      () => { if (quotes.get(discordId) === work) quotes.delete(discordId); }
    );
    return work.promise;
  }
  const server = createServer({ requestTimeout: 6000, headersTimeout: 5000, maxHeaderSize: 4096 }, async (req, res) => {
    const reply = (status, body = {}) => {
      const json = JSON.stringify(body);
      res.writeHead(status, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
      res.end(json);
    };
    const action = actions.get(req.url);
    if (req.method !== 'POST' || !action || !handlers[action] || req.headers.origin) return reply(404);
    if (req.headers['content-type']?.split(';')[0].trim() !== 'application/json') return reply(415);
    const declaredLength = req.headers['content-length'];
    const length = declaredLength === undefined ? null : Number(declaredLength);
    if (length !== null && (!Number.isInteger(length) || length < 1 || length > 512)) return reply(413);
    let reading = false, key=action;
    try {
      let body = '';
      let received = 0;
      req.setTimeout(5000, () => req.destroy());
      for await (const chunk of req) {
        received += chunk.length;
        if (received > 512 || (length !== null && received > length)) return reply(413);
        body += chunk.toString('utf8');
      }
      // The socket deadline above protects body delivery. A valid quote can
      // outlast that deadline while the bot reads ownership and trait providers.
      req.setTimeout(0);
      const now = Date.now();
      if (!received || (length !== null && received !== length)) return reply(400);
      if (!validSignature(req.headers, body, secrets, now, req.url)) {
        console.warn('Claim API request signature rejected');
        return reply(403);
      }
      let input;
      try { input = JSON.parse(body); } catch { return reply(400); }
      // UglyDex authenticates the caller and checks current on-chain holdings
      // before signing. Keep the configured owner restriction during preview.
      const discordId = input?.discordId;
      const market = ['buy','store','inventory','shelf','browse'].includes(action);
      const guest=action==='browse';
      const publicAction=['buy','shelf','browse'].includes(action)&&live(now);
      if (guest ? (!publicAction||discordId!=='guest') :
        (!identity.test(discordId??'') || typeof discordId!=='string' ||
         (discordId!==adminId && !(market?publicAction:holdersEnabled))))return reply(403);
      if (action==='buy' && live(now) && !/^(custom|nft[1-9]\d{0,18}v[1-9]\d{0,9})$/.test(input.item??''))return reply(400);
      if (action === 'buy' && (
        !/^(?:[a-z]{3,12}|nft[1-9]\d{0,18}v[1-9]\d{0,9})$/.test(input.item ?? '') ||
        !Number.isSafeInteger(input.price) ||
        !/^0x[a-f0-9]{40}$/.test(input.wallet ?? '') ||
        typeof input.requestId !== 'string'
      )) return reply(400);
      const hasCursor = Object.hasOwn(input, 'historyBefore');
      const size = { inventory: input.action==='edit'?5:2, browse:1, shelf:1, store: 1, buy: 5, miracle: 2, miracleStatus: 2, quote: hasCursor ? 2 : 1, status: 2, execute: 3 }[action];
      if (
        Object.keys(input).length !== size ||
        (hasCursor && (action !== 'quote' || typeof input.historyBefore !== 'string' || !/^[0-9]{1,18}$/.test(input.historyBefore))) ||
        (!['browse','store','inventory','shelf','quote'].includes(action) && !requestIdPattern.test(input.requestId ?? '')) ||
        (action === 'execute' && !confirmationPattern.test(input.confirmed ?? ''))
      ) return reply(400);
      if (action === 'quote') {
        const minute = Math.floor(now / 60_000);
        if (minute !== quoteMinute) {
          quoteMinute = minute;
          quoteCount = 0;
        }
        if (++quoteCount > 30) return reply(429);
      } else if (action === 'miracle') {
        // Database uniqueness arbitrates concurrent requests across replicas.
        if (!/^[a-f0-9]{64}$/.test(input.requestId)) return reply(400);
      } else if (action !== 'miracleStatus' && action !== 'inventory' && !guest) {
        if(market)key=action+':'+discordId;
        if(nextAllowed.size>500)for(const [id,time] of nextAllowed)if(time<now)nextAllowed.delete(id);
        if (active.has(key) || now < (nextAllowed.get(key) ?? 0)) return reply(429);
        active.add(key);
        reading = true;
        nextAllowed.set(key, now + 1250);
      }
      await pool.query('DELETE FROM claim_portal_nonces WHERE expires_at < NOW()');
      const nonce = await pool.query(
        'INSERT INTO claim_portal_nonces (nonce, expires_at) VALUES ($1, $2) ON CONFLICT DO NOTHING',
        [req.headers['x-claim-nonce'], new Date(Number(req.headers['x-claim-timestamp']) + skew + 1000)]
      );
      if (!nonce.rowCount) return reply(403);
      const command = market ? input : { requestId: input.requestId, confirmed: input.confirmed, historyBefore: input.historyBefore };
      const operation = action === 'quote' ? sharedQuote(discordId, command) : handlers[action](guildId, discordId, command);
      if (!operation) return reply(429);
      const result = await operation;
      if (Buffer.byteLength(JSON.stringify(result)) > maximumResponseBytes) return reply(503);
      return reply(200, result);
    } catch (error) {
      const code = typeof error?.code === 'string' && /^[A-Z0-9_]{1,32}$/.test(error.code) ? error.code : 'UNAVAILABLE';
      console.warn('Claim API operation could not finish', action, code);
      if (!res.headersSent && !res.destroyed) reply(503);
    } finally {
      if (reading) active.delete(key);
    }
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, '::', resolve);
  });
  server.on('error', () => console.error('Claim portal listener failed'));
  return server;
}

module.exports = { startClaimPortalApi, validSignature };
