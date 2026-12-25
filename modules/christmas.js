const deadline = Date.parse('2027-01-01T13:23:27Z');
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

module.exports = function gifts({ pool, enabled, inputs, recipientFor, balance, payout, sleep = wait }) {
  async function read(settings, id, discord) {
    let timer;
    try {
      const value = await Promise.race([
        balance(settings, id, discord),
        new Promise(resolve => { timer = setTimeout(() => resolve(null), 10000); }),
      ]);
      return Number.isFinite(value) ? value : null;
    } catch { return null; }
    finally { clearTimeout(timer); }
  }

  async function confirm(row, settings, delays) {
    for (const delay of delays) {
      if (delay) await sleep(delay);
      const after = await read(settings, row.recipient, row.discord);
      if (after === null) break;
      if (Math.abs(after - row.balance_before - 5000) < 0.000001) {
        const updated = await pool.query('UPDATE christmas_miracle_2026 SET paid_at=now(), balance_after=$2 WHERE collector=$1 AND paid_at IS NULL',
          [row.collector, after]);
        if (updated?.rowCount) console.info('Christmas gift: 5000 increase confirmed');
        return { before: row.balance_before, after };
      }
    }
    return 'pending';
  }

  async function miracleStatus(guild, discord, { requestId }, recipient = null) {
    if (Date.now() >= deadline) return 'expired';
    const { rows } = await pool.query(
      'SELECT * FROM christmas_miracle_2026 WHERE collector=$1 OR discord=$2 OR recipient=$3',
      [requestId, discord, recipient]);
    if (!rows.length) return 'ready';
    if (rows.some(row => row.paid_at)) return 'paid';
    // Never resend an uncertain transfer, including pre-migration attempts.
    const row = rows.find(r => r.collector === requestId && r.discord === discord);
    if (row?.attempted && Number.isFinite(row.balance_before)) {
      const { settings } = await inputs(guild, discord);
      if (row.realm === String(settings.drip_realm_id) && row.currency === String(settings.currency_id)) {
        const result = await confirm(row, settings, [0]);
        if (result !== 'pending') return 'paid';
      }
    }
    return 'pending';
  }

  async function miracle(guild, discord, input) {
    if (!enabled) return 'retry';
    const status = await miracleStatus(guild, discord, input);
    if (status !== 'ready') return status;
    const { links, settings } = await inputs(guild, discord);
    const recipient = await recipientFor(guild, discord, links, settings);
    if (!recipient) return 'connect';
    const before = await read(settings, recipient, discord);
    if (before === null) {
      console.warn('Christmas gift: starting balance unavailable');
      return 'retry';
    }
    const key = input.requestId;
    const { rows } = await pool.query(
      `INSERT INTO christmas_miracle_2026 (collector,discord,recipient,balance_before,realm,currency)
       SELECT $1,$2,$3,$4,$5,$6 WHERE clock_timestamp() < $7::timestamptz
       ON CONFLICT DO NOTHING RETURNING *`,
      [key, discord, recipient, before, settings.drip_realm_id, settings.currency_id, new Date(deadline)]);
    if (!rows.length) return miracleStatus(guild, discord, input, recipient);
    if (Date.now() >= deadline) return 'expired';
    let result;
    try { result = await payout(recipient, 5000, settings); }
    catch { console.warn('Christmas gift: checking uncertain transfer by balance'); }
    if (result?.rejected) {
      // The transfer adapter returns rejected only for preflight or explicit refusal.
      await pool.query('DELETE FROM christmas_miracle_2026 WHERE collector=$1 AND NOT attempted AND paid_at IS NULL', [key]);
      return 'retry';
    }
    await pool.query('UPDATE christmas_miracle_2026 SET attempted=true, receipt=$2 WHERE collector=$1',
      [key, result?.reference ?? null]);
    return confirm(rows[0], settings, [0, 1000, 2500]);
  }
  return { miracle, miracleStatus };
};
