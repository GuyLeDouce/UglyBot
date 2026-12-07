const { randomUUID } = require('node:crypto');

class ClaimConflict extends Error {}

async function ensurePassiveClaimLedger(pool) {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS passive_claim_operations (
      id UUID PRIMARY KEY,
      guild_id TEXT NOT NULL,
      discord_id TEXT NOT NULL,
      source TEXT NOT NULL CHECK (source IN ('discord', 'uglydex')),
      request_id TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('reserved', 'processing', 'reconciliation', 'paid', 'completed', 'failed')),
      amount NUMERIC NOT NULL CHECK (amount > 0),
      nft_count INTEGER NOT NULL CHECK (nft_count > 0),
      accrual_cutoff TIMESTAMPTZ NOT NULL,
      provider_reference TEXT,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      UNIQUE (guild_id, discord_id, source, request_id)
    );
    ALTER TABLE passive_claim_operations ADD COLUMN IF NOT EXISTS payout_destination JSONB;
    ALTER TABLE passive_claim_operations ADD COLUMN IF NOT EXISTS reviewed_at TIMESTAMPTZ;
    ALTER TABLE passive_claim_operations ADD COLUMN IF NOT EXISTS review_evidence TEXT;
    CREATE UNIQUE INDEX IF NOT EXISTS passive_claim_provider_reference
      ON passive_claim_operations (provider_reference) WHERE provider_reference IS NOT NULL;
    CREATE TABLE IF NOT EXISTS passive_claim_reservations (
      guild_id TEXT NOT NULL,
      chain TEXT NOT NULL,
      contract_address TEXT NOT NULL,
      token_id TEXT NOT NULL,
      operation_id UUID NOT NULL REFERENCES passive_claim_operations(id),
      PRIMARY KEY (guild_id, chain, contract_address, token_id)
    );
    CREATE INDEX IF NOT EXISTS passive_claim_reservations_operation
      ON passive_claim_reservations(operation_id);
    ALTER TABLE claim_events ADD COLUMN IF NOT EXISTS passive_operation_id UUID;
    ALTER TABLE claim_events ADD COLUMN IF NOT EXISTS source TEXT;
    CREATE UNIQUE INDEX IF NOT EXISTS claim_events_passive_operation
      ON claim_events(passive_operation_id);
  `);
}

async function transaction(pool, command) {
  const client = await pool.connect();
  let discard = false;
  try {
    await client.query('BEGIN');
    await client.query("SET LOCAL lock_timeout = '5s'");
    await client.query("SET LOCAL statement_timeout = '15s'");
    const result = await command(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    try { await client.query('ROLLBACK'); } catch { discard = true; }
    throw error;
  } finally {
    client.release(discard);
  }
}

async function reservePassiveClaim(pool, { guildId, discordId, source, requestId, quote, readClaimStates, nftKey, payoutDestination = null }) {
  return transaction(pool, async (client) => {
    const id = randomUUID();
    const inserted = await client.query(`
      INSERT INTO passive_claim_operations
        (id, guild_id, discord_id, source, request_id, status, amount, nft_count, accrual_cutoff, payout_destination)
      VALUES ($1, $2, $3, $4, $5, 'reserved', $6, $7, $8, $9)
      ON CONFLICT (guild_id, discord_id, source, request_id) DO NOTHING
      RETURNING *
    `, [id, guildId, discordId, source, requestId, quote.claimableAmount, quote.totalNfts, quote.quotedAt, payoutDestination]);
    if (!inserted.rowCount) {
      const existing = await client.query(`
        SELECT * FROM passive_claim_operations
        WHERE guild_id = $1 AND discord_id = $2 AND source = $3 AND request_id = $4
      `, [guildId, discordId, source, requestId]);
      return { created: false, operation: existing.rows[0] };
    }

    const entries = quote.nftEntries;
    const data = entries.map((entry) => ({
      chain: entry.chain, contract_address: entry.contractAddress, token_id: entry.tokenId,
      wallet_address: entry.walletAddress, unit_value: entry.unitValue, claimable_amount: entry.claimableAmount,
    }));
    const payload = JSON.stringify(data);
    const held = await client.query(`
      INSERT INTO passive_claim_reservations
        (guild_id, chain, contract_address, token_id, operation_id)
      SELECT $1, nft.chain, nft.contract_address, nft.token_id, $2
      FROM jsonb_to_recordset($3::jsonb) AS nft(chain text, contract_address text, token_id text)
      ORDER BY nft.chain, nft.contract_address, nft.token_id
      ON CONFLICT DO NOTHING
    `, [guildId, id, payload]);
    if (held.rowCount !== entries.length) throw new ClaimConflict('NFT rewards already reserved');

    // Historic attempts created before durable reservations may have uncertain outcomes.
    const legacy = await client.query(`
      SELECT 1
      FROM passive_claim_reservations r
      JOIN claim_attempt_nfts a USING (guild_id, chain, contract_address, token_id)
      WHERE r.operation_id = $1 AND a.status = 'pending'
      LIMIT 1
    `, [id]);
    if (legacy.rowCount) throw new ClaimConflict('Historic NFT claim needs review');
    const states = await readClaimStates(guildId, entries, client);
    for (const entry of entries) {
      const current = states.get(nftKey(entry.chain, entry.contractAddress, entry.tokenId));
      if (Number(new Date(current?.last_claimed_at ?? 0)) !== Number(new Date(entry.lastClaimedAt ?? 0))) {
        throw new ClaimConflict('NFT accrual changed before reservation');
      }
    }

    await client.query(`
      INSERT INTO claim_attempt_nfts (
        claim_attempt_id, guild_id, discord_id, chain, contract_address, token_id,
        wallet_address, payout_type, unit_value, payout_amount, claimable_amount, status
      )
      SELECT $1, $2, $3, nft.chain, nft.contract_address, nft.token_id,
        nft.wallet_address, $4, nft.unit_value, $5, nft.claimable_amount, 'reserved_v2'
      FROM jsonb_to_recordset($6::jsonb) AS nft(
        chain text, contract_address text, token_id text, wallet_address text,
        unit_value numeric, claimable_amount numeric
      )
    `, [id, guildId, discordId, quote.payoutType, quote.payoutAmount, payload]);
    return { created: true, operation: inserted.rows[0] };
  });
}

async function transitionPassiveClaim(pool, id, from, to, reference = null) {
  if (!['reserved:processing', 'reserved:failed', 'processing:reconciliation', 'processing:paid', 'processing:failed', 'reconciliation:paid', 'reconciliation:failed'].includes(`${from}:${to}`)) {
    throw new Error('Invalid passive claim transition');
  }
  return transaction(pool, async (client) => {
    const changed = await client.query(`
      UPDATE passive_claim_operations
      SET status = $3, provider_reference = COALESCE($4, provider_reference), updated_at = NOW()
      WHERE id = $1 AND status = $2 RETURNING *
    `, [id, from, to, reference]);
    if (to === 'failed' && changed.rowCount) {
      await client.query("UPDATE claim_attempt_nfts SET status = 'failed' WHERE claim_attempt_id = $1", [id]);
      await client.query('DELETE FROM passive_claim_reservations WHERE operation_id = $1', [id]);
    }
    return changed.rows[0] ?? null;
  });
}

async function recordPaidPassiveClaim(pool, id) {
  return transaction(pool, async (client) => {
    const { rows: [operation] } = await client.query(
      'SELECT * FROM passive_claim_operations WHERE id = $1 FOR UPDATE', [id]);
    if (operation?.status === 'completed') return operation;
    if (operation?.status !== 'paid') throw new Error('Passive claim lacks payout confirmation');
    await client.query(`
      INSERT INTO nft_claims
        (guild_id, chain, contract_address, token_id, last_claimed_at, last_seen_owner_wallet,
         last_seen_discord_id, last_payout_type, last_unit_value, last_payout_amount)
      SELECT guild_id, chain, contract_address, token_id, $2, wallet_address,
        discord_id, payout_type, unit_value, payout_amount
      FROM claim_attempt_nfts WHERE claim_attempt_id = $1
      ON CONFLICT (guild_id, chain, contract_address, token_id) DO UPDATE SET
        last_claimed_at = GREATEST(nft_claims.last_claimed_at, EXCLUDED.last_claimed_at),
        last_seen_owner_wallet = EXCLUDED.last_seen_owner_wallet,
        last_seen_discord_id = EXCLUDED.last_seen_discord_id,
        last_payout_type = EXCLUDED.last_payout_type,
        last_unit_value = EXCLUDED.last_unit_value,
        last_payout_amount = EXCLUDED.last_payout_amount,
        updated_at = NOW()
    `, [id, operation.accrual_cutoff]);
    await client.query(`
      INSERT INTO claim_events
        (guild_id, discord_id, amount, nft_count, payout_type, wallet_addresses, source, passive_operation_id)
      SELECT $2, $3, $4, $5, MIN(payout_type),
        COALESCE(STRING_AGG(DISTINCT wallet_address, ','), ''), $6, $1::uuid
      FROM claim_attempt_nfts WHERE claim_attempt_id = $1::text
      ON CONFLICT (passive_operation_id) DO NOTHING
    `, [id, operation.guild_id, operation.discord_id, operation.amount, operation.nft_count, operation.source]);
    await client.query(`
      UPDATE claim_attempt_nfts SET status = 'recorded',
        transfer_succeeded_at = $2, recorded_at = NOW()
      WHERE claim_attempt_id = $1
    `, [id, operation.accrual_cutoff]);
    await client.query('DELETE FROM passive_claim_reservations WHERE operation_id = $1', [id]);
    const result = await client.query(`
      UPDATE passive_claim_operations SET status = 'completed', updated_at = NOW()
      WHERE id = $1 RETURNING *
    `, [id]);
    return result.rows[0];
  });
}

async function reviewPassiveClaim(pool, { id, outcome, evidence, providerReference }) {
  if (!['paid', 'failed'].includes(outcome) || !evidence || (outcome === 'paid' && !providerReference)) {
    throw new Error('Provider evidence is required');
  }
  return transaction(pool, async (client) => {
    const { rows: [operation] } = await client.query(`
      UPDATE passive_claim_operations
      SET status = $2, provider_reference = $3, review_evidence = $4, reviewed_at = NOW(), updated_at = NOW()
      WHERE id = $1 AND (
        status = 'reconciliation' OR
        (status = 'processing' AND updated_at < NOW() - INTERVAL '5 minutes') OR
        (status = 'reserved' AND $2 = 'failed' AND updated_at < NOW() - INTERVAL '5 minutes')
      )
      RETURNING id
    `, [id, outcome, outcome === 'paid' ? providerReference : null, evidence]);
    if (!operation) throw new Error('Operation is not awaiting review');
    if (outcome === 'failed') {
      await client.query("UPDATE claim_attempt_nfts SET status = 'failed' WHERE claim_attempt_id = $1", [id]);
      await client.query('DELETE FROM passive_claim_reservations WHERE operation_id = $1', [id]);
    }
    return operation;
  });
}

module.exports = {
  ClaimConflict, ensurePassiveClaimLedger, reservePassiveClaim,
  transitionPassiveClaim, recordPaidPassiveClaim, reviewPassiveClaim,
};
