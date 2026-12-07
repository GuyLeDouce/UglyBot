const { createHash, createHmac, timingSafeEqual } = require('node:crypto');
const { ClaimConflict, reservePassiveClaim, transitionPassiveClaim, recordPaidPassiveClaim } = require('./passive-claim-ledger');

const confirmationWindow = 5 * 60_000;
const requestIdPattern = /^[a-zA-Z0-9_-]{16,100}$/;

function quoteFingerprint(quote, recipient, settings) {
  const nfts = quote.nftEntries.map((nft) => JSON.stringify([
    nft.chain, nft.contractAddress, nft.tokenId, nft.walletAddress, nft.unitValue,
    Number(new Date(nft.lastClaimedAt ?? 0)), Number(new Date(nft.rewardStartAt ?? 0)),
  ])).sort();
  return createHash('sha256').update(JSON.stringify([
    quote.payoutType, quote.payoutAmount, quote.claimableAmount,
    recipient, settings.drip_realm_id, settings.currency_id, nfts,
  ])).digest('hex');
}

function confirmation(guild, discord, quote, recipient, settings, secret) {
  const fingerprint = quoteFingerprint(quote, recipient, settings);
  const payload = `${new Date(quote.quotedAt).getTime()}.${fingerprint}`;
  const signature = createHmac('sha256', secret).update(`${guild}:${discord}:${payload}`).digest('hex');
  return `${payload}.${signature}`;
}

function decodeConfirmation(guild, discord, value, secret, now = Date.now()) {
  if (typeof value !== 'string' || !/^\d{13}\.[a-f0-9]{64}\.[a-f0-9]{64}$/.test(value)) return null;
  const [stamp, fingerprint, signature] = value.split('.');
  const time = Number(stamp);
  if (time > now || now - time > confirmationWindow) return null;
  const expected = createHmac('sha256', secret).update(`${guild}:${discord}:${stamp}.${fingerprint}`).digest();
  return timingSafeEqual(expected, Buffer.from(signature, 'hex')) ? { time: new Date(time), fingerprint } : null;
}

function operationView(operation) {
  return {
    id: operation.id, status: operation.status, amount: Number(operation.amount),
    nftCount: operation.nft_count, date: operation.created_at,
  };
}

function createPassiveClaimService({ pool, inputs, calculate, recipientFor, payout, readClaimStates, nftKey, postReceipt, confirmationSecret, senderId }) {
  async function resume(operation) {
    if (operation.status === 'paid') {
      await recordPaidPassiveClaim(pool, operation.id);
      return operationView({ ...operation, status: 'completed' });
    }
    return operationView(operation);
  }

  async function getAttempt(guildId, discordId, source, requestId) {
    if (!requestIdPattern.test(requestId ?? '')) return null;
    const result = await pool.query(`
      SELECT * FROM passive_claim_operations
      WHERE guild_id = $1 AND discord_id = $2 AND source = $3 AND request_id = $4
    `, [guildId, discordId, source, requestId]);
    return result.rows[0] ?? null;
  }

  return {
    async confirmation(guildId, discordId, links, settings, quote) {
      if (!confirmationSecret || quote.claimableAmount <= 0) return null;
      const recipient = await recipientFor(guildId, discordId, links, settings);
      if (!recipient) return null;
      return confirmation(guildId, discordId, quote, recipient, settings, confirmationSecret);
    },
    async status(guildId, discordId, requestId) {
      const operation = await getAttempt(guildId, discordId, 'uglydex', requestId);
      return operation ? resume(operation) : null;
    },
    async execute({ guildId, discordId, source, requestId, confirmed }) {
      if (!requestIdPattern.test(requestId ?? '')) return { status: 'invalid' };
      const existing = await getAttempt(guildId, discordId, source, requestId);
      if (existing) return resume(existing);
      const expected = source === 'uglydex' && confirmationSecret
        ? decodeConfirmation(guildId, discordId, confirmed, confirmationSecret) : null;
      if (source === 'uglydex' && !expected) return { status: 'refresh' };

      const { links, settings } = await inputs(guildId, discordId);
      if (!links.length || !settings?.drip_api_key || !settings.drip_realm_id || !settings.currency_id) {
        return { status: 'connection_required' };
      }
      const recipient = await recipientFor(guildId, discordId, links, settings);
      if (!recipient) return { status: 'connection_required' };
      const quote = await calculate(guildId, links, settings, expected?.time);
      if (quote.scoringErrors.length > 0) return { status: 'unavailable' };
      if (expected && expected.fingerprint !== quoteFingerprint(quote, recipient, settings)) return { status: 'refresh' };
      if (quote.claimableAmount <= 0) return { status: 'empty', quote };

      let reservation;
      try {
        reservation = await reservePassiveClaim(pool, {
          guildId, discordId, source, requestId, quote, readClaimStates, nftKey,
          payoutDestination: { recipient, sender: senderId(), currency: settings.currency_id, realm: settings.drip_realm_id },
        });
      } catch (error) {
        if (error instanceof ClaimConflict) return { status: 'conflict' };
        throw error;
      }
      if (!reservation.created) return resume(reservation.operation);
      const op = reservation.operation;
      const processing = await transitionPassiveClaim(pool, op.id, 'reserved', 'processing');
      if (!processing) return operationView(op);

      let result;
      try {
        result = await payout(recipient, quote.claimableAmount, settings);
      } catch {
        // A write may have reached DRIP. The durable processing state also blocks payouts
        // if this database update fails or the process exits before it can be attempted.
        const pending = await transitionPassiveClaim(pool, op.id, 'processing', 'reconciliation').catch(() => null);
        return operationView(pending || processing);
      }
      if (result.rejected) {
        const failed = await transitionPassiveClaim(pool, op.id, 'processing', 'failed');
        return operationView(failed || processing);
      }
      const paid = await transitionPassiveClaim(pool, op.id, 'processing', 'paid', result.reference);
      if (!paid) return operationView(processing);
      const done = await recordPaidPassiveClaim(pool, op.id);
      // The paid operation and accrual records are committed before Discord delivery.
      await postReceipt({ guildId, discordId, quote, operation: done }).catch(() => {});
      return operationView(done);
    },
  };
}

module.exports = { createPassiveClaimService, confirmation, decodeConfirmation };
