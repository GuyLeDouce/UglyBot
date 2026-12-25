'use strict';

module.exports = function christmasTransfer({search, accountFor, senderFor, botId, transfer}) {
  async function balance(settings, id, discord) {
    // Realm member search includes currency balances, unlike the member detail route.
    const realm = settings.drip_realm_id;
    let members = await search(realm, 'discord', discord, settings);
    if (!members.length) {
      const account = await accountFor(discord, settings);
      if (!account) return null;
      members = await search(realm, 'drip-id', account, settings);
    }
    if (members.length !== 1 || String(members[0].id) !== id) return null;
    const matches = (members[0].balances || []).filter(
      b => String(b.currencyId ?? b.realmPointId) === String(settings.currency_id));
    if (matches.length !== 1) return null;
    const value = matches[0].balance;
    if (typeof value !== 'number' && !(typeof value === 'string' && value.trim())) return null;
    return Number.isFinite(Number(value)) ? Number(value) : null;
  }

  async function payout(recipientId, amount, settings) {
    const sender = senderFor();
    if (!sender || sender === botId || sender === recipientId || amount !== 5000 ||
        !settings.currency_id || !settings.drip_realm_id || !recipientId) {
      console.warn('Christmas gift: invalid transfer configuration');
      return { rejected: true };
    }
    const realm = encodeURIComponent(settings.drip_realm_id);
    const url = `https://api.drip.re/api/v1/realms/${realm}/members/${encodeURIComponent(sender)}/transfer`;
    const response = await transfer(url, settings,
      {amount, recipientId, currencyId: String(settings.currency_id)},
      {timeout: 15000, size: 65536, redirect: 'error'});
    response.body?.destroy?.();
    if ([400,401,403,404,422,429].includes(response.status)) {
      console.warn('Christmas gift: transfer refused', response.status);
      return { rejected: true };
    }
    // No receipt required. Even an ambiguous response must go to balance checks.
    return {};
  }
  return { balance, payout };
};
