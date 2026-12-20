const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
// Load the actual functions without starting Discord or connecting to Postgres.
const source = fs.readFileSync(require.resolve('./index.js'), 'utf8');
function method(name) {
  const start = source.indexOf('async function ' + name + '(');
  assert.ok(start >= 0);
  return source.slice(start, source.indexOf('\n}', start) + 2);
}
function fixture(discord, wallet, bootstrap = assert.fail) {
  const context = {
    searchDripMembers: async (_, type) =>
      type === 'discord' ? discord : wallet,
    bootstrapDripCredentialVerification: bootstrap,
  };
  vm.runInNewContext(
    method('verifyWalletViaDrip') +
      '\n' +
      method('verifyOrBootstrapWalletViaDrip'),
    context,
  );
  return (options = {}) =>
    context.verifyOrBootstrapWalletViaDrip(
      'realm',
      'discord',
      'wallet',
      { drip_api_key: 'test' },
      options,
    );
}
const a = { id: 'a'.repeat(24) },
  b = { id: 'b'.repeat(24) };
test('verified wallet and Discord must resolve to the same member', async () => {
  assert.equal((await fixture([a], [a])()).dripMemberId, a.id);
  for (const args of [
    [[a], [b]],
    [[a, b], [a]],
    [[a], [a, b]],
  ]) {
    const result = await fixture(...args)();
    assert.equal(result.conflict, true);
    assert.equal(result.verified, false);
    assert.equal(result.dripMemberId, null);
  }
});
test('one-sided lookup never replaces existing verification with another ID', async () => {
  const result = await fixture(
    [b],
    [],
  )({ existingVerified: true, existingDripMemberId: a.id });
  assert.equal(result.dripMemberId, a.id);
});
test('bootstrap retries ownership lookup before binding', async () => {
  const wallet = [];
  const result = await fixture([a], wallet, async () => {
    wallet.push(a);
    return { ok: true };
  })();
  assert.equal(result.dripMemberId, a.id);
  const pending = await fixture([a], [], async () => ({ ok: true }))();
  assert.equal(pending.dripMemberId, null);
});
