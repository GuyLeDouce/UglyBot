const test = require('node:test');
const assert = require('node:assert/strict');
const { lookupDripId, dripReply } = require('./dripLookup');
const id = 'a'.repeat(24);
const discord = '123456789012345678';
const link = { verified: true, drip_member_id: id };
const member = {
  id,
  credentials: [{ oauthProvider: 'discord', oauthAccountId: discord }],
};
const never = () => assert.fail('Unexpected upstream lookup');
test('ignore newer unverified IDs and deduplicate verified links', async () => {
  const links = [
    { verified: false, drip_member_id: 'b'.repeat(24) },
    link,
    link,
  ];
  assert.deepEqual(await lookupDripId(links, discord, never), {
    status: 'found',
    id,
  });
});
test('conflicts do not disclose either ID', async () => {
  const result = await lookupDripId(
    [link, { ...link, drip_member_id: 'b'.repeat(24) }],
    discord,
    never,
  );
  assert.equal(result.status, 'conflict');
  assert.doesNotMatch(dripReply(result), /[ab]{24}/);
});
test('exact Discord credential can resolve unsaved IDs', async () => {
  assert.equal(
    (
      await lookupDripId([], discord, async (value) => {
        assert.equal(value, discord);
        return { data: [member] };
      })
    ).id,
    id,
  );
});
test('reject partial results and wrong or missing credentials', async () => {
  for (const response of [
    null,
    { data: [member, member] },
    { data: [member], meta: { totalPages: 2 } },
    { data: [member], meta: { credentials: { access: false } } },
    { data: [{ id }] },
    {
      data: [
        {
          id,
          credentials: [{ oauthProvider: 'discord', oauthAccountId: '999' }],
        },
      ],
    },
  ]) {
    assert.equal(
      (await lookupDripId([], discord, async () => response)).id,
      undefined,
    );
  }
});
test('only a successful empty lookup suggests claiming', async () => {
  const result = await lookupDripId([], discord, async () => ({ data: [] }));
  assert.match(dripReply(result), /claim/);
  assert.doesNotMatch(dripReply({ status: 'unavailable' }), /claim/);
});
