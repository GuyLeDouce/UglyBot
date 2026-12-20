// These commands only display an ID to the requester. Never modify wallet links.
async function lookupDripId(links, discordId, search) {
  const ids = new Set();
  for (const link of links) {
    if (link.verified !== true || !link.drip_member_id?.trim()) continue;
    const id = link.drip_member_id.trim().toLowerCase();
    if (!/^[a-f0-9]{24}$/.test(id)) return { status: 'conflict' };
    ids.add(id);
  }
  if (ids.size > 1) return { status: 'conflict' };
  if (ids.size === 1) return { status: 'found', id: [...ids][0] };

  const result = await search(discordId);
  if (
    !Array.isArray(result?.data) ||
    result.meta?.credentials?.access === false
  )
    return { status: 'unavailable' };
  if ((result.meta?.totalPages ?? 1) > 1 || result.data.length > 1)
    return { status: 'conflict' };
  if (!result.data.length) return { status: 'missing' };
  const member = result.data[0];
  if (
    typeof member?.id !== 'string' ||
    !/^[a-f0-9]{24}$/i.test(member.id) ||
    !Array.isArray(member.credentials) ||
    !member.credentials.some(
      (c) =>
        c?.oauthProvider?.toLowerCase() === 'discord' &&
        c.oauthAccountId === discordId,
    )
  )
    return { status: 'unavailable' };
  return { status: 'found', id: member.id.toLowerCase() };
}

function dripReply(result) {
  switch (result.status) {
    case 'found':
      return (
        'Your DRIP ID is `' +
        result.id +
        '`\nIn UglyDex, try **Find and link my DRIP account** first. If asked, paste just the ID. Use this same Discord account.'
      );
    case 'conflict':
      return 'I couldn’t confirm one DRIP account. Please contact Squigs support privately to review your wallet links. No links were changed.';
    case 'missing':
      return 'I couldn’t find DRIP for this Discord account. If you’re new, claim your free $CHARM in <#1524077509384212583>. Then use **Refresh Verification** in <#1476967108062740622> and retry `/mydrip`.';
    default:
      return 'I couldn’t check DRIP right now. Try again later or contact Squigs support privately. No links were changed.';
  }
}
module.exports = { lookupDripId, dripReply };
