"use strict";
const opensAt = Date.parse("2027-01-01T00:00:00-05:00");
const live = (now = Date.now()) => now >= opensAt;
const url = "https://uglydex.com/marketplace";
const title = "The Malformed Marketplace has moved to UglyDex!";
function redirect() {
  return {
    embeds: [
      {
        title,
        url,
        color: 0xffbd42,
        description:
          "No more rolling the dice on which Ugly you get. 👀\n\nPick the exact Squig you want, check out its traits and spend your $CHARM right on UglyDex. You can even commission a custom 1/1 when the monthly spot is open.\n\nSign in with Discord and link your delivery wallet. We’ll open a private thread here after purchase and let you know when your Squig is sent.\n\nStay Ugly. 🫡",
      },
    ],
    components: [
      {
        type: 1,
        components: [{ type: 2, style: 5, label: "Shop on UglyDex", url }],
      },
    ],
    allowedMentions: { parse: [] },
  };
}
async function pointToShop(interaction) {
  await interaction.reply({ ...redirect(), flags: 64 });
  return true;
}
const ownPanel = (m, bot) =>
  m.author.id === bot &&
  m.embeds.some((e) => e.title === "Malformed Marketplace") &&
  m.components.some((row) =>
    row.components.some(
      (b) =>
        b.customId === "marketplace_open" ||
        b.customId?.startsWith("marketplace_buy_"),
    ),
  );
const channelId = "1523396142321242153";
async function findChannel(guild, bot) {
  const channel = await guild.channels.fetch(channelId);
  if (channel?.guildId !== guild.id || !channel.isTextBased())
    throw Error("wrong marketplace channel");
  const permissions = channel.permissionsFor(bot);
  if (
    !permissions?.has([
      "ViewChannel",
      "ReadMessageHistory",
      "SendMessages",
      "EmbedLinks",
    ])
  )
    throw Error("channel permissions missing");
  let before;
  for (let i = 0; i < 5; i++) {
    const page = await channel.messages.fetch({ limit: 100, before });
    const panel = page.find((m) => ownPanel(m, bot));
    if (panel) return { channel, panel };
    if (page.size < 100) break;
    before = page.last().id;
  }
  return { channel, panel: null };
}
async function schedule(client, guildId, pool) {
  const retry = (ms) => setTimeout(run, ms).unref();
  async function run() {
    try {
      const guild = await client.guilds.fetch(guildId);
      await pool.query(
        "CREATE TABLE IF NOT EXISTS malformed_market_launch (guild TEXT PRIMARY KEY, channel_id TEXT NOT NULL, panel_id TEXT NOT NULL, post_id TEXT, updated BOOLEAN NOT NULL DEFAULT false)",
      );
      const saved = (
        await pool.query(
          "SELECT * FROM malformed_market_launch WHERE guild=$1",
          [guildId],
        )
      ).rows[0];
      if (saved?.updated) return;
      if (!saved) {
        const { channel, panel } = await findChannel(guild, client.user.id);
        await pool.query(
          "INSERT INTO malformed_market_launch(guild,channel_id,panel_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
          [guildId, channel.id, panel?.id || "none"],
        );
        console.log(
          "MarketLaunch panel verified",
          channel.id,
          panel?.id || "none",
        );
        return retry(Math.min(86400000, Math.max(50, opensAt - Date.now())));
      }
      if (!live()) return retry(Math.min(86400000, opensAt - Date.now()));
      if (saved.channel_id !== channelId) throw Error("channel mismatch");
      const channel = await guild.channels.fetch(channelId);
      if (!saved.post_id) {
        const check = await fetch("https://uglydex.com/api/marketplace", {
          redirect: "error",
          signal: AbortSignal.timeout(12000),
        });
        if (!check.ok || !Array.isArray((await check.json()).items))
          throw Error("waiting for storefront");
        const recent = await channel.messages.fetch({ limit: 100 });
        const post =
          recent.find(
            (m) =>
              m.author.id === client.user.id &&
              m.embeds.some((e) => e.title === title && e.url === url),
          ) ||
          (await channel.send({
            ...redirect(),
            nonce: "market20270101",
            enforceNonce: true,
          }));
        await pool.query(
          "UPDATE malformed_market_launch SET post_id=$2 WHERE guild=$1",
          [guildId, post.id],
        );
        console.log("MarketLaunch posted", post.id);
      }
      const panel =
        saved.panel_id !== "none" &&
        (await channel.messages.fetch(saved.panel_id).catch((err) => {
          if (err.code !== 10008) throw err;
        }));
      if (panel && ownPanel(panel, client.user.id))
        await panel.edit(redirect());
      await pool.query(
        "UPDATE malformed_market_launch SET updated=true WHERE guild=$1",
        [guildId],
      );
      console.log("MarketLaunch complete");
    } catch (e) {
      console.warn("MarketLaunch retry", e.code || e.message?.slice(0, 140));
      retry(live() ? 60000 : 300000);
    }
  }
  await run();
}
module.exports = { live, redirect, pointToShop, schedule, ownPanel };
