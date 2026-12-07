# Claim Portal rollout

The read-only quote projects the existing guild reward engine and claims tables. The guarded claim path uses the same calculation for Discord and UglyDex. The admin web endpoint also binds confirmation to the amount, NFT accrual scope, payout settings and DRIP recipient.

## Configuration

| Service | Variable | Initial value or purpose |
| --- | --- | --- |
| Both | CHARM_CLAIM_PORTAL_ENABLED | 0 until the private listener is ready |
| Both | CHARM_CLAIM_SHARED_SECRET | Matching service secret, 32 characters or longer |
| Both | CHARM_CLAIM_LIVE_ENABLED | 0 until staging and production read-only verification |
| UglyBot | CHARM_CLAIM_PREVIOUS_SECRET | Optional previous secret during rotation |
| UglyBot | CHARM_CLAIM_INTERNAL_PORT | 8061, an internal port distinct from any public port |
| UglyBot | CHARM_CLAIM_PORTAL_ADMIN_DISCORD_ID | Discord ID of the configured UglyDex owner |
| Both | CHARM_CLAIM_HOLDERS_ENABLED | 0 for owner preview, 1 on both services for holder rollout |
| UglyBot | CHARM_CLAIM_GUARDED_ENGINE_ENABLED | 0 until guarded Discord cutover |
| UglyDex | CHARM_CLAIM_INTERNAL_URL | http://uglybot.railway.internal:8061 in the shared production environment |

Owner preview requires the configured owner's own Discord OAuth session and existing Discord tracking consent. When the holder switch is on, UglyDex verifies current Squigs Reloaded ownership and Discord OAuth before signing the holder's Discord identity. UglyBot uses that signed identity for the existing per-Discord quote, execution and status flows. The private listener continues to require a valid signature and unique nonce. A Work admin session cannot authorize a payout.

## Cutover and rollback

1. Review the existing claims database backup and inspect historical pending attempts and recent DRIP activity. The previous payout code could label an uncertain transfer failed, so the historical status alone does not prove rejection.
2. Run fixture checks in isolation. Verify the production sender's existing DRIP transfer contract and compare sanitized actual legacy receipts to the strict result shape before turning on the guarded engine.
3. Deploy with the guarded engine and live payouts disabled. Verify private quote parity for the owner and direct route access with a non-admin.
4. Drain the old bot process before enabling guarded claims, then confirm only the new guarded version can handle Discord claims. The old implementation does not check reservation rows.
5. After the guarded Discord path is verified, enable live web claims on both services and have the owner deliberately submit their own claim.
6. For a holder launch, first enable the holder switch on UglyBot, then UglyDex. To return to owner preview, disable the holder switch on UglyDex and then UglyBot. To pause all web payouts, disable both web live flags. Keep the guarded Discord version active and retain the claims tables. Do not restore an unguarded handler while any guarded operation may exist or any provider outcome remains uncertain.

The bot applies additive claims schema when the guarded engine is enabled. Historic untracked claim sources remain null.

## Recovery

Use the existing restricted UglyBot shell and existing database connection. Never reconcile from a generic balance difference or a timeout alone.

- Inspect a reservation with `node scripts/reconcilePassiveClaim.js inspect OPERATION_UUID`.
- Compare the stored destination, time, and amount with independent DRIP records. If DRIP cannot independently establish the outcome, keep the reservation.
- For independently confirmed settlement, run `node scripts/reconcilePassiveClaim.js paid OPERATION_UUID AUDIT_EVIDENCE_REF PROVIDER_TRANSACTION_ID`.
- For an independently confirmed rejection, run `node scripts/reconcilePassiveClaim.js failed OPERATION_UUID AUDIT_EVIDENCE_REF`.
- A reservation still in reserved state after five minutes can be released with the failed command and an audit reference. A successful release fences the old worker out before its provider write.
- Finalize a durably confirmed payout after a record failure with `node scripts/reconcilePassiveClaim.js finalize OPERATION_UUID`.

These commands never call DRIP or initiate a transfer. A receipt notification failure does not reverse a payout or re-open the NFT interval. Staff can use the claim operation and Discord receipt references to reconcile notification issues.

## Checks

Run `node scripts/testClaimPortalApi.js`. For the PostgreSQL concurrency fixture, provide the installed embedded-postgres module path using `CLAIM_TEST_EMBEDDED_POSTGRES` and run `node scripts/testPassiveClaimLedger.js`. Both fixtures use synthetic identities and no live provider credentials.
