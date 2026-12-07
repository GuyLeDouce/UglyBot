const { Pool } = require('pg');
const { reviewPassiveClaim, recordPaidPassiveClaim } = require('../modules/passive-claim-ledger');

async function main() {
  const [command, id, evidence, providerReference] = process.argv.slice(2);
  if (!process.env.DATABASE_URL_CLAIMS || !/^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}$/i.test(id ?? '')) {
    throw new Error('Configure the existing claims database and provide an operation UUID');
  }
  const pool = new Pool({ connectionString: process.env.DATABASE_URL_CLAIMS });
  try {
    if (command === 'inspect') {
      const { rows: [operation] } = await pool.query(
        'SELECT id, status, source, amount, accrual_cutoff, payout_destination, created_at, reviewed_at FROM passive_claim_operations WHERE id = $1', [id]);
      if (!operation) throw new Error('Operation not found');
      console.log(JSON.stringify(operation, null, 2));
      return;
    }
    if (command === 'finalize') {
      await recordPaidPassiveClaim(pool, id);
    } else {
      if (!['paid', 'failed'].includes(command) || !evidence || evidence.length > 200 || (providerReference?.length ?? 0) > 200) {
        throw new Error('Provide paid or failed with an independently verified evidence reference');
      }
      await reviewPassiveClaim(pool, { id, outcome: command, evidence, providerReference });
      if (command === 'paid') await recordPaidPassiveClaim(pool, id);
    }
    console.log('Claim record updated.');
  } finally {
    await pool.end();
  }
}
main().catch((error) => {
  console.error(error?.code ? 'Claim reconciliation database operation failed' : error.message);
  process.exitCode = 1;
});
