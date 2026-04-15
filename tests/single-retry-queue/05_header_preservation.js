'use strict';
/**
 * Scenario 05 — Custom Header Preservation
 * ─────────────────────────────────────────────────────────────
 * Verifies that custom business headers survive all retry hops
 * and arrive intact on the DLQ.
 *
 * Headers under test:
 *   x-tenant-id       : tenant-acme
 *   x-correlation-id  : <uuid>
 *   x-priority        : high
 *
 * Expected behaviour:
 *   ✅ All custom headers present at every handler invocation
 *   ✅ All custom headers present on the DLQ message
 */
require('dotenv').config();

process.env.BASE_RETRY_DELAY_MS = process.env.BASE_RETRY_DELAY_MS || '2000';
process.env.RETRY_MULTIPLIER    = '2';
process.env.MAX_RETRIES         = '2'; // fast: 3 total calls

const { randomUUID } = require('crypto');
const { setupQueues }    = require('../../src/setup/setupQueues');
const { publishMessage }  = require('../../src/publisher/publisher');
const { startConsumer }   = require('../../src/consumer/mainConsumer');
const { startDLQMonitor } = require('../../src/consumer/dlqMonitor');
const config              = require('../../src/config/rabbitmq');
const { calculateBackoffMs, formatDuration, HEADERS } = require('../../src/utils/retryHelper');
const logger              = require('../../src/utils/logger');

const CUSTOM_HEADERS = {
  'x-tenant-id':      'tenant-acme',
  'x-correlation-id': randomUUID(),
  'x-priority':       'high',
};

function computeTimeout() {
  let total = 6_000;
  for (let i = 1; i <= config.retry.maxRetries; i++) total += calculateBackoffMs(i);
  return total;
}

async function run() {
  logger.info('');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(' SCENARIO 05 — Custom Header Preservation               ');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info('   Custom headers:', CUSTOM_HEADERS);

  await setupQueues();

  const headerCheckResults = [];

  function checkHeaders(headers, label) {
    const missing = Object.keys(CUSTOM_HEADERS).filter((k) => headers[k] !== CUSTOM_HEADERS[k]);
    const ok = missing.length === 0;
    headerCheckResults.push({ label, ok, missing });
    if (ok) {
      logger.info(`[Scenario 05] ${label} — all custom headers ✅`);
    } else {
      logger.error(`[Scenario 05] ${label} — MISSING headers: ${missing.join(', ')} ❌`);
    }
    return ok;
  }

  const handler = async (content, { retryCount, headers }) => {
    checkHeaders(headers, `handler retryCount=${retryCount}`);
    throw new Error('Intentional failure — testing header propagation');
  };

  let stopDLQ;
  const dlqResolved = new Promise((resolve) => {
    startDLQMonitor((content, headers) => {
      checkHeaders(headers, 'DLQ delivery');
      resolve();
    }).then(({ stop }) => { stopDLQ = stop; });
  });

  const { stop: stopConsumer } = await startConsumer(handler);

  await publishMessage(
    { scenario: '05', type: 'notification', description: 'Header propagation test' },
    { headers: CUSTOM_HEADERS }
  );

  const timeout = computeTimeout();
  await Promise.race([
    dlqResolved,
    new Promise((resolve) => setTimeout(resolve, timeout)),
  ]);

  await stopConsumer();
  if (stopDLQ) await stopDLQ();

  logger.info('');
  logger.info('── SCENARIO 05 RESULTS ──────────────────────────────');
  headerCheckResults.forEach(({ label, ok, missing }) => {
    logger.info(`   ${ok ? '✅' : '❌'} ${label}${missing.length ? ' (missing: ' + missing.join(', ') + ')' : ''}`);
  });

  const expectedChecks = config.retry.maxRetries + 2; // handler calls + DLQ
  const allPassed =
    headerCheckResults.length >= expectedChecks &&
    headerCheckResults.every((r) => r.ok);

  if (allPassed) {
    logger.info('   ✅ SCENARIO 05 PASSED');
  } else {
    logger.error('   ❌ SCENARIO 05 FAILED');
  }
  logger.info('');
  process.exit(allPassed ? 0 : 1);
}

run().catch((err) => { logger.error(err); process.exit(1); });

