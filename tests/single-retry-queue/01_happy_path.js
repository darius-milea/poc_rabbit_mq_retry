'use strict';
/**
 * Scenario 01 — Happy Path
 * ─────────────────────────────────────────────────────────────
 * Publish a message that succeeds on the first attempt.
 *
 * Expected behaviour:
 *   ✅ Message is processed once
 *   ✅ x-retry-count stays at 0
 *   ✅ DLQ remains empty
 *   ✅ Retry queue remains empty
 */
require('dotenv').config();

const { setupQueues }   = require('../../src/setup/setupQueues');
const { publishMessage } = require('../../src/publisher/publisher');
const { startConsumer }  = require('../../src/consumer/mainConsumer');
const { startDLQMonitor } = require('../../src/consumer/dlqMonitor');
const logger             = require('../../src/utils/logger');

const TIMEOUT_MS = 10_000; // 10s — more than enough for a single successful delivery

async function run() {
  logger.info('');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(' SCENARIO 01 — Happy Path                               ');
  logger.info('═══════════════════════════════════════════════════════');

  await setupQueues();

  const results = { processed: 0, retried: 0, dlq: 0 };

  // ── Handler: always succeeds ──────────────────────────────
  const handler = async (content, { retryCount }) => {
    results.retried += retryCount;
    results.processed++;
    logger.info(`[Scenario 01] Handler invoked — retryCount=${retryCount} — SUCCESS`);
    // no throw → success
  };

  const { stop: stopConsumer } = await startConsumer(handler);
  const { stop: stopDLQ }      = await startDLQMonitor((_, headers) => {
    results.dlq++;
  });

  const messageId = await publishMessage(
    { scenario: '01', type: 'order', description: 'Happy path — should succeed immediately' }
  );

  // ── Wait & evaluate ───────────────────────────────────────
  await new Promise((resolve) => setTimeout(resolve, TIMEOUT_MS));

  await stopConsumer();
  await stopDLQ();

  logger.info('');
  logger.info('── SCENARIO 01 RESULTS ──────────────────────────────');
  logger.info(`   Messages processed : ${results.processed} (expected 1)`);
  logger.info(`   Retry attempts     : ${results.retried}  (expected 0)`);
  logger.info(`   DLQ messages       : ${results.dlq}      (expected 0)`);

  const passed =
    results.processed === 1 &&
    results.retried   === 0 &&
    results.dlq       === 0;

  if (passed) {
    logger.info('   ✅ SCENARIO 01 PASSED');
  } else {
    logger.error('   ❌ SCENARIO 01 FAILED');
  }
  logger.info('');
  process.exit(passed ? 0 : 1);
}

run().catch((err) => { logger.error(err); process.exit(1); });

