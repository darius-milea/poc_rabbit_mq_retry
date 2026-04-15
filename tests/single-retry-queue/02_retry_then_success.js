'use strict';
/**
 * Scenario 02 — Retry Then Success
 * ─────────────────────────────────────────────────────────────
 * The handler fails on the first N attempts then succeeds.
 *
 * Configuration used (override via .env for speed):
 *   BASE_RETRY_DELAY_MS=3000   (3 s)
 *   RETRY_MULTIPLIER=2
 *   MAX_RETRIES=4
 *
 * Failure plan: fail on retryCount 0 and 1, succeed on retryCount 2.
 *
 * Expected behaviour:
 *   ✅ Message processed after 2 retries
 *   ✅ DLQ remains empty
 *   ✅ Total handler invocations = 3 (0, 1, 2)
 */
require('dotenv').config();

// ── Override delays so the test completes quickly ────────────
process.env.BASE_RETRY_DELAY_MS = process.env.BASE_RETRY_DELAY_MS || '3000';
process.env.RETRY_MULTIPLIER    = process.env.RETRY_MULTIPLIER    || '2';

const { setupQueues }    = require('../../src/setup/setupQueues');
const { publishMessage }  = require('../../src/publisher/publisher');
const { startConsumer }   = require('../../src/consumer/mainConsumer');
const { startDLQMonitor } = require('../../src/consumer/dlqMonitor');
const { calculateBackoffMs, formatDuration } = require('../../src/utils/retryHelper');
const logger              = require('../../src/utils/logger');

const SUCCEED_AFTER_RETRY = 2; // succeed when retryCount === 2

// Total wait: delay(1) + delay(2) + buffer
//   = 3000 + 6000 + 5000 = 14 000 ms  with BASE=3000, MULT=2
function computeTimeout() {
  let total = 5_000; // buffer
  for (let i = 1; i <= SUCCEED_AFTER_RETRY; i++) total += calculateBackoffMs(i);
  return total;
}

async function run() {
  logger.info('');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(' SCENARIO 02 — Retry Then Success                       ');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(`   Will fail on retry counts [0..${SUCCEED_AFTER_RETRY - 1}], succeed at ${SUCCEED_AFTER_RETRY}`);
  logger.info(`   Delays: ${Array.from({ length: SUCCEED_AFTER_RETRY }, (_, i) => formatDuration(calculateBackoffMs(i + 1))).join(' → ')}`);
  logger.info(`   Timeout: ${formatDuration(computeTimeout())}`);

  await setupQueues();

  const results = { invocations: 0, dlq: 0, succeededAt: null };

  const handler = async (content, { retryCount }) => {
    results.invocations++;
    if (retryCount < SUCCEED_AFTER_RETRY) {
      logger.warn(`[Scenario 02] Attempt retryCount=${retryCount} — FAILING intentionally`);
      throw new Error(`Simulated failure at retryCount=${retryCount}`);
    }
    results.succeededAt = retryCount;
    logger.info(`[Scenario 02] Attempt retryCount=${retryCount} — SUCCESS 🎉`);
  };

  const { stop: stopConsumer } = await startConsumer(handler);
  const { stop: stopDLQ }      = await startDLQMonitor(() => results.dlq++);

  await publishMessage({ scenario: '02', type: 'payment', description: 'Fails twice then succeeds' });

  const timeout = computeTimeout();
  logger.info(`[Scenario 02] Waiting up to ${formatDuration(timeout)} for retries to complete…`);
  await new Promise((resolve) => setTimeout(resolve, timeout));

  await stopConsumer();
  await stopDLQ();

  logger.info('');
  logger.info('── SCENARIO 02 RESULTS ──────────────────────────────');
  logger.info(`   Handler invocations : ${results.invocations} (expected ${SUCCEED_AFTER_RETRY + 1})`);
  logger.info(`   Succeeded at retry  : ${results.succeededAt}  (expected ${SUCCEED_AFTER_RETRY})`);
  logger.info(`   DLQ messages        : ${results.dlq}           (expected 0)`);

  const passed =
    results.invocations === SUCCEED_AFTER_RETRY + 1 &&
    results.succeededAt === SUCCEED_AFTER_RETRY &&
    results.dlq         === 0;

  if (passed) {
    logger.info('   ✅ SCENARIO 02 PASSED');
  } else {
    logger.error('   ❌ SCENARIO 02 FAILED');
  }
  logger.info('');
  process.exit(passed ? 0 : 1);
}

run().catch((err) => { logger.error(err); process.exit(1); });

