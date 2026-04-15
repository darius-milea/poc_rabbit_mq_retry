'use strict';
/**
 * [Multi-retry-queue] Scenario 02 — Retry Then Success
 * ─────────────────────────────────────────────────────────────
 * Handler fails on retryCount 0 and 1, succeeds on retryCount 2.
 * Each failure is routed to retry_queue_N with a fixed queue-level TTL.
 *
 * Expected behaviour:
 *   ✅ Message processed after 2 retries
 *   ✅ DLQ remains empty
 *   ✅ Total handler invocations = 3
 */
require('dotenv').config();

process.env.BASE_RETRY_DELAY_MS = process.env.BASE_RETRY_DELAY_MS || '3000';
process.env.RETRY_MULTIPLIER    = process.env.RETRY_MULTIPLIER    || '2';

const { setupQueuesMulti }   = require('../../src/setup/setupQueuesMulti');
const { publishMessage }      = require('../../src/publisher/publisher');
const { startConsumerMulti }  = require('../../src/consumer/mainConsumerMulti');
const { startDLQMonitor }     = require('../../src/consumer/dlqMonitor');
const { calculateBackoffMs, formatDuration } = require('../../src/utils/retryHelper');
const logger                  = require('../../src/utils/logger');

const SUCCEED_AFTER_RETRY = 2;

function computeTimeout() {
  let total = 5_000;
  for (let i = 1; i <= SUCCEED_AFTER_RETRY; i++) total += calculateBackoffMs(i);
  return total;
}

async function run() {
  logger.info('');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(' [MULTI] SCENARIO 02 — Retry Then Success               ');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(`   Will fail on retry counts [0..${SUCCEED_AFTER_RETRY - 1}], succeed at ${SUCCEED_AFTER_RETRY}`);
  logger.info(`   Queue-level TTLs: ${Array.from({ length: SUCCEED_AFTER_RETRY }, (_, i) => formatDuration(calculateBackoffMs(i + 1))).join(' → ')}`);
  logger.info(`   Timeout: ${formatDuration(computeTimeout())}`);

  await setupQueuesMulti();

  const results = { invocations: 0, dlq: 0, succeededAt: null };

  const handler = async (content, { retryCount }) => {
    results.invocations++;
    if (retryCount < SUCCEED_AFTER_RETRY) {
      logger.warn(`[Scenario M02] Attempt retryCount=${retryCount} — FAILING intentionally`);
      throw new Error(`Simulated failure at retryCount=${retryCount}`);
    }
    results.succeededAt = retryCount;
    logger.info(`[Scenario M02] Attempt retryCount=${retryCount} — SUCCESS 🎉`);
  };

  const { stop: stopConsumer } = await startConsumerMulti(handler);
  const { stop: stopDLQ }      = await startDLQMonitor(() => results.dlq++);

  await publishMessage({ scenario: 'M02', type: 'payment', description: 'Multi-queue: fails twice then succeeds' });

  const timeout = computeTimeout();
  logger.info(`[Scenario M02] Waiting up to ${formatDuration(timeout)} for retries to complete…`);
  await new Promise((resolve) => setTimeout(resolve, timeout));

  await stopConsumer();
  await stopDLQ();

  logger.info('');
  logger.info('── [MULTI] SCENARIO 02 RESULTS ──────────────────────');
  logger.info(`   Handler invocations : ${results.invocations} (expected ${SUCCEED_AFTER_RETRY + 1})`);
  logger.info(`   Succeeded at retry  : ${results.succeededAt}  (expected ${SUCCEED_AFTER_RETRY})`);
  logger.info(`   DLQ messages        : ${results.dlq}           (expected 0)`);

  const passed = results.invocations === SUCCEED_AFTER_RETRY + 1 && results.succeededAt === SUCCEED_AFTER_RETRY && results.dlq === 0;
  logger.info(`   ${passed ? '✅ SCENARIO M02 PASSED' : '❌ SCENARIO M02 FAILED'}`);
  logger.info('');
  process.exit(passed ? 0 : 1);
}

run().catch((err) => { logger.error(err); process.exit(1); });

