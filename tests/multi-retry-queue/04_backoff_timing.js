'use strict';
/**
 * [Multi-retry-queue] Scenario 04 — Backoff Timing
 * ─────────────────────────────────────────────────────────────
 * Verifies that the wall-clock gap between each delivery is at least
 * the queue-level TTL for that retry level.
 *
 * Key difference vs single-queue: the TTL is set on the QUEUE, not the
 * message.  Because there is no head-of-line blocking (all messages in
 * retry_queue_N share the same TTL), timing is more predictable in a
 * high-throughput system.  In a single-message test the timing behaviour
 * is identical to the single-queue strategy.
 *
 * Expected behaviour:
 *   ✅ 4 deliveries (initial + 3 retries)
 *   ✅ Each gap ≥ queue-level TTL for that level
 */
require('dotenv').config();

process.env.BASE_RETRY_DELAY_MS = process.env.BASE_RETRY_DELAY_MS || '3000';
process.env.RETRY_MULTIPLIER    = process.env.RETRY_MULTIPLIER    || '2';
process.env.MAX_RETRIES         = '3';

const { setupQueuesMulti }   = require('../../src/setup/setupQueuesMulti');
const { publishMessage }      = require('../../src/publisher/publisher');
const { startConsumerMulti }  = require('../../src/consumer/mainConsumerMulti');
const config                  = require('../../src/config/rabbitmq');
const { calculateBackoffMs, formatDuration } = require('../../src/utils/retryHelper');
const logger                  = require('../../src/utils/logger');

const TOLERANCE = 0.30;

function computeTimeout() {
  let total = 8_000;
  for (let i = 1; i <= config.retry.maxRetries; i++) total += calculateBackoffMs(i);
  return total;
}

async function run() {
  logger.info('');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(' [MULTI] SCENARIO 04 — Backoff Timing                   ');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(`   BASE_RETRY_DELAY_MS=${config.retry.baseDelayMs}  MULTIPLIER=${config.retry.multiplier}  MAX_RETRIES=${config.retry.maxRetries}`);
  logger.info(`   Queue-level TTLs: ${Array.from({ length: config.retry.maxRetries }, (_, i) => formatDuration(calculateBackoffMs(i + 1))).join(' → ')}`);

  await setupQueuesMulti();

  const deliveries = [];

  const handler = async (content, { retryCount }) => {
    deliveries.push({ ts: Date.now(), retryCount });
    logger.info(`[Scenario M04] Delivery #${deliveries.length} retryCount=${retryCount}`);
    if (retryCount < config.retry.maxRetries) {
      throw new Error(`Forcing retry at retryCount=${retryCount}`);
    }
    logger.info('[Scenario M04] Final attempt — allowing success');
  };

  const { stop: stopConsumer } = await startConsumerMulti(handler);

  await publishMessage({ scenario: 'M04', type: 'timing-check-multi' });

  const timeout = computeTimeout();
  logger.info(`[Scenario M04] Waiting ${formatDuration(timeout)} for all retries…`);
  await new Promise((resolve) => setTimeout(resolve, timeout));

  await stopConsumer();

  logger.info('');
  logger.info('── [MULTI] SCENARIO 04 RESULTS ──────────────────────');
  logger.info(`   Total deliveries: ${deliveries.length} (expected ${config.retry.maxRetries + 1})`);

  let allPassed = deliveries.length === config.retry.maxRetries + 1;

  for (let i = 1; i < deliveries.length; i++) {
    const gap        = deliveries[i].ts - deliveries[i - 1].ts;
    const expectedMs = calculateBackoffMs(i);
    const ok         = gap >= expectedMs * (1 - TOLERANCE);
    logger.info(
      `   Gap[${i}] = ${formatDuration(gap)} | expected ≥ ${formatDuration(expectedMs)} (±${TOLERANCE * 100}%) → ${ok ? '✅' : '❌'}`
    );
    if (!ok) allPassed = false;
  }

  logger.info(`   ${allPassed ? '✅ SCENARIO M04 PASSED' : '❌ SCENARIO M04 FAILED'}`);
  logger.info('');
  process.exit(allPassed ? 0 : 1);
}

run().catch((err) => { logger.error(err); process.exit(1); });

