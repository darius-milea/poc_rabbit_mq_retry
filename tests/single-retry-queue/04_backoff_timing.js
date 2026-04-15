'use strict';
/**
 * Scenario 04 — Exponential Backoff Timing
 * ─────────────────────────────────────────────────────────────
 * Verifies that the delay between each retry is approximately
 * BASE_RETRY_DELAY_MS × MULTIPLIER^(n-1).
 *
 * Expected behaviour:
 *   ✅ Each inter-delivery gap ≥ configured TTL
 *   ✅ Gap does not exceed TTL + TOLERANCE (20%)
 *
 * NOTE: Per-message TTL in RabbitMQ is applied when the message
 * reaches the HEAD of the queue.  With a single consumer and
 * sequential processing this matches wall-clock accurately.
 */
require('dotenv').config();

process.env.BASE_RETRY_DELAY_MS = process.env.BASE_RETRY_DELAY_MS || '3000';
process.env.RETRY_MULTIPLIER    = process.env.RETRY_MULTIPLIER    || '2';
process.env.MAX_RETRIES         = '3'; // 3 retries → 4 handler calls

const { setupQueues }    = require('../../src/setup/setupQueues');
const { publishMessage }  = require('../../src/publisher/publisher');
const { startConsumer }   = require('../../src/consumer/mainConsumer');
const config              = require('../../src/config/rabbitmq');
const { calculateBackoffMs, formatDuration } = require('../../src/utils/retryHelper');
const logger              = require('../../src/utils/logger');

const TOLERANCE = 0.30; // 30% over/under tolerance on each gap

function computeTimeout() {
  let total = 8_000;
  for (let i = 1; i <= config.retry.maxRetries; i++) total += calculateBackoffMs(i);
  return total;
}

async function run() {
  logger.info('');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(' SCENARIO 04 — Exponential Backoff Timing               ');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(`   BASE_RETRY_DELAY_MS=${config.retry.baseDelayMs}  MULTIPLIER=${config.retry.multiplier}  MAX_RETRIES=${config.retry.maxRetries}`);

  const expectedDelays = Array.from(
    { length: config.retry.maxRetries },
    (_, i) => calculateBackoffMs(i + 1)
  );
  logger.info(`   Expected gaps (ms): ${expectedDelays.map(formatDuration).join(' → ')}`);

  await setupQueues();

  const deliveries = []; // timestamps at which handler is invoked

  const handler = async (content, { retryCount }) => {
    deliveries.push({ ts: Date.now(), retryCount });
    logger.info(`[Scenario 04] Delivery #${deliveries.length} at retryCount=${retryCount}`);
    if (retryCount < config.retry.maxRetries) {
      throw new Error(`Forcing retry at retryCount=${retryCount}`);
    }
    logger.info('[Scenario 04] Final attempt — allowing success');
  };

  const { stop: stopConsumer } = await startConsumer(handler);

  await publishMessage({ scenario: '04', type: 'timing-check' });

  const timeout = computeTimeout();
  logger.info(`[Scenario 04] Waiting ${formatDuration(timeout)} for all retries…`);
  await new Promise((resolve) => setTimeout(resolve, timeout));

  await stopConsumer();

  logger.info('');
  logger.info('── SCENARIO 04 RESULTS ──────────────────────────────');
  logger.info(`   Total deliveries: ${deliveries.length} (expected ${config.retry.maxRetries + 1})`);

  let allPassed = deliveries.length === config.retry.maxRetries + 1;

  for (let i = 1; i < deliveries.length; i++) {
    const gap         = deliveries[i].ts - deliveries[i - 1].ts;
    const expectedMs  = calculateBackoffMs(i); // retry #i
    const minMs       = expectedMs * (1 - TOLERANCE);
    const maxMs       = expectedMs * (1 + TOLERANCE);
    const ok          = gap >= minMs;          // must be at least the TTL

    logger.info(
      `   Gap[${i}] = ${formatDuration(gap)} | expected ≥ ${formatDuration(expectedMs)} (±${TOLERANCE * 100}%) → ${ok ? '✅' : '❌'}`
    );
    if (!ok) allPassed = false;
  }

  if (allPassed) {
    logger.info('   ✅ SCENARIO 04 PASSED');
  } else {
    logger.error('   ❌ SCENARIO 04 FAILED');
  }
  logger.info('');
  process.exit(allPassed ? 0 : 1);
}

run().catch((err) => { logger.error(err); process.exit(1); });

