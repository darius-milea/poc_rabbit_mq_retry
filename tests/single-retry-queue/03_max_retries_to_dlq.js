'use strict';
/**
 * Scenario 03 — Max Retries → DLQ
 * ─────────────────────────────────────────────────────────────
 * The handler always throws.  After exactly MAX_RETRIES attempts
 * the message must appear in the dead_letter_queue.
 *
 * Expected behaviour:
 *   ✅ Handler called MAX_RETRIES + 1 times (initial + retries)
 *   ✅ Message ends up in DLQ
 *   ✅ DLQ headers carry correct x-retry-count and x-fail-reason
 */
require('dotenv').config();

process.env.BASE_RETRY_DELAY_MS = process.env.BASE_RETRY_DELAY_MS || '2000';
process.env.RETRY_MULTIPLIER    = process.env.RETRY_MULTIPLIER    || '2';
// Override MAX_RETRIES to 3 for a fast test (total 4 handler calls)
process.env.MAX_RETRIES         = process.env.MAX_RETRIES         || '3';

const { setupQueues }    = require('../../src/setup/setupQueues');
const { publishMessage }  = require('../../src/publisher/publisher');
const { startConsumer }   = require('../../src/consumer/mainConsumer');
const { startDLQMonitor } = require('../../src/consumer/dlqMonitor');
const config              = require('../../src/config/rabbitmq');
const { calculateBackoffMs, formatDuration, HEADERS } = require('../../src/utils/retryHelper');
const logger              = require('../../src/utils/logger');

function computeTimeout() {
  let total = 8_000; // buffer
  for (let i = 1; i <= config.retry.maxRetries; i++) total += calculateBackoffMs(i);
  return total;
}

async function run() {
  logger.info('');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(' SCENARIO 03 — Max Retries → DLQ                       ');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(`   MAX_RETRIES=${config.retry.maxRetries}`);
  logger.info(`   Total expected handler calls: ${config.retry.maxRetries + 1}`);

  const delays = Array.from({ length: config.retry.maxRetries }, (_, i) =>
    formatDuration(calculateBackoffMs(i + 1))
  ).join(' → ');
  logger.info(`   Backoff delays: ${delays}`);
  logger.info(`   Timeout: ${formatDuration(computeTimeout())}`);

  await setupQueues();

  const results = { invocations: 0, dlqMessages: [], lastDLQHeaders: null };

  const handler = async (content, { retryCount }) => {
    results.invocations++;
    logger.warn(`[Scenario 03] Invocation #${results.invocations} retryCount=${retryCount} — ALWAYS FAILING`);
    throw new Error('Permanent failure — service unavailable');
  };

  // Start DLQ monitor and keep stop handle
  let stopDLQ;
  const dlqPromise = new Promise((resolve) => {
    startDLQMonitor((content, headers) => {
      results.dlqMessages.push({ content, headers });
      results.lastDLQHeaders = headers;
      resolve();
    }).then(({ stop }) => { stopDLQ = stop; });
  });

  const { stop: stopConsumer } = await startConsumer(handler);

  await publishMessage({
    scenario: '03',
    type:     'invoice',
    description: 'Always fails — should exhaust retries and land in DLQ',
  });

  const timeout = computeTimeout();
  logger.info(`[Scenario 03] Waiting up to ${formatDuration(timeout)} for DLQ delivery…`);

  // Race: DLQ message arrives OR timeout
  await Promise.race([
    dlqPromise,
    new Promise((resolve) => setTimeout(resolve, timeout)),
  ]);

  await stopConsumer();
  if (stopDLQ) await stopDLQ();

  logger.info('');
  logger.info('── SCENARIO 03 RESULTS ──────────────────────────────');
  logger.info(`   Handler invocations : ${results.invocations} (expected ${config.retry.maxRetries + 1})`);
  logger.info(`   DLQ messages        : ${results.dlqMessages.length} (expected 1)`);
  if (results.lastDLQHeaders) {
    logger.info(`   DLQ x-retry-count  : ${results.lastDLQHeaders[HEADERS.RETRY_COUNT]} (expected ${config.retry.maxRetries})`);
    logger.info(`   DLQ x-fail-reason  : ${results.lastDLQHeaders[HEADERS.FAIL_REASON]}`);
    logger.info(`   DLQ x-dlq-reason   : ${results.lastDLQHeaders['x-dlq-reason']}`);
  }

  const passed =
    results.invocations        === config.retry.maxRetries + 1 &&
    results.dlqMessages.length === 1 &&
    results.lastDLQHeaders?.[HEADERS.RETRY_COUNT] === config.retry.maxRetries;

  if (passed) {
    logger.info('   ✅ SCENARIO 03 PASSED');
  } else {
    logger.error('   ❌ SCENARIO 03 FAILED');
  }
  logger.info('');
  process.exit(passed ? 0 : 1);
}

run().catch((err) => { logger.error(err); process.exit(1); });

