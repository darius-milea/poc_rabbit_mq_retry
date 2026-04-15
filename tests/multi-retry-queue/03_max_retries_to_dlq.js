'use strict';
/**
 * [Multi-retry-queue] Scenario 03 — Max Retries → DLQ
 * ─────────────────────────────────────────────────────────────
 * Handler always throws.  After MAX_RETRIES the message ends up in DLQ.
 * Each retry hop passes through a dedicated retry_queue_N with a fixed TTL.
 *
 * Expected behaviour:
 *   ✅ Handler called MAX_RETRIES + 1 times
 *   ✅ Message ends up in DLQ with x-retry-strategy=multi-queue
 *   ✅ DLQ headers carry correct x-retry-count and x-fail-reason
 */
require('dotenv').config();

process.env.BASE_RETRY_DELAY_MS = process.env.BASE_RETRY_DELAY_MS || '2000';
process.env.RETRY_MULTIPLIER    = process.env.RETRY_MULTIPLIER    || '2';
process.env.MAX_RETRIES         = process.env.MAX_RETRIES         || '3';

const { setupQueuesMulti }   = require('../../src/setup/setupQueuesMulti');
const { publishMessage }      = require('../../src/publisher/publisher');
const { startConsumerMulti }  = require('../../src/consumer/mainConsumerMulti');
const { startDLQMonitor }     = require('../../src/consumer/dlqMonitor');
const config                  = require('../../src/config/rabbitmq');
const { calculateBackoffMs, formatDuration, HEADERS } = require('../../src/utils/retryHelper');
const logger                  = require('../../src/utils/logger');

function computeTimeout() {
  let total = 8_000;
  for (let i = 1; i <= config.retry.maxRetries; i++) total += calculateBackoffMs(i);
  return total;
}

async function run() {
  logger.info('');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(' [MULTI] SCENARIO 03 — Max Retries → DLQ               ');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(`   MAX_RETRIES=${config.retry.maxRetries}`);
  logger.info(`   Total expected handler calls: ${config.retry.maxRetries + 1}`);
  logger.info(`   Queue-level TTLs: ${Array.from({ length: config.retry.maxRetries }, (_, i) => formatDuration(calculateBackoffMs(i + 1))).join(' → ')}`);
  logger.info(`   Timeout: ${formatDuration(computeTimeout())}`);

  await setupQueuesMulti();

  const results = { invocations: 0, dlqMessages: [], lastDLQHeaders: null };

  const handler = async (content, { retryCount }) => {
    results.invocations++;
    logger.warn(`[Scenario M03] Invocation #${results.invocations} retryCount=${retryCount} — ALWAYS FAILING`);
    throw new Error('Permanent failure — service unavailable');
  };

  let stopDLQ;
  const dlqPromise = new Promise((resolve) => {
    startDLQMonitor((content, headers) => {
      results.dlqMessages.push({ content, headers });
      results.lastDLQHeaders = headers;
      resolve();
    }).then(({ stop }) => { stopDLQ = stop; });
  });

  const { stop: stopConsumer } = await startConsumerMulti(handler);

  await publishMessage({
    scenario: 'M03', type: 'invoice', description: 'Multi-queue: always fails → DLQ',
  });

  const timeout = computeTimeout();
  logger.info(`[Scenario M03] Waiting up to ${formatDuration(timeout)} for DLQ delivery…`);

  await Promise.race([dlqPromise, new Promise((resolve) => setTimeout(resolve, timeout))]);

  await stopConsumer();
  if (stopDLQ) await stopDLQ();

  logger.info('');
  logger.info('── [MULTI] SCENARIO 03 RESULTS ──────────────────────');
  logger.info(`   Handler invocations : ${results.invocations} (expected ${config.retry.maxRetries + 1})`);
  logger.info(`   DLQ messages        : ${results.dlqMessages.length} (expected 1)`);
  if (results.lastDLQHeaders) {
    logger.info(`   DLQ x-retry-count   : ${results.lastDLQHeaders[HEADERS.RETRY_COUNT]} (expected ${config.retry.maxRetries})`);
    logger.info(`   DLQ x-fail-reason   : ${results.lastDLQHeaders[HEADERS.FAIL_REASON]}`);
    logger.info(`   DLQ x-dlq-reason    : ${results.lastDLQHeaders['x-dlq-reason']}`);
    logger.info(`   DLQ x-retry-strategy: ${results.lastDLQHeaders['x-retry-strategy']}`);
  }

  const passed =
    results.invocations        === config.retry.maxRetries + 1 &&
    results.dlqMessages.length === 1 &&
    results.lastDLQHeaders?.[HEADERS.RETRY_COUNT]    === config.retry.maxRetries &&
    results.lastDLQHeaders?.['x-retry-strategy']     === 'multi-queue';

  logger.info(`   ${passed ? '✅ SCENARIO M03 PASSED' : '❌ SCENARIO M03 FAILED'}`);
  logger.info('');
  process.exit(passed ? 0 : 1);
}

run().catch((err) => { logger.error(err); process.exit(1); });

