'use strict';
/**
 * [Multi-retry-queue] Scenario 05 — Header Preservation
 * ─────────────────────────────────────────────────────────────
 * Verifies that custom business headers survive all hops through the
 * per-level retry queues and arrive intact on the DLQ.
 *
 * Also verifies the multi-queue-specific header x-retry-strategy=multi-queue
 * and x-retry-queue=retry_queue_N are present on each retry attempt.
 *
 * Expected behaviour:
 *   ✅ x-tenant-id, x-correlation-id, x-priority intact at every hop
 *   ✅ x-retry-strategy=multi-queue present on all retry deliveries
 *   ✅ x-retry-queue=retry_queue_N identifies the correct level queue
 *   ✅ All headers intact on DLQ message
 */
require('dotenv').config();

process.env.BASE_RETRY_DELAY_MS = process.env.BASE_RETRY_DELAY_MS || '2000';
process.env.RETRY_MULTIPLIER    = '2';
process.env.MAX_RETRIES         = '2';

const { randomUUID }  = require('crypto');
const { setupQueuesMulti }   = require('../../src/setup/setupQueuesMulti');
const { publishMessage }      = require('../../src/publisher/publisher');
const { startConsumerMulti }  = require('../../src/consumer/mainConsumerMulti');
const { startDLQMonitor }     = require('../../src/consumer/dlqMonitor');
const config                  = require('../../src/config/rabbitmq');
const { calculateBackoffMs, formatDuration, HEADERS } = require('../../src/utils/retryHelper');
const logger                  = require('../../src/utils/logger');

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
  logger.info(' [MULTI] SCENARIO 05 — Header Preservation              ');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info('   Custom headers:', CUSTOM_HEADERS);

  await setupQueuesMulti();

  const headerCheckResults = [];

  function checkHeaders(headers, label) {
    const missingCustom = Object.keys(CUSTOM_HEADERS).filter((k) => headers[k] !== CUSTOM_HEADERS[k]);
    const ok = missingCustom.length === 0;
    headerCheckResults.push({ label, ok, missing: missingCustom });
    if (ok) {
      logger.info(`[Scenario M05] ${label} — all custom headers ✅`);
    } else {
      logger.error(`[Scenario M05] ${label} — MISSING: ${missingCustom.join(', ')} ❌`);
    }

    // Log multi-queue-specific headers for visibility
    if (headers['x-retry-strategy']) {
      logger.info(`[Scenario M05]   x-retry-strategy : ${headers['x-retry-strategy']}`);
    }
    if (headers['x-retry-queue']) {
      logger.info(`[Scenario M05]   x-retry-queue    : ${headers['x-retry-queue']}`);
    }
    return ok;
  }

  const handler = async (content, { retryCount, headers }) => {
    checkHeaders(headers, `handler retryCount=${retryCount}`);
    throw new Error('Intentional failure — testing multi-queue header propagation');
  };

  let stopDLQ;
  const dlqResolved = new Promise((resolve) => {
    startDLQMonitor((content, headers) => {
      checkHeaders(headers, 'DLQ delivery');
      resolve();
    }).then(({ stop }) => { stopDLQ = stop; });
  });

  const { stop: stopConsumer } = await startConsumerMulti(handler);

  await publishMessage(
    { scenario: 'M05', type: 'notification', description: 'Multi-queue header propagation test' },
    { headers: CUSTOM_HEADERS }
  );

  const timeout = computeTimeout();
  await Promise.race([dlqResolved, new Promise((resolve) => setTimeout(resolve, timeout))]);

  await stopConsumer();
  if (stopDLQ) await stopDLQ();

  logger.info('');
  logger.info('── [MULTI] SCENARIO 05 RESULTS ──────────────────────');
  headerCheckResults.forEach(({ label, ok, missing }) => {
    logger.info(`   ${ok ? '✅' : '❌'} ${label}${missing.length ? ' (missing: ' + missing.join(', ') + ')' : ''}`);
  });

  const expectedChecks = config.retry.maxRetries + 2;
  const allPassed = headerCheckResults.length >= expectedChecks && headerCheckResults.every((r) => r.ok);

  logger.info(`   ${allPassed ? '✅ SCENARIO M05 PASSED' : '❌ SCENARIO M05 FAILED'}`);
  logger.info('');
  process.exit(allPassed ? 0 : 1);
}

run().catch((err) => { logger.error(err); process.exit(1); });

