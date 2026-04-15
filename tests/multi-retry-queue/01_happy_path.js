'use strict';
/**
 * [Multi-retry-queue] Scenario 01 — Happy Path
 * ─────────────────────────────────────────────────────────────
 * Same assertion as the single-queue equivalent.
 * Proves that the multi-queue topology doesn't affect happy-path delivery.
 *
 * Expected behaviour:
 *   ✅ Message processed once
 *   ✅ x-retry-count stays at 0
 *   ✅ No retry queues touched
 *   ✅ DLQ remains empty
 */
require('dotenv').config();

const { setupQueuesMulti }   = require('../../src/setup/setupQueuesMulti');
const { publishMessage }      = require('../../src/publisher/publisher');
const { startConsumerMulti }  = require('../../src/consumer/mainConsumerMulti');
const { startDLQMonitor }     = require('../../src/consumer/dlqMonitor');
const logger                  = require('../../src/utils/logger');

const TIMEOUT_MS = 10_000;

async function run() {
  logger.info('');
  logger.info('═══════════════════════════════════════════════════════');
  logger.info(' [MULTI] SCENARIO 01 — Happy Path                       ');
  logger.info('═══════════════════════════════════════════════════════');

  await setupQueuesMulti();

  const results = { processed: 0, retried: 0, dlq: 0 };

  const handler = async (content, { retryCount }) => {
    results.retried += retryCount;
    results.processed++;
    logger.info(`[Scenario M01] Handler invoked — retryCount=${retryCount} — SUCCESS`);
  };

  const { stop: stopConsumer } = await startConsumerMulti(handler);
  const { stop: stopDLQ }      = await startDLQMonitor(() => results.dlq++);

  await publishMessage({ scenario: 'M01', type: 'order', description: 'Multi-queue happy path' });

  await new Promise((resolve) => setTimeout(resolve, TIMEOUT_MS));

  await stopConsumer();
  await stopDLQ();

  logger.info('');
  logger.info('── [MULTI] SCENARIO 01 RESULTS ──────────────────────');
  logger.info(`   Messages processed : ${results.processed} (expected 1)`);
  logger.info(`   Retry attempts     : ${results.retried}  (expected 0)`);
  logger.info(`   DLQ messages       : ${results.dlq}      (expected 0)`);

  const passed = results.processed === 1 && results.retried === 0 && results.dlq === 0;
  logger.info(`   ${passed ? '✅ SCENARIO M01 PASSED' : '❌ SCENARIO M01 FAILED'}`);
  logger.info('');
  process.exit(passed ? 0 : 1);
}

run().catch((err) => { logger.error(err); process.exit(1); });

