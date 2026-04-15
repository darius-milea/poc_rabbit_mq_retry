'use strict';
require('dotenv').config();

const { createConnection }    = require('../utils/connection');
const config                  = require('../config/rabbitmq');
const logger                  = require('../utils/logger');
const { calculateBackoffMs }  = require('../utils/retryHelper');

/**
 * Multi-retry-queue topology.
 *
 * Instead of one retry_queue with per-message TTL (which has head-of-line
 * blocking), we declare one queue per retry level, each with a FIXED
 * x-message-ttl set at the queue level.
 *
 * Because every message in retry_queue_N has the same TTL, RabbitMQ can
 * expire them in order without any message being "eclipsed" by its neighbour.
 * This strategy works on both local RabbitMQ AND Amazon MQ for RabbitMQ.
 *
 *  main_exchange  ──────────────────────────────────────► main_queue
 *       ▲                                                      │
 *       │  DLX (TTL expires)                          consumer fails
 *       │                                                      │
 *  retry_queue_1  (x-message-ttl = delay(1))  ◄── retry_1 ───┤
 *  retry_queue_2  (x-message-ttl = delay(2))  ◄── retry_2 ───┤  multi_retry_exchange
 *  retry_queue_N  (x-message-ttl = delay(N))  ◄── retry_N ───┘
 *                                                              │
 *                                                    retryCount ≥ MAX_RETRIES
 *                                                              ▼
 *                                                       dlq_exchange → dead_letter_queue
 *
 * NOTE: Queue arguments (including x-message-ttl) are immutable after creation.
 * If you change BASE_RETRY_DELAY_MS or RETRY_MULTIPLIER, delete the retry_queue_*
 * queues in the Management UI and re-run this setup script.
 */
async function setupQueuesMulti() {
  const conn    = await createConnection();
  const channel = await conn.createChannel();

  const { exchanges, queues, routingKeys, retry } = config;

  // ── Exchanges ──────────────────────────────────────────────
  await channel.assertExchange(exchanges.main,       'direct', { durable: true });
  await channel.assertExchange(exchanges.multiRetry, 'direct', { durable: true });
  await channel.assertExchange(exchanges.dlq,        'direct', { durable: true });
  logger.info('[Setup Multi] Exchanges declared');

  // ── main_queue ─────────────────────────────────────────────
  await channel.assertQueue(queues.main, { durable: true });
  await channel.bindQueue(queues.main, exchanges.main, routingKeys.main);

  // ── retry_queue_N  (one per retry level) ──────────────────
  for (let level = 1; level <= retry.maxRetries; level++) {
    const ttlMs    = calculateBackoffMs(level);
    const qName    = `${queues.retry}_${level}`;
    const rKey     = `retry_${level}`;

    await channel.assertQueue(qName, {
      durable: true,
      arguments: {
        'x-message-ttl':             ttlMs,           // fixed queue-level TTL
        'x-dead-letter-exchange':    exchanges.main,
        'x-dead-letter-routing-key': routingKeys.main,
      },
    });

    await channel.bindQueue(qName, exchanges.multiRetry, rKey);

    logger.info(`[Setup Multi]    retry_queue_${level}  ttl=${ttlMs}ms  routing_key=${rKey}`);
  }

  // ── dead_letter_queue ──────────────────────────────────────
  await channel.assertQueue(queues.dlq, { durable: true });
  await channel.bindQueue(queues.dlq, exchanges.dlq, routingKeys.dlq);

  logger.info('[Setup Multi] ✅ Multi-retry-queue topology ready');
  logger.info(`[Setup Multi]    Strategy : separate queue per retry level (Amazon MQ safe)`);
  logger.info(`[Setup Multi]    Levels   : ${retry.maxRetries} (retry_queue_1 … retry_queue_${retry.maxRetries})`);

  await channel.close();
  await conn.close();
}

// ── Run directly ───────────────────────────────────────────────
if (require.main === module) {
  setupQueuesMulti()
    .then(() => process.exit(0))
    .catch((err) => {
      require('../utils/logger').error('[Setup Multi] Fatal:', err.message);
      process.exit(1);
    });
}

module.exports = { setupQueuesMulti };

