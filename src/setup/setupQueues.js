'use strict';
require('dotenv').config();

const { createConnection } = require('../utils/connection');
const config              = require('../config/rabbitmq');
const logger              = require('../utils/logger');

/**
 * Declare all exchanges, queues, and bindings.
 *
 *  ┌──────────────┐  publish   ┌──────────────┐
 *  │ Publisher    │ ─────────► │ main_exchange │
 *  └──────────────┘            └──────┬───────┘
 *                                     │ routing_key=main
 *                               ┌─────▼──────┐
 *                               │ main_queue  │ ◄─────── TTL-expired messages from retry_queue
 *                               └─────┬──────┘
 *                           consumer fails
 *                                     │  (manual republish)
 *                               ┌─────▼────────┐
 *                               │ retry_exchange│
 *                               └─────┬─────────┘
 *                                     │ routing_key=retry
 *                              ┌──────▼──────┐  x-dead-letter-exchange=main_exchange
 *                              │ retry_queue  │  x-dead-letter-routing-key=main
 *                              └──────┬──────┘  (TTL per-message → expired → back to main_queue)
 *                                     │
 *                              after MAX_RETRIES
 *                               ┌─────▼──────┐
 *                               │dlq_exchange│
 *                               └─────┬──────┘
 *                                     │ routing_key=dlq
 *                              ┌──────▼──────────────┐
 *                              │ dead_letter_queue     │  (terminal — no further routing)
 *                              └─────────────────────┘
 *
 * NOTE: Queue arguments (x-dead-letter-exchange etc.) cannot be changed after
 * the queue is created. Delete the queues first if you need to change them.
 */
async function setupQueues() {
  const conn    = await createConnection();
  const channel = await conn.createChannel();

  const { exchanges, queues, routingKeys } = config;

  // ── Exchanges ──────────────────────────────────────────────
  await channel.assertExchange(exchanges.main,  'direct', { durable: true });
  await channel.assertExchange(exchanges.retry, 'direct', { durable: true });
  await channel.assertExchange(exchanges.dlq,   'direct', { durable: true });
  logger.info('[Setup] Exchanges declared');

  // ── main_queue ─────────────────────────────────────────────
  // No automatic DLX on this queue — the consumer handles retry/DLQ routing manually
  await channel.assertQueue(queues.main, {
    durable: true,
  });

  // ── retry_queue ────────────────────────────────────────────
  // DLX = main_exchange → when TTL expires, message loops back to main_queue
  await channel.assertQueue(queues.retry, {
    durable: true,
    arguments: {
      'x-dead-letter-exchange':    exchanges.main,
      'x-dead-letter-routing-key': routingKeys.main,
    },
  });

  // ── dead_letter_queue ──────────────────────────────────────
  await channel.assertQueue(queues.dlq, { durable: true });

  logger.info('[Setup] Queues declared');

  // ── Bindings ───────────────────────────────────────────────
  await channel.bindQueue(queues.main,  exchanges.main,  routingKeys.main);
  await channel.bindQueue(queues.retry, exchanges.retry, routingKeys.retry);
  await channel.bindQueue(queues.dlq,   exchanges.dlq,   routingKeys.dlq);

  logger.info('[Setup] Bindings created');
  logger.info('[Setup] ✅ Queue topology ready');
  logger.info(`[Setup]    main_queue  → ${queues.main}`);
  logger.info(`[Setup]    retry_queue → ${queues.retry}  (DLX → ${exchanges.main})`);
  logger.info(`[Setup]    DLQ         → ${queues.dlq}`);

  await channel.close();
  await conn.close();
}

// ── Run directly ───────────────────────────────────────────────
if (require.main === module) {
  setupQueues()
    .then(() => process.exit(0))
    .catch((err) => {
      logger.error('[Setup] Fatal:', err.message);
      process.exit(1);
    });
}

module.exports = { setupQueues };

