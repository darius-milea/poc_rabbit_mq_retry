'use strict';
require('dotenv').config();

const { createConnection } = require('../utils/connection');
const config              = require('../config/rabbitmq');
const logger              = require('../utils/logger');
const {
  getRetryCount,
  buildRetryHeaders,
  HEADERS,
} = require('../utils/retryHelper');

/**
 * Multi-retry-queue consumer.
 *
 * Identical retry logic to mainConsumer.js, with one key difference:
 * instead of publishing to a single retry queue with a per-message
 * `expiration` header, this consumer routes to a dedicated queue for
 * each retry level (`retry_queue_N`) via the multi_retry_exchange.
 *
 * The TTL is applied at the QUEUE level (x-message-ttl), so all messages
 * in retry_queue_N expire after the same delay — no head-of-line blocking.
 *
 * This strategy is compatible with Amazon MQ for RabbitMQ.
 *
 * @param {Function}  [messageHandler]  Async (content, context) => void — throw to fail
 * @param {object}    [opts]
 * @param {number}    [opts.prefetch=1]
 * @returns {Promise<{ connection, channel, stop }>}
 */
async function startConsumerMulti(messageHandler, opts = {}) {
  const connection = await createConnection();
  const channel    = await connection.createChannel();

  channel.prefetch(opts.prefetch ?? 1);

  const { exchanges, queues, routingKeys, retry } = config;

  const defaultHandler = async (content) => {
    logger.info('[Handler Multi] Processing payload', { content });
  };

  const handler = messageHandler || defaultHandler;

  logger.info(`[Consumer Multi] Listening on queue: ${queues.main}`);
  logger.info(`[Consumer Multi] Strategy: separate queue per retry level (Amazon MQ safe)`);
  logger.info(`[Consumer Multi] MAX_RETRIES=${retry.maxRetries} | BASE_DELAY=${retry.baseDelayMs}ms | MULTIPLIER=${retry.multiplier}x`);

  await channel.consume(queues.main, async (msg) => {
    if (!msg) return;

    let content;
    try {
      content = JSON.parse(msg.content.toString());
    } catch (parseErr) {
      logger.error('[Consumer Multi] Failed to parse body — discarding', { error: parseErr.message });
      channel.ack(msg);
      return;
    }

    const headers    = msg.properties.headers || {};
    const retryCount = getRetryCount(msg);
    const originalId = headers[HEADERS.ORIGINAL_ID] || content._messageId || msg.properties.messageId || '?';

    logger.info(`[Consumer Multi] ▶ Received`, {
      messageId:  originalId,
      retryCount,
      attempt:    retryCount === 0 ? 'initial' : `retry #${retryCount}`,
      queue:      retryCount === 0 ? queues.main : `retry_queue_${retryCount}`,
    });

    try {
      await handler(content, { retryCount, headers, msg });

      channel.ack(msg);
      logger.info(`[Consumer Multi] ✅ Processed successfully`, { messageId: originalId, retryCount });

    } catch (processingError) {
      const failReason    = processingError.message;
      const newRetryCount = retryCount + 1;

      logger.warn(`[Consumer Multi] ❌ Processing failed`, {
        messageId:    originalId,
        retryCount,
        newRetryCount,
        maxRetries:   retry.maxRetries,
        reason:       failReason,
      });

      try { channel.ack(msg); } catch (_) {}

      if (retryCount >= retry.maxRetries) {
        // ── Send to real DLQ ────────────────────────────────
        const dlqHeaders = buildRetryHeaders(headers, retryCount, failReason);
        dlqHeaders['x-dlq-reason']    = `Max retries (${retry.maxRetries}) exceeded`;
        dlqHeaders['x-dlq-timestamp'] = new Date().toISOString();
        dlqHeaders['x-retry-strategy'] = 'multi-queue';

        try {
          channel.publish(
            exchanges.dlq,
            routingKeys.dlq,
            msg.content,
            { persistent: true, headers: dlqHeaders, messageId: msg.properties.messageId }
          );
          logger.error(`[Consumer Multi] 💀 Sent to DLQ`, {
            messageId: originalId, retryCount, maxRetries: retry.maxRetries, reason: failReason,
          });
        } catch (pubErr) {
          logger.error('[Consumer Multi] Failed to publish to DLQ', { error: pubErr.message });
        }

      } else {
        // ── Route to retry_queue_N (no per-message expiration needed) ──
        const retryQueueName = `${queues.retry}_${newRetryCount}`;
        const retryRoutingKey = `retry_${newRetryCount}`;
        const retryHeaders   = buildRetryHeaders(headers, newRetryCount, failReason);
        retryHeaders['x-retry-strategy'] = 'multi-queue';
        retryHeaders['x-retry-queue']    = retryQueueName;

        try {
          channel.publish(
            exchanges.multiRetry,
            retryRoutingKey,
            msg.content,
            // ⚠️ No `expiration` property — TTL is enforced at the queue level
            { persistent: true, headers: retryHeaders, messageId: msg.properties.messageId }
          );
          logger.info(`[Consumer Multi] 🔄 Queued for retry`, {
            messageId:    originalId,
            retryAttempt: newRetryCount,
            maxRetries:   retry.maxRetries,
            targetQueue:  retryQueueName,
            ttlStrategy:  'queue-level (no head-of-line blocking)',
          });
        } catch (pubErr) {
          logger.error('[Consumer Multi] Failed to publish to retry queue', { error: pubErr.message });
        }
      }
    }
  });

  const stop = async () => {
    try { await channel.close(); } catch (_) {}
    try { await connection.close(); } catch (_) {}
    logger.info('[Consumer Multi] Stopped');
  };

  return { connection, channel, stop };
}

// ── Run directly ───────────────────────────────────────────────
if (require.main === module) {
  startConsumerMulti().catch((err) => {
    logger.error('[Consumer Multi] Fatal:', err.message);
    process.exit(1);
  });
}

module.exports = { startConsumerMulti };

