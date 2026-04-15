'use strict';
require('dotenv').config();

const { createConnection } = require('../utils/connection');
const config              = require('../config/rabbitmq');
const logger              = require('../utils/logger');
const {
  calculateBackoffMs,
  formatDuration,
  getRetryCount,
  buildRetryHeaders,
  HEADERS,
} = require('../utils/retryHelper');

// ─────────────────────────────────────────────────────────────
// Default message processor — override in tests / integrations
// ─────────────────────────────────────────────────────────────

/**
 * Default handler — processes the message payload.
 * Replace this with your business logic.
 *
 * Throw an error to simulate / trigger a failure.
 *
 * @param {object} content   Parsed JSON payload
 * @param {object} context   { retryCount, headers, msg }
 */
async function defaultHandler(content, context) {
  logger.info(`[Handler] Processing payload`, { content, retryCount: context.retryCount });
  // Simulate success by default.  Override for test scenarios.
}

// ─────────────────────────────────────────────────────────────
// Consumer
// ─────────────────────────────────────────────────────────────

/**
 * Start the main queue consumer.
 *
 * @param {Function}  [messageHandler]  Async (content, context) => void — throw to fail
 * @param {object}    [opts]
 * @param {number}    [opts.prefetch=1]  Channel prefetch count
 * @returns {Promise<{ connection, channel, stop: Function }>}
 */
async function startConsumer(messageHandler = defaultHandler, opts = {}) {
  const connection = await createConnection();
  const channel    = await connection.createChannel();

  channel.prefetch(opts.prefetch ?? 1);

  const { exchanges, queues, routingKeys, retry } = config;

  logger.info(`[Consumer] Listening on queue: ${queues.main}`);
  logger.info(`[Consumer] MAX_RETRIES=${retry.maxRetries} | BASE_DELAY=${retry.baseDelayMs}ms | MULTIPLIER=${retry.multiplier}x`);

  await channel.consume(queues.main, async (msg) => {
    if (!msg) return; // consumer cancelled

    // ── Parse body ──────────────────────────────────────────
    let content;
    try {
      content = JSON.parse(msg.content.toString());
    } catch (parseErr) {
      logger.error('[Consumer] Failed to parse message body — discarding', { error: parseErr.message });
      channel.ack(msg);
      return;
    }

    const headers      = msg.properties.headers || {};
    const retryCount   = getRetryCount(msg);
    const originalId   = headers[HEADERS.ORIGINAL_ID] || content._messageId || msg.properties.messageId || '?';

    logger.info(`[Consumer] ▶ Received`, {
      messageId:  originalId,
      retryCount,
      attempt:    retryCount === 0 ? 'initial' : `retry #${retryCount}`,
    });

    // ── Process ─────────────────────────────────────────────
    try {
      await messageHandler(content, { retryCount, headers, msg });

      channel.ack(msg);
      logger.info(`[Consumer] ✅ Processed successfully`, { messageId: originalId, retryCount });

    } catch (processingError) {
      const failReason   = processingError.message;
      const newRetryCount = retryCount + 1;

      logger.warn(`[Consumer] ❌ Processing failed`, {
        messageId:    originalId,
        retryCount,
        newRetryCount,
        maxRetries:   retry.maxRetries,
        reason:       failReason,
      });

      // ── Always ack the original — we republish manually ──
      try {
        channel.ack(msg);
      } catch (ackErr) {
        logger.error('[Consumer] Failed to ack message', { error: ackErr.message });
        return;
      }

      // ── Decide: retry or DLQ ────────────────────────────
      if (retryCount >= retry.maxRetries) {
        // ── Send to real DLQ ────────────────────────────────
        const dlqHeaders = buildRetryHeaders(headers, retryCount, failReason);
        dlqHeaders['x-dlq-reason']     = `Max retries (${retry.maxRetries}) exceeded`;
        dlqHeaders['x-dlq-timestamp']  = new Date().toISOString();

        try {
          channel.publish(
            exchanges.dlq,
            routingKeys.dlq,
            msg.content, // preserve original bytes
            {
              persistent: true,
              headers:    dlqHeaders,
              messageId:  msg.properties.messageId,
            }
          );
          logger.error(`[Consumer] 💀 Sent to DLQ`, {
            messageId:  originalId,
            retryCount,
            maxRetries: retry.maxRetries,
            reason:     failReason,
          });
        } catch (pubErr) {
          logger.error('[Consumer] Failed to publish to DLQ', { error: pubErr.message });
        }

      } else {
        // ── Send to retry queue with exponential TTL ─────────
        const delayMs      = calculateBackoffMs(newRetryCount);
        const retryHeaders = buildRetryHeaders(headers, newRetryCount, failReason, delayMs);

        try {
          channel.publish(
            exchanges.retry,
            routingKeys.retry,
            msg.content, // preserve original bytes
            {
              persistent:  true,
              expiration:  String(delayMs), // per-message TTL
              headers:     retryHeaders,
              messageId:   msg.properties.messageId,
            }
          );
          logger.info(`[Consumer] 🔄 Queued for retry`, {
            messageId:    originalId,
            retryAttempt: newRetryCount,
            maxRetries:   retry.maxRetries,
            delay:        formatDuration(delayMs),
            retryAt:      retryHeaders['x-retry-at'],
          });
        } catch (pubErr) {
          logger.error('[Consumer] Failed to publish to retry queue', { error: pubErr.message });
        }
      }
    }
  });

  const stop = async () => {
    try { await channel.close(); } catch (_) {}
    try { await connection.close(); } catch (_) {}
    logger.info('[Consumer] Stopped');
  };

  return { connection, channel, stop };
}

// ── Run directly ───────────────────────────────────────────────
if (require.main === module) {
  startConsumer().catch((err) => {
    logger.error('[Consumer] Fatal:', err.message);
    process.exit(1);
  });
}

module.exports = { startConsumer, defaultHandler };

