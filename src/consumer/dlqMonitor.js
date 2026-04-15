'use strict';
require('dotenv').config();

const { createConnection } = require('../utils/connection');
const config              = require('../config/rabbitmq');
const logger              = require('../utils/logger');
const { HEADERS }         = require('../utils/retryHelper');

/**
 * Start a passive monitor on the dead_letter_queue.
 * Logs every message that arrives and emits events for test assertions.
 *
 * @param {Function} [onMessage]   Optional callback (content, headers) => void
 * @returns {Promise<{ connection, channel, stop }>}
 */
async function startDLQMonitor(onMessage = null) {
  const connection = await createConnection();
  const channel    = await connection.createChannel();

  channel.prefetch(1);

  const { queues } = config;

  logger.info(`[DLQ Monitor] Watching queue: ${queues.dlq}`);

  await channel.consume(queues.dlq, (msg) => {
    if (!msg) return;

    const headers = msg.properties.headers || {};
    let content;
    try {
      content = JSON.parse(msg.content.toString());
    } catch (_) {
      content = msg.content.toString();
    }

    logger.error('━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━');
    logger.error('[DLQ Monitor] 💀 DEAD-LETTERED MESSAGE');
    logger.error(`  Message ID   : ${headers[HEADERS.ORIGINAL_ID] || msg.properties.messageId}`);
    logger.error(`  Retry Count  : ${headers[HEADERS.RETRY_COUNT]}`);
    logger.error(`  Fail Reason  : ${headers[HEADERS.FAIL_REASON]}`);
    logger.error(`  First Failed : ${headers[HEADERS.FIRST_FAIL]}`);
    logger.error(`  DLQ Reason   : ${headers['x-dlq-reason']}`);
    logger.error(`  DLQ At       : ${headers['x-dlq-timestamp']}`);
    logger.error('  Payload      :', JSON.stringify(content, null, 2));
    logger.error('━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━');

    channel.ack(msg);

    if (onMessage) onMessage(content, headers);
  });

  const stop = async () => {
    try { await channel.close(); } catch (_) {}
    try { await connection.close(); } catch (_) {}
    logger.info('[DLQ Monitor] Stopped');
  };

  return { connection, channel, stop };
}

// ── Run directly ───────────────────────────────────────────────
if (require.main === module) {
  startDLQMonitor().catch((err) => {
    logger.error('[DLQ Monitor] Fatal:', err.message);
    process.exit(1);
  });
}

module.exports = { startDLQMonitor };

