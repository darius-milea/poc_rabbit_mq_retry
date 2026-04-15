'use strict';
require('dotenv').config();

const { randomUUID } = require('crypto');
const { createConnection } = require('../utils/connection');
const config              = require('../config/rabbitmq');
const logger              = require('../utils/logger');

/**
 * Publish a single message to the main exchange.
 *
 * @param {object} payload    Business payload — will be serialised as JSON
 * @param {object} [options]
 * @param {string} [options.messageId]   Explicit message ID (auto-generated if omitted)
 * @param {number} [options.ttlMs]       Optional per-message TTL in the main queue
 * @param {object} [options.headers]     Extra custom headers to attach
 * @returns {Promise<string>}            The message ID
 */
async function publishMessage(payload, options = {}) {
  const conn    = await createConnection();
  const channel = await conn.createChannel();

  try {
    const messageId = options.messageId || randomUUID();

    const body = Buffer.from(
      JSON.stringify({ ...payload, _messageId: messageId, _publishedAt: new Date().toISOString() })
    );

    const publishOptions = {
      persistent: true,
      messageId,
      headers: {
        'x-original-message-id': messageId,
        'x-retry-count':         0,
        ...(options.headers || {}),
      },
      ...(options.ttlMs ? { expiration: String(options.ttlMs) } : {}),
    };

    channel.publish(config.exchanges.main, config.routingKeys.main, body, publishOptions);

    logger.info(`[Publisher] ✉  Published message`, { messageId, payload });
    return messageId;
  } finally {
    await channel.close();
    await conn.close();
  }
}

/**
 * Publish multiple messages in a single channel session.
 *
 * @param {Array<{ payload: object, options?: object }>} messages
 * @returns {Promise<string[]>}  Array of message IDs
 */
async function publishBatch(messages) {
  const conn    = await createConnection();
  const channel = await conn.createChannel();

  try {
    const ids = messages.map(({ payload, options = {} }) => {
      const messageId = options.messageId || randomUUID();

      const body = Buffer.from(
        JSON.stringify({ ...payload, _messageId: messageId, _publishedAt: new Date().toISOString() })
      );

      channel.publish(config.exchanges.main, config.routingKeys.main, body, {
        persistent: true,
        messageId,
        headers: {
          'x-original-message-id': messageId,
          'x-retry-count':         0,
          ...(options.headers || {}),
        },
        ...(options.ttlMs ? { expiration: String(options.ttlMs) } : {}),
      });

      return messageId;
    });

    logger.info(`[Publisher] ✉  Published batch of ${ids.length} messages`);
    return ids;
  } finally {
    await channel.close();
    await conn.close();
  }
}

// ── Run directly ───────────────────────────────────────────────
if (require.main === module) {
  publishMessage(
    { type: 'demo', data: 'Hello from publisher', timestamp: Date.now() },
    { headers: { 'x-tenant-id': 'tenant-demo', 'x-correlation-id': randomUUID() } }
  )
    .then(() => process.exit(0))
    .catch((err) => { logger.error(err.message); process.exit(1); });
}

module.exports = { publishMessage, publishBatch };

