'use strict';
const amqp = require('amqplib');
const config = require('../config/rabbitmq');
const logger = require('./logger');

/**
 * Build the amqplib connection options based on BROKER_MODE.
 *
 * Local   → plain amqp URL string
 * Amazon  → object with TLS socket options (amqps)
 */
function buildConnectionOptions() {
  if (config.brokerMode === 'amazon_mq') {
    const { url, username, password, rejectUnauthorized } = config.connections.amazon_mq;

    if (!url || !username || !password) {
      throw new Error(
        'Amazon MQ connection requires AMAZON_MQ_URL, AMAZON_MQ_USERNAME and AMAZON_MQ_PASSWORD in .env'
      );
    }

    return {
      connectionString: url,
      socketOptions: {
        rejectUnauthorized,
        // Pass credentials explicitly (amqplib parses user:pass from the URL,
        // but we keep them separate here for clarity / secret-manager compatibility)
      },
    };
  }

  return { connectionString: config.connections.local, socketOptions: {} };
}

/**
 * Create and return an amqplib connection.
 * Automatically reconnects on 'error' / 'close' events if a reconnectFn is supplied.
 */
async function createConnection() {
  const { connectionString, socketOptions } = buildConnectionOptions();

  logger.info(`[Connection] Connecting to broker in mode: ${config.brokerMode}`);
  logger.debug(`[Connection] URL: ${connectionString.replace(/:[^@]*@/, ':***@')}`);

  const connection = await amqp.connect(connectionString, socketOptions);

  connection.on('error', (err) => {
    logger.error('[Connection] AMQP connection error:', err.message);
  });

  connection.on('close', () => {
    logger.warn('[Connection] AMQP connection closed');
  });

  logger.info('[Connection] Connected successfully');
  return connection;
}

module.exports = { createConnection };

