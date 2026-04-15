'use strict';
require('dotenv').config();

const config = {
  brokerMode: process.env.BROKER_MODE || 'local',

  connections: {
    local: process.env.LOCAL_AMQP_URL || 'amqp://guest:guest@localhost:5672',
    amazon_mq: {
      url: process.env.AMAZON_MQ_URL,
      username: process.env.AMAZON_MQ_USERNAME,
      password: process.env.AMAZON_MQ_PASSWORD,
      rejectUnauthorized: process.env.AMAZON_MQ_REJECT_UNAUTHORIZED !== 'false',
    },
  },

  queues: {
    main: process.env.MAIN_QUEUE || 'main_queue',
    retry: process.env.RETRY_QUEUE || 'retry_queue',
    dlq: process.env.DLQ || 'dead_letter_queue',
  },

  exchanges: {
    main:       process.env.MAIN_EXCHANGE        || 'main_exchange',
    retry:      process.env.RETRY_EXCHANGE       || 'retry_exchange',
    multiRetry: process.env.MULTI_RETRY_EXCHANGE || 'multi_retry_exchange',
    dlq:        process.env.DLQ_EXCHANGE         || 'dlq_exchange',
  },

  routingKeys: {
    main: process.env.MAIN_ROUTING_KEY || 'main',
    retry: process.env.RETRY_ROUTING_KEY || 'retry',
    dlq: process.env.DLQ_ROUTING_KEY || 'dlq',
  },

  retry: {
    maxRetries: Number.parseInt(process.env.MAX_RETRIES || '4', 10),
    baseDelayMs: Number.parseInt(process.env.BASE_RETRY_DELAY_MS || '5000', 10),
    multiplier: Number.parseFloat(process.env.RETRY_MULTIPLIER || '2'),
  },
};

module.exports = config;

