'use strict';
const config = require('../config/rabbitmq');

// ─────────────────────────────────────────────────────────────
// Backoff calculation
// ─────────────────────────────────────────────────────────────

/**
 * Calculate the TTL (in ms) for retry attempt N.
 *
 *   delay(n) = BASE_RETRY_DELAY_MS × RETRY_MULTIPLIER^(n−1)
 *
 *   n=1 → BASE_RETRY_DELAY_MS         (e.g. 5 000 ms)
 *   n=2 → BASE × MULTIPLIER           (e.g. 10 000 ms)
 *   n=3 → BASE × MULTIPLIER²          (e.g. 20 000 ms)
 *   ...
 *
 * @param {number} retryAttempt  1-based retry attempt number
 * @returns {number}             Delay in milliseconds
 */
function calculateBackoffMs(retryAttempt) {
  const { baseDelayMs, multiplier } = config.retry;
  return Math.round(baseDelayMs * Math.pow(multiplier, retryAttempt - 1));
}

function formatDuration(ms) {
  if (ms < 1_000) return `${ms}ms`;
  if (ms < 60_000) return `${(ms / 1_000).toFixed(2)}s`;
  if (ms < 3_600_000) return `${(ms / 60_000).toFixed(2)}m`;
  return `${(ms / 3_600_000).toFixed(2)}h`;
}

// ─────────────────────────────────────────────────────────────
// Header helpers
// ─────────────────────────────────────────────────────────────

const HEADER_RETRY_COUNT = 'x-retry-count';
const HEADER_FAIL_REASON = 'x-fail-reason';
const HEADER_ORIGINAL_ID = 'x-original-message-id';
const HEADER_RETRY_DELAY = 'x-retry-delay-ms';
const HEADER_RETRY_AT    = 'x-retry-at';
const HEADER_FIRST_FAIL  = 'x-first-failed-at';

/**
 * Read the current retry count from AMQP message headers.
 * Returns 0 if the header is absent (first delivery).
 */
function getRetryCount(msg) {
  const headers = msg.properties.headers || {};
  return parseInt(headers[HEADER_RETRY_COUNT] || '0', 10);
}

/**
 * Build the set of headers to attach when republishing a message
 * to the retry exchange or the DLQ.
 *
 * @param {object} originalHeaders  msg.properties.headers from the failed message
 * @param {number} newRetryCount    Incremented retry count
 * @param {string} failReason       Error message / reason string
 * @param {number} [delayMs]        TTL in ms (only needed for retry, not DLQ)
 */
function buildRetryHeaders(originalHeaders, newRetryCount, failReason, delayMs) {
  const now = new Date().toISOString();
  return {
    // Preserve all original headers so custom business metadata survives
    ...originalHeaders,
    // Remove RabbitMQ-generated x-death entries so they don't bloat indefinitely
    // (we track our own retry count)
    'x-death': undefined,
    [HEADER_RETRY_COUNT]: newRetryCount,
    [HEADER_FAIL_REASON]: failReason,
    [HEADER_ORIGINAL_ID]:
      originalHeaders[HEADER_ORIGINAL_ID] ||
      originalHeaders['x-original-message-id'],
    [HEADER_FIRST_FAIL]:
      originalHeaders[HEADER_FIRST_FAIL] || now,
    ...(delayMs !== undefined
      ? {
          [HEADER_RETRY_DELAY]: delayMs,
          [HEADER_RETRY_AT]: new Date(Date.now() + delayMs).toISOString(),
        }
      : {}),
  };
}

module.exports = {
  calculateBackoffMs,
  formatDuration,
  getRetryCount,
  buildRetryHeaders,
  HEADERS: {
    RETRY_COUNT: HEADER_RETRY_COUNT,
    FAIL_REASON: HEADER_FAIL_REASON,
    ORIGINAL_ID: HEADER_ORIGINAL_ID,
    RETRY_DELAY: HEADER_RETRY_DELAY,
    RETRY_AT:    HEADER_RETRY_AT,
    FIRST_FAIL:  HEADER_FIRST_FAIL,
  },
};

