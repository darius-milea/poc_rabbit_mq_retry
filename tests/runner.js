'use strict';
/**
 * Test Runner
 *
 * Usage:
 *   node tests/runner.js               # runs both strategies
 *   node tests/runner.js single        # single-retry-queue only
 *   node tests/runner.js multi         # multi-retry-queue only
 */
const { spawnSync } = require('child_process');
const path          = require('path');

const SCENARIOS = [
  '01_happy_path.js',
  '02_retry_then_success.js',
  '03_max_retries_to_dlq.js',
  '04_backoff_timing.js',
  '05_header_preservation.js',
];

const STRATEGIES = {
  single: {
    label: 'Single Retry Queue  (per-message TTL)',
    dir:   path.join(__dirname, 'single-retry-queue'),
  },
  multi: {
    label: 'Multiple Retry Queues  (queue-level TTL — Amazon MQ safe)',
    dir:   path.join(__dirname, 'multi-retry-queue'),
  },
};

const arg   = process.argv[2] || 'all';
const toRun = arg === 'all'
  ? ['single', 'multi']
  : Object.keys(STRATEGIES).filter((k) => k === arg);

if (toRun.length === 0) {
  console.error(`Unknown strategy "${arg}". Use: single | multi | all`);
  process.exit(1);
}

function runStrategy(strategyKey) {
  const { label, dir } = STRATEGIES[strategyKey];
  const results = [];

  console.log(`\n${'═'.repeat(58)}`);
  console.log(`  Strategy: ${label}`);
  console.log(`${'═'.repeat(58)}`);

  for (const scenario of SCENARIOS) {
    const scenarioPath = path.join(dir, scenario);
    console.log(`\n▶  Running: ${scenario}`);
    console.log('─'.repeat(56));

    const result = spawnSync('node', [scenarioPath], {
      stdio:   'inherit',
      timeout: 120_000,
      env:     { ...process.env },
    });

    const passed = result.status === 0;
    results.push({ scenario, passed });

    console.log(`\n${passed ? '✅' : '❌'}  ${scenario} — ${passed ? 'PASSED' : 'FAILED (exit ' + result.status + ')'}`);

    if (SCENARIOS.indexOf(scenario) < SCENARIOS.length - 1) {
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 2_000);
    }
  }

  return results;
}

// ── Main ────────────────────────────────────────────────────────
console.log('\n╔══════════════════════════════════════════════════════════╗');
console.log('║  RabbitMQ TTL Retry — Test Suite                         ║');
console.log(`║  Strategy: ${arg.padEnd(46)}║`);
console.log('╚══════════════════════════════════════════════════════════╝');

const allResults = [];

for (const key of toRun) {
  const results = runStrategy(key);
  allResults.push({ strategy: key, label: STRATEGIES[key].label, results });

  if (toRun.indexOf(key) < toRun.length - 1) {
    console.log('\n⏳  Pausing 3s between strategies…');
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 3_000);
  }
}

// ── Summary ─────────────────────────────────────────────────────
console.log('\n╔══════════════════════════════════════════════════════════╗');
console.log('║  SUMMARY                                                  ║');

for (const { strategy, label, results } of allResults) {
  console.log('╠══════════════════════════════════════════════════════════╣');
  const stratLine = `  [${strategy.toUpperCase()}] ${label}`;
  console.log(`║${stratLine.padEnd(58)}║`);
  results.forEach(({ scenario, passed }) => {
    const icon  = passed ? '✅' : '❌';
    const name  = scenario.replace('.js', '');
    console.log(`║  ${icon}  ${name.padEnd(52)}║`);
  });
  const p = results.filter((r) => r.passed).length;
  console.log(`║  Passed: ${String(p).padStart(2)} / ${String(results.length).padEnd(49)}║`);
}

const totalPassed = allResults.flatMap((s) => s.results).filter((r) => r.passed).length;
const totalAll    = allResults.flatMap((s) => s.results).length;

console.log('╠══════════════════════════════════════════════════════════╣');
console.log(`║  TOTAL Passed: ${String(totalPassed).padStart(2)} / ${String(totalAll).padEnd(42)}║`);
console.log('╚══════════════════════════════════════════════════════════╝\n');

process.exit(totalPassed === totalAll ? 0 : 1);

