# RabbitMQ / Amazon MQ — TTL Retry Management POC

A Node.js proof-of-concept that demonstrates a **robust retry management solution** using RabbitMQ (local Docker) or **Amazon MQ for RabbitMQ**, with:

- ✅ Per-message TTL **and** queue-level TTL strategies
- ✅ Exponential backoff with configurable base delay and multiplier
- ✅ Configurable max retry limit — messages go to a real DLQ after limit is exceeded
- ✅ Full header preservation across all retry hops
- ✅ `.env` switch between local RabbitMQ and Amazon MQ (no code changes needed)
- ✅ **10 runnable test scenarios** across two retry strategies (5 per strategy)

---

## Two Retry Strategies

This POC implements and tests two distinct queue topologies side-by-side so you can compare the trade-offs and pick the right one for your environment.

| | Strategy A — Single Retry Queue | Strategy B — Multiple Retry Queues |
|---|---|---|
| **TTL mechanism** | Per-message `expiration` header | Fixed `x-message-ttl` on each queue |
| **Head-of-line blocking** | ⚠️ Possible under concurrent load | ✅ Eliminated |
| **Amazon MQ compatible** | ✅ Yes | ✅ Yes |
| **Queue count** | 3 fixed queues | `MAX_RETRIES + 2` queues |
| **Delay config changes** | No queue recreation needed | Must delete + recreate retry queues |
| **Setup command** | `npm run setup` | `npm run setup:multi` |
| **Consumer command** | `npm run consumer` | `npm run consumer:multi` |
| **Test command** | `npm run test:single` | `npm run test:multi` |

---

## Architecture

### Strategy A — Single Retry Queue (per-message TTL)

```
Publisher
   │
   ▼  routing_key=main
main_exchange ──────────────────────────────────────────────────────────────────┐
   │                                                                             │ DLX on TTL expiry
   ▼                                                                             │
main_queue  ◄───────────────────────────────────────────────────────────────────┘
   │
   │  Consumer picks up message
   │
   ├─ SUCCESS ──► ack → done ✅
   │
   └─ FAILURE ──► ack + republish
                     │
                     │ retryCount < MAX_RETRIES
                     ▼
              retry_exchange
                     │
                     ▼  expiration = BASE × MULTIPLIER^n  (per-message header)
              retry_queue
              (x-dead-letter-exchange    = main_exchange)
              (x-dead-letter-routing-key = main)
                     │
                     │ retryCount ≥ MAX_RETRIES
                     ▼
              dlq_exchange → dead_letter_queue  💀
```

### Strategy B — Multiple Retry Queues (queue-level TTL) ✅ Amazon MQ safe

```
Publisher
   │
   ▼  routing_key=main
main_exchange ──────────────────────────────────────────────────────────────────┐
   │                                                                             │ DLX on TTL expiry
   ▼                                                                             │ (all levels)
main_queue  ◄───────────────────────────────────────────────────────────────────┘
   │
   │  Consumer picks up message
   │
   ├─ SUCCESS ──► ack → done ✅
   │
   └─ FAILURE ──► ack + republish to multi_retry_exchange
                     │
                     │ retryCount < MAX_RETRIES
                     ▼
              multi_retry_exchange (direct)
               ├─ routing_key=retry_1 ──► retry_queue_1  (x-message-ttl = delay(1))
               ├─ routing_key=retry_2 ──► retry_queue_2  (x-message-ttl = delay(2))
               └─ routing_key=retry_N ──► retry_queue_N  (x-message-ttl = delay(N))
                                                │
                                          TTL expires → DLX → main_exchange → main_queue
                     │
                     │ retryCount ≥ MAX_RETRIES
                     ▼
              dlq_exchange → dead_letter_queue  💀
```

> Each `retry_queue_N` has its TTL baked in at **setup time** as an `x-message-ttl` queue argument.
> No `expiration` property is set on published messages — RabbitMQ expires every message uniformly
> when it reaches the head of that queue, eliminating head-of-line blocking entirely.

---

## Key Design Decisions

| Topic | Decision | Rationale |
|---|---|---|
| Retry routing | **Active republish** — consumer acks then re-publishes | Only way to set per-message `expiration`; nack cannot carry TTL |
| Strategy A TTL | Per-message `expiration` header | Simple; one queue; delay is dynamic per publish |
| Strategy B TTL | Queue-level `x-message-ttl` argument | Uniform expiry; no head-of-line blocking; Amazon MQ safe |
| Header tracking | Custom headers (`x-retry-count`, `x-fail-reason`, …) | Full control, independent of RabbitMQ's own `x-death` array |
| DLQ | Separate exchange + queue, no further routing | Clean terminal state; monitor and replay independently |
| prefetch | `channel.prefetch(1)` on all consumers | Limits concurrent unacked messages, reducing queue contention |
| Connection | URL string (local) / options object with TLS (Amazon MQ) | Single code path handles both via `BROKER_MODE` env var |

---

### ⚠️ Per-message TTL Ordering Limitation (Strategy A only)

RabbitMQ only checks TTL expiry when a message reaches the **head of the retry queue**.  
If message A (TTL=10s) is ahead of message B (TTL=2s), message B won't expire until A does.

> **Official reference:**  
> _"While per-message TTL is supported, messages with a shorter TTL may be "eclipsed" by messages with a longer TTL that are ahead of them in the queue. Such messages will not expire until the messages ahead of them have been consumed or expired."_  
> — [RabbitMQ Docs · Time-To-Live and Expiration § Per-Message TTL in Publishers](https://www.rabbitmq.com/docs/ttl#per-message-ttl-in-publishers)

This is a known, documented constraint that also applies when using the retry queue as a delay mechanism:

> _"When setting per-message TTL, messages with shorter TTL may get stuck behind longer ones at the queue head."_  
> — [RabbitMQ Blog · Scheduling Messages with RabbitMQ](https://www.rabbitmq.com/blog/2015/04/16/scheduling-messages-with-rabbitmq)

**Mitigations (for production):**

1. `channel.prefetch(1)` — minimises concurrent messages in flight (already applied).  
   Limits how many unacked messages accumulate in the retry queue, reducing head-of-line blocking.

2. **Separate queues per retry level** (`retry_queue_1`, `retry_queue_2`, …) each with a fixed  
   [`x-message-ttl`](https://www.rabbitmq.com/docs/ttl#message-ttl-using-policy) queue argument.  
   Because TTL is uniform across all messages in a given queue, the ordering issue disappears entirely.  
   This is **Strategy B** in this project and the **recommended approach for Amazon MQ**.

3. **RabbitMQ Delayed Message Exchange plugin** — routes messages through a special exchange type  
   ([`x-delayed-message`](https://github.com/rabbitmq/rabbitmq-delayed-message-exchange)) that holds  
   messages internally and delivers them after an exact wall-clock delay regardless of queue position.  
   ⚠️ **Not available on Amazon MQ for RabbitMQ** — AWS does not allow installing community plugins  
   on managed brokers. See [Amazon MQ broker architecture docs](https://docs.aws.amazon.com/amazon-mq/latest/developer-guide/rabbitmq-broker-architecture.html).

---

## Quick Start

### 1. Prerequisites

- Node.js ≥ 18
- Docker + Docker Compose (for local broker)

### 2. Start local RabbitMQ

```bash
docker-compose up -d
```

Management UI → <http://localhost:15672>  (guest / guest)

### 3. Install dependencies

```bash
npm install
```

### 4. Configure

```bash
cp .env.example .env
```

**Local RabbitMQ** (default — no changes needed):
```dotenv
BROKER_MODE=local
LOCAL_AMQP_URL=amqp://guest:guest@localhost:5672
```

**Amazon MQ for RabbitMQ:**
```dotenv
BROKER_MODE=amazon_mq
AMAZON_MQ_URL=amqps://b-xxxx.mq.us-east-1.amazonaws.com:5671
AMAZON_MQ_USERNAME=your-username
AMAZON_MQ_PASSWORD=your-password
AMAZON_MQ_REJECT_UNAUTHORIZED=true
```

**Retry policy** (tune to taste):
```dotenv
MAX_RETRIES=3           # attempts before DLQ
BASE_RETRY_DELAY_MS=2000
RETRY_MULTIPLIER=2      # → delays: 2s, 4s, 8s, 16s…
```

### 5. Declare queue topology

```bash
# Strategy A — one shared retry_queue with per-message TTL
npm run setup

# Strategy B — retry_queue_1…N with fixed queue-level TTL (recommended for Amazon MQ)
npm run setup:multi
```

> ⚠️ Queue arguments (`x-dead-letter-exchange`, `x-message-ttl`) are **immutable** after creation.  
> To change retry delays in Strategy B, delete the `retry_queue_*` queues in the Management UI  
> and re-run `npm run setup:multi`.

---

## Running

### Terminal 1 — Consumer

```bash
npm run consumer        # Strategy A (per-message TTL)
npm run consumer:multi  # Strategy B (queue-level TTL — Amazon MQ safe)
```

### Terminal 2 — Producer

```bash
npm run producer        # publishes one demo message to main_queue
```

### Terminal 3 — DLQ Monitor (optional)

```bash
npm run dlq:monitor     # tails dead_letter_queue and logs every DLQ'd message
```

---

## Test Scenarios

The same 5 scenarios run against both strategies. Short delays (2–5 s) are used for fast feedback.

### Scenario descriptions

| # | Scenario | What it proves |
|---|---|---|
| 01 | **Happy path** | Message succeeds on first delivery; retry queues untouched; DLQ empty |
| 02 | **Retry then success** | Fails N times then succeeds; never reaches DLQ; correct invocation count |
| 03 | **Max retries → DLQ** | Always fails; after exactly `MAX_RETRIES` attempts the message lands in DLQ with full metadata |
| 04 | **Backoff timing** | Measures wall-clock gaps between deliveries; asserts each gap ≥ configured TTL (±30%) |
| 05 | **Header preservation** | Custom business headers (`x-tenant-id`, `x-correlation-id`, `x-priority`) survive all retry hops and appear intact on the DLQ |

### Strategy A — `tests/single-retry-queue/`

```bash
npm run test:single:01   # happy path
npm run test:single:02   # retry then success
npm run test:single:03   # max retries → DLQ
npm run test:single:04   # backoff timing
npm run test:single:05   # header preservation
npm run test:single      # all 5 above
```

### Strategy B — `tests/multi-retry-queue/`

Scenario 03 additionally verifies `x-retry-strategy=multi-queue` and `x-retry-queue=retry_queue_N` headers.  
Scenario 05 also checks that the per-level queue name is visible in the headers at every hop.

```bash
npm run test:multi:01    # happy path
npm run test:multi:02    # retry then success
npm run test:multi:03    # max retries → DLQ
npm run test:multi:04    # backoff timing (queue-level TTL)
npm run test:multi:05    # header preservation
npm run test:multi       # all 5 above
```

### Run everything

```bash
npm run test:all         # runs single then multi (10 scenarios total)
```

---

## Retry Policy Configuration

| Variable | Default | Description |
|---|---|---|
| `MAX_RETRIES` | `3` | Max retry attempts before the message is sent to the DLQ |
| `BASE_RETRY_DELAY_MS` | `2000` | Delay for the first retry (ms) |
| `RETRY_MULTIPLIER` | `2` | Exponential multiplier applied per retry level |

### Backoff formula

```
delay(n) = BASE_RETRY_DELAY_MS × RETRY_MULTIPLIER^(n−1)
```

With defaults (`BASE=2000ms`, `MULT=2`, `MAX=3`):

| Retry # | Routed to (Strategy B) | Delay |
|---|---|---|
| 1 | `retry_queue_1` | 2 000 ms (2 s) |
| 2 | `retry_queue_2` | 4 000 ms (4 s) |
| 3 | `retry_queue_3` | 8 000 ms (8 s) |
| 4+ | `dead_letter_queue` 💀 | — |

---

## Message Headers

Every message carries these headers throughout its lifecycle:

| Header | Set by | Description |
|---|---|---|
| `x-original-message-id` | Publisher | Stable ID assigned at first publish |
| `x-retry-count` | Consumer | Current retry attempt (0 = first delivery) |
| `x-fail-reason` | Consumer | Error message from the last failed handler |
| `x-first-failed-at` | Consumer | ISO timestamp of the very first failure |
| `x-retry-delay-ms` | Consumer (Strategy A) | Per-message TTL in ms |
| `x-retry-at` | Consumer (Strategy A) | ISO timestamp of scheduled re-delivery |
| `x-retry-strategy` | Consumer (Strategy B) | `"multi-queue"` — identifies the routing strategy |
| `x-retry-queue` | Consumer (Strategy B) | Name of the retry queue this hop passed through |
| `x-dlq-reason` | Consumer | `"Max retries (N) exceeded"` — present on DLQ messages |
| `x-dlq-timestamp` | Consumer | ISO timestamp when the message was dead-lettered |

---

## Amazon MQ for RabbitMQ Setup

1. Create an **Amazon MQ broker** with engine type **RabbitMQ** in the AWS Console
2. Note the **AMQP endpoint** (e.g. `amqps://b-xxxx.mq.us-east-1.amazonaws.com:5671`)
3. Update `.env`:
   ```dotenv
   BROKER_MODE=amazon_mq
   AMAZON_MQ_URL=amqps://b-xxxx.mq.us-east-1.amazonaws.com:5671
   AMAZON_MQ_USERNAME=your-user
   AMAZON_MQ_PASSWORD=your-password
   AMAZON_MQ_REJECT_UNAUTHORIZED=true
   ```
4. Ensure your security group allows inbound **TCP port 5671** from your IP
5. Declare the queue topology — use **Strategy B** for production-grade ordering:
   ```bash
   npm run setup:multi
   ```
6. Start the consumer and run the test suite:
   ```bash
   npm run consumer:multi &
   npm run test:multi
   ```

> **Why Strategy B for Amazon MQ?**  
> The `rabbitmq_delayed_message_exchange` plugin (which would solve the ordering issue cleanly)
> cannot be installed on Amazon MQ managed brokers — AWS controls the plugin list and it is not included.
> Strategy B (queue-level TTL) achieves the same correctness guarantee without any plugins.

---

## Project Structure

```
rabbit_mq_ttl/
├── docker-compose.yml                    # Local RabbitMQ + management UI
├── .env.example                          # All configurable variables with comments
├── .env                                  # Your local config (gitignored)
├── package.json
├── src/
│   ├── config/
│   │   └── rabbitmq.js                   # Reads .env → exports typed config object
│   ├── setup/
│   │   ├── setupQueues.js                # Strategy A topology (single retry_queue)
│   │   └── setupQueuesMulti.js           # Strategy B topology (retry_queue_1…N)
│   ├── consumer/
│   │   ├── mainConsumer.js               # Strategy A — per-message TTL retry logic
│   │   ├── mainConsumerMulti.js          # Strategy B — queue-level TTL retry logic
│   │   └── dlqMonitor.js                 # Shared passive DLQ watcher
│   ├── publisher/
│   │   └── publisher.js                  # Shared: publishMessage() + publishBatch()
│   └── utils/
│       ├── connection.js                 # AMQP connect (local URL or Amazon MQ TLS)
│       ├── retryHelper.js                # calculateBackoffMs(), buildRetryHeaders(), HEADERS
│       └── logger.js                     # Winston console logger
└── tests/
    ├── runner.js                         # node tests/runner.js [single|multi|all]
    ├── single-retry-queue/               # Strategy A scenarios (per-message TTL)
    │   ├── 01_happy_path.js
    │   ├── 02_retry_then_success.js
    │   ├── 03_max_retries_to_dlq.js
    │   ├── 04_backoff_timing.js
    │   └── 05_header_preservation.js
    └── multi-retry-queue/                # Strategy B scenarios (queue-level TTL ✅)
        ├── 01_happy_path.js
        ├── 02_retry_then_success.js
        ├── 03_max_retries_to_dlq.js
        ├── 04_backoff_timing.js
        └── 05_header_preservation.js
```
