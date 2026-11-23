# Pattern: Message Queues

Put a durable buffer between producers and consumers so each side can scale, fail and deploy independently.

---

## What It Is

Without a buffer, the caller waits for slow or flaky work, a traffic spike lands directly on downstream systems, and one slow consumer stalls everyone. A queue (or log) absorbs bursts, lets work be retried, and lets many consumers react to the same event.

Two families:

| | Queue (work distribution) | Log (event streaming) |
|---|---|---|
| Examples | SQS, RabbitMQ | Kafka, Pulsar, Kinesis, Redpanda |
| After consumption | Message deleted on ack | Message retained (time/size); consumers track an offset |
| Multiple independent consumers | Needs a topic/fan-out in front | Native: each consumer group reads the full stream |
| Replay | No | Yes (reset offset) |
| Ordering | Best-effort or per-group | Strict within a partition |
| Typical use | Job processing, task offload | Event backbone, CDC, fan-out, audit trail |

This page uses Kafka vocabulary; the ideas carry over.

---

## When to Use

| Use | Avoid |
|---|---|
| Work need not finish before you respond (emails, indexing, analytics) | Caller needs the answer now (use a synchronous call) |
| Spiky load that downstream cannot absorb directly | Tiny single-process app; a function call is enough |
| One event, many reactions (fan-out) | You need strict global ordering over all events |
| Replay, audit or reprocessing is valuable | Request/response forced through a queue "because async" |
| Decoupling teams and release cycles | Messages are huge blobs (store the blob elsewhere, send a pointer) |

---

## Core Concepts

### Kafka vocabulary
- **Topic:** named stream. Split into **partitions**; each partition is an append-only ordered log.
- **Offset:** position of a message within one partition.
- **Consumer group:** consumers sharing a group id split the partitions; each partition is read by exactly one consumer in the group. Different groups each see every message.
- **Replication factor / ISR:** each partition is copied to N brokers; the in-sync replicas can take over on failure.
- **Retention:** keep by time or size. **Compaction:** keep only the latest value per key (changelog topics).

### Ordering
Order is guaranteed **only within a partition**. Choose the partition key as the entity whose events must stay ordered (`conversation_id`, `account_id`, `author_id`). Everything with the same key lands in the same partition.

### Delivery semantics

| Semantics | How | Failure result |
|---|---|---|
| At-most-once | Commit offset, then process | Crash after commit loses the message |
| At-least-once | Process, then commit offset | Crash before commit redelivers: **duplicates** |
| Exactly-once *effect* | At-least-once **plus** an idempotent consumer (dedupe by event id), or Kafka transactions for Kafka→Kafka | Duplicates arrive but have no extra effect |

True exactly-once delivery across a network does not exist. Design for at-least-once and make handlers idempotent (see [Idempotency & Saga](../idempotency-and-saga/)).

### Backpressure and lag
**Consumer lag** = latest offset − committed offset. Growing lag means consumers are slower than producers. The queue absorbs the gap, but lag is also end-to-end delay, so alert on it.

### Retry topology
```
main topic ──fail──▶ retry-1m ──fail──▶ retry-10m ──fail──▶ retry-1h ──fail──▶ DLQ
                         (delay by consumer pause or scheduled redelivery)
```
Transient errors (timeouts, 5xx, 429) retry with backoff. Permanent errors (malformed payload, business rule) go straight to the **dead-letter queue** so one poison message cannot block the partition.

---

## Architecture

```
Producers ──▶ Topic "orders" ───────────────────────────────┐
  (key=order_id)   P0 [m m m m]  replicated ×3              │
                   P1 [m m m]                               ▼
                   P2 [m m m m m]            Consumer group A  (3 workers, 1 partition each)
                         │                   Consumer group B  (independent offsets, e.g. analytics)
                         └──── failures ───▶ retry topics ──▶ DLQ ──▶ alert + manual replay
```

---

## Implementation Details

### Sizing partitions
```
partitions ≥ max( target_throughput / producer_per_partition,
                  target_throughput / consumer_per_partition )

Example: 100K msg/s × 1 KB = 100 MB/s; one consumer handles ~10 MB/s
         → at least 10 partitions; ×3 headroom → 30
```
- A group cannot use more consumers than partitions, so partitions cap parallelism.
- Adding partitions later changes `hash(key) % partitions`, so a key can move partition and per-key ordering breaks across the change. Over-provision moderately up front.
- Partitions cannot be reduced, and each costs broker memory and file handles.

### Sizing retention
```
100 MB/s × 86,400 s × 3 days ≈ 25.9 TB; × replication factor 3 ≈ 77.8 TB of disk
```

### Producer reliability settings
| Setting | Value | Why |
|---|---|---|
| `acks` | `all` | Wait for all in-sync replicas |
| `enable.idempotence` | `true` | Broker dedupes producer retries |
| `replication.factor` / `min.insync.replicas` | 3 / 2 | Survive one broker loss without losing acknowledged writes |
| `linger.ms`, `batch.size`, `compression.type` | e.g. 5 ms, 64 KB, `lz4` | Throughput |

### Consumer rules
- Commit offsets **after** the work is durable (manual commit).
- Keep processing time under `max.poll.interval.ms` or the group rebalances.
- Make the handler idempotent.

### Transactional outbox (no lost or phantom events)
Writing to the database and then publishing to Kafka can fail between the two steps. Write the event to an `outbox` table in the **same transaction** as the business row; a relay publishes it afterwards.

```python
import json, sqlite3, uuid

db = sqlite3.connect(":memory:")
db.executescript("""
CREATE TABLE orders    (id TEXT PRIMARY KEY, total INTEGER);
CREATE TABLE outbox    (id TEXT PRIMARY KEY, topic TEXT, payload TEXT, published INTEGER DEFAULT 0);
CREATE TABLE processed (event_id TEXT PRIMARY KEY);          -- consumer-side dedupe
""")

def place_order(order_id, total):
    with db:                                    # one transaction: both rows or neither
        db.execute("INSERT INTO orders VALUES (?,?)", (order_id, total))
        db.execute("INSERT INTO outbox (id, topic, payload) VALUES (?,?,?)",
                   (str(uuid.uuid4()), "orders.created",
                    json.dumps({"order_id": order_id, "total": total})))

def relay(publish):                             # body of the poll loop; at-least-once
    rows = db.execute("SELECT id, topic, payload FROM outbox WHERE published=0 ORDER BY rowid").fetchall()
    for event_id, topic, payload in rows:
        publish(topic, event_id, payload)       # may run twice if we crash before the UPDATE
        with db:
            db.execute("UPDATE outbox SET published=1 WHERE id=?", (event_id,))

def consume(event_id, payload, handler):        # idempotent consumer
    with db:
        if db.execute("INSERT OR IGNORE INTO processed VALUES (?)", (event_id,)).rowcount == 0:
            return                              # duplicate: already handled
        handler(json.loads(payload))            # effect and dedupe mark commit together
```
The dedupe mark and the effect commit together only if the effect is in the same database. An external effect (sending an email) can still repeat after a crash; give that call its own idempotency key. A production relay is usually change-data-capture (Debezium) reading the database log instead of polling.

---

## Tradeoffs

| Decision | Chose | Sacrificed |
|---|---|---|
| Async via queue | Resilience, burst absorption, decoupling | Added latency; eventual consistency; harder debugging |
| Log (Kafka) over simple queue | Replay, fan-out, ordering per key | Operational weight; partition planning |
| At-least-once + idempotent consumers | No lost messages | Every consumer must tolerate duplicates |
| Partition key = entity id | Per-entity ordering | Hot keys create hot partitions |
| Many partitions | Parallelism headroom | Broker overhead; rebalance time |
| Outbox | No dual-write inconsistency | Extra table, relay process, publish delay |

---

## Common Pitfalls

| Pitfall | Fix |
|---|---|
| Dual write (DB then Kafka) | Transactional outbox or CDC |
| Non-idempotent consumer | Dedupe by event id; make the effect idempotent |
| Poison message blocks a partition | Bounded retries, then DLQ |
| Hot key overloads one partition | Salt the key (`key#0..k`) when ordering allows; or isolate the key |
| Ordering assumed across partitions | Order only per key; design events to carry what consumers need |
| Changing partition count in production | Plan capacity; migrate to a new topic if you must |
| Consumer lag not monitored | Alert on lag and on age of oldest unprocessed message |
| Giant messages | Send an id/URL; keep payloads small |
| One topic for urgent and bulk traffic | Separate topics (and consumer groups) per priority |

---

## Used In
- [URL Shortener](../../cases/url-shortener/) — click events published to Kafka; the analytics consumer is decoupled from the redirect path
- [Twitter Feed](../../cases/twitter-feed/) — `tweet.created` events drive fan-out; partitioned by author for per-author ordering
- [Uber](../../cases/uber/) — `location.updated` stream feeds WebSocket pushes to riders during a trip
- [RAG Pipeline](../../../genai-systems/cases/rag-pipeline/) — `doc.uploaded` events decouple upload from parsing, chunking and embedding
- [Fraud Detection](../../../ml-systems/cases/fraud-detection/) — post-decision events update velocity counters and training data asynchronously
- [LLM Gateway](../../../genai-systems/cases/llm-gateway/) — cost events flow Kafka → ClickHouse off the request path
- [AI Agent](../../../genai-systems/cases/ai-agent/) — task queue between the Task API and agent workers
- [Recommendation Engine](../../../ml-systems/cases/recommendation-engine/) — interaction events stream into the feature store and the training lake
- [Search Ranking](../../../ml-systems/cases/search-ranking/) — `catalog.changes` events drive near-real-time index updates
- [Chat System](../../cases/chat-system/) — durable `messages` topic keyed by conversation_id gives per-conversation ordering; "sent" is acked only after the write
- [Notification Service](../../cases/notification-service/) — priority topics, retry topics and a DLQ isolate OTPs from bulk campaigns
- [Payment System](../../cases/payment-system/) — transactional outbox publishes payment events to webhook delivery and downstream consumers
- [Ticket Booking](../../cases/ticket-booking/) — order and seat events feed ticket issuance, email and analytics asynchronously

---

## Tools & Implementations
| Tool | Notes |
|---|---|
| Apache Kafka / Redpanda | Log-based streaming; replay, partitions, consumer groups |
| Apache Pulsar | Log with separate storage layer; multi-tenancy |
| AWS SQS (+SNS) | Managed queue; fan-out via SNS; no replay |
| AWS Kinesis / Google Pub/Sub | Managed streams |
| RabbitMQ | Broker with rich routing; classic work queues |
| Debezium | Change-data-capture relay for the outbox pattern |
