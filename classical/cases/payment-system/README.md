# Payment System

Design a payment platform (Stripe-style) that lets merchants charge cards through external payment service providers (PSPs), with a double-entry ledger, safe retries, refunds and reconciliation.

---

## Requirements

### Functional Requirements
- Merchants create payments (authorize and capture, or capture at once)
- Refunds, full and partial
- Every mutation is safe to retry (idempotency keys)
- Double-entry ledger as the system of record for money
- Webhooks to merchants on state changes
- Reconciliation against PSP settlement reports and bank statements
- Route to multiple PSPs; step-up authentication (3-D Secure) when required

### Non-Functional Requirements
- Latency: our overhead < 100 ms p99; end-to-end p99 < 3 s, dominated by the PSP call
- Availability: 99.99% on payment creation
- Consistency: **correctness over availability** for money movement: strong consistency in the ledger, no double charge, no lost payment
- Security & Privacy: PCI-DSS scope minimized (tokenization, no card numbers stored by the core); full audit trail
- Scalability: 10M payments/day, 1,000 TPS design peak

### Out of Scope
- Foreign exchange and multi-currency settlement
- Card issuing and acquiring internals
- Disputes and chargeback workflows (noted where they touch the ledger)
- Tax, invoicing and subscriptions

---

## Back-of-Envelope Estimation

### Traffic Estimation
| Metric | Value |
|---|---|
| Payments/day | 10M → ~116/s average |
| Design peak (sales events) | ~1,000 TPS (about 8.6× average) |
| Webhook events | ~3 per payment → 30M/day ≈ 347/s average |

### Storage Estimation
| Metric | Value |
|---|---|
| Payment record | ~2 KB → 20 GB/day → ~7.3 TB/year |
| Ledger entries per payment | ~4 (clearing, merchant payable, fee, fee tax or reserve) |
| Ledger entry size | ~200 B |
| Ledger per day | 10M × 4 × 200 B = 8 GB |
| Ledger per year / 7-year retention | ~2.9 TB / ~20 TB |
| Idempotency keys (24 h) | 10M × ~300 B ≈ 3 GB |

### Memory Estimation
| Metric | Value |
|---|---|
| Idempotency key cache (hot) | a few GB |
| Merchant config, routing rules, PSP health | < 1 GB |

### Bandwidth Estimation
| Metric | Value |
|---|---|
| API at peak (1,000 TPS × ~4 KB) | ~4 MB/s |
| Webhook egress | negligible; limited by merchant endpoints, not bandwidth |

---

## High-Level Design

### Architecture Style
**Transactional core + event-driven edges.** A small, strongly consistent core (payment state machine and ledger in SQL, sharded by merchant) handles money. Everything that can be asynchronous (webhooks, reporting, reconciliation) is driven from an outbox into Kafka.

### Architecture Diagram
```
Merchant ──(Idempotency-Key, TLS)──▶ API Gateway (auth, rate limit)
                                       ↓
                                   Payment Service ── idempotency check
                                       │   state machine + ledger (PostgreSQL, sharded by merchant_id)
                                       ├──▶ Risk Check  (sync, ~100 ms budget)    [fraud-detection]
                                       ├──▶ Token Vault (card token → PAN, isolated, PCI scope)
                                       ├──▶ PSP Router → PSP Adapters (A, B, ...)
                                       │        ↑ webhooks / async results
                                       └──▶ Outbox → Kafka
                                                 ├── Webhook Dispatcher → merchants (signed, retried)
                                                 ├── Reporting / analytics
                                                 └── Reconciliation Service (daily)
                                                       ↑ PSP settlement files, bank statements
```

### Core Components
| Component | Responsibility |
|---|---|
| Payment Service | Owns the payment state machine; the only writer of payment state |
| Ledger | Append-only double-entry records; balances are derived |
| Idempotency layer | Maps (merchant, key) to the outcome; replays duplicates |
| PSP Router / Adapters | Choose a PSP, call it, normalize results, circuit breakers |
| Risk Check | Synchronous fraud score with a strict time budget |
| Token Vault | Holds card data in an isolated, audited environment; the core sees tokens only |
| Outbox + Kafka | Reliable event publication from committed state |
| Webhook Dispatcher | At-least-once signed delivery with backoff |
| Reconciliation | Compares ledger, PSP reports and bank data; opens exceptions |

### Data Flow

**Create and capture a payment**
1. Merchant calls `POST /v1/payments` with `Idempotency-Key`. The service inserts the key (unique per merchant); a duplicate replays the stored result.
2. Create the `payments` row in `CREATED`, plus the outbox event, in one transaction.
3. Risk check (fail policy per merchant: block, review or allow if the scorer is slow).
4. Move to `AUTHORIZING` (conditional update on status and version), call the PSP with our `payment_id` as the PSP-side reference.
5. Success: `AUTHORIZED`. Capture follows (`CAPTURING` → `CAPTURED`) and the ledger transaction is posted atomically with the status change.
6. Outbox events fan out to webhooks and reporting.

**PSP timeout (the dangerous case)**
- If the call times out after the request was sent, the outcome is **unknown**. Set status `UNKNOWN`, never assume failure, never route to another PSP yet. Resolve by querying the PSP with our reference, or from its webhook; a reconciler polls on a schedule (for example 5 s, 30 s, 5 min) and escalates to the daily settlement comparison.

### Key Design Decisions
- **Double-entry ledger, append-only.** Every movement is balanced debits and credits; balances are computed, never edited. This gives auditability and makes reconciliation possible.
- **Money as integer minor units + currency code.** Never floats. Rounding rules are explicit.
- **Single-shard transactions.** Shard by `merchant_id` so a payment's status change and all its ledger entries commit in one local ACID transaction. No cross-shard 2PC on the hot path.
- **Per-shard system accounts.** A single global "platform fees" account would be a hot row for every payment. Keep per-shard fee and clearing accounts and aggregate them for reporting.
- **Idempotency everywhere.** Client key on every mutation; our own reference on PSP calls; event ids on webhooks. See [Idempotency & Saga](../../patterns/idempotency-and-saga/).
- **PSP failover only on definitive "not processed".** Never fail over on an ambiguous outcome: that is how double charges happen.

---

## Low-Level Design

### Data Models
```
payments (PostgreSQL, shard by merchant_id)
  id, merchant_id, amount_minor BIGINT, currency CHAR(3),
  status ENUM(CREATED, AUTHORIZING, AUTHORIZED, CAPTURING, CAPTURED,
              UNKNOWN, FAILED, VOIDED, REFUNDED, PARTIALLY_REFUNDED),
  psp, psp_ref, refunded_minor BIGINT DEFAULT 0, version INT,
  idempotency_key, created_at, updated_at
  UNIQUE (merchant_id, idempotency_key)

ledger_entries (append-only)
  id, tx_id, account_id, direction CHAR(1) CHECK ('D','C'),
  amount_minor BIGINT CHECK (amount_minor > 0), currency, created_at
  INDEX (account_id, created_at);  UNIQUE (tx_id, account_id, direction)

accounts
  id, type ENUM(merchant_payable, psp_clearing, platform_fees, refunds_reserve), merchant_id, shard, currency

outbox        (id, aggregate_id, type, payload, created_at, published_at NULL)
webhook_deliveries (event_id, endpoint, attempt, status, next_attempt_at)
reconciliation_items (source, ref, amount_minor, matched_payment_id, state)
```

### API Design
```
POST /v1/payments                      Header: Idempotency-Key (required)
{ "amount_minor": 10000, "currency": "USD",
  "payment_method_token": "tok_...", "capture": true,
  "metadata": {...}, "return_url": "..." }
→ 201 { "id": "...", "status": "CAPTURED" | "REQUIRES_ACTION" | "FAILED", ... }

POST /v1/payments/{id}/capture         Header: Idempotency-Key
POST /v1/payments/{id}/refunds         Header: Idempotency-Key   { "amount_minor": 3000 }
GET  /v1/payments/{id}
POST /v1/webhook-endpoints             → register merchant endpoint + signing secret
POST /internal/psp/{psp}/webhook       → inbound PSP events (signature verified)
```

### Component Deep-Dives

#### Payment state machine
```
CREATED → AUTHORIZING → AUTHORIZED → CAPTURING → CAPTURED → (PARTIALLY_)REFUNDED
              │              │
              ├─ UNKNOWN ────┘ (resolved to AUTHORIZED / FAILED by lookup or webhook)
              └─ FAILED / VOIDED
```
Each transition is a conditional update:
`UPDATE payments SET status=?, version=version+1 WHERE id=? AND status=? AND version=?`
A zero-row result means another actor moved it; re-read and decide. This also resolves races between a late PSP webhook and a retry.

#### Double-entry ledger
Capturing $100.00 with a 2.9% fee: debit `psp_clearing` 10,000; credit `merchant_payable` 9,710; credit `platform_fees` 290. Debits equal credits.

```python
import sqlite3

db = sqlite3.connect(":memory:")
db.executescript("""
CREATE TABLE ledger_entries (
  id INTEGER PRIMARY KEY, tx_id TEXT NOT NULL, account TEXT NOT NULL,
  direction TEXT NOT NULL CHECK (direction IN ('D','C')),
  amount_minor INTEGER NOT NULL CHECK (amount_minor > 0), currency TEXT NOT NULL);
CREATE UNIQUE INDEX one_posting ON ledger_entries (tx_id, account, direction);
""")

def post_transaction(tx_id, entries):
    """entries: [(account, 'D'|'C', amount_minor, currency)]. All or nothing; must balance per currency."""
    totals = {}
    for _, direction, amount, currency in entries:
        totals[currency] = totals.get(currency, 0) + (amount if direction == "D" else -amount)
    if any(v != 0 for v in totals.values()):
        raise ValueError(f"unbalanced transaction {tx_id}: {totals}")
    with db:                                   # replaying tx_id violates the unique index -> rolls back
        db.executemany(
            "INSERT INTO ledger_entries (tx_id, account, direction, amount_minor, currency) VALUES (?,?,?,?,?)",
            [(tx_id, a, d, amt, cur) for a, d, amt, cur in entries])

def balance(account):                          # credits minus debits; derived, never a mutable column
    (value,) = db.execute(
        "SELECT COALESCE(SUM(CASE direction WHEN 'C' THEN amount_minor ELSE -amount_minor END), 0) "
        "FROM ledger_entries WHERE account=?", (account,)).fetchone()
    return value
```
In production the same posting runs in the shard's PostgreSQL transaction together with the payment's status update, and an audit job asserts `SUM(D) = SUM(C)` per transaction and per day.

#### PSP routing and failover
- Route by cost, success rate, card brand and region.
- Circuit breaker per PSP. Fail over to the next PSP **only** when the first call definitively did not process the payment (connection refused, pre-authorization 4xx, breaker open).
- Send our `payment_id` as the PSP's reference so a lookup by reference always works.

#### Refunds
- Idempotent per refund key. `refunded_minor + requested ≤ captured` enforced with a conditional update, so two concurrent partial refunds cannot exceed the capture.
- Ledger: reverse entries (debit merchant payable, credit clearing) as a new transaction. Fees may not be returnable, so say what the reversal actually reverses.

#### Webhook delivery
- Written to the outbox with the state change, so there is no event without a state and no state without an event.
- Signed (HMAC) with a timestamp; retried with exponential backoff for up to ~3 days; each event carries a stable `event_id` so merchants can dedupe.

#### Reconciliation
- Three-way match: internal ledger vs PSP settlement report vs bank statement, by PSP reference.
- Categories: missing at PSP, missing internally, amount mismatch, timing difference (T+1/T+2 tolerance).
- Auto-heal known patterns; send the rest to an exception queue with an owner.

#### Guardrails / Safety Layer
- Per-merchant and per-card velocity limits to stop card testing.
- Amount and currency validation; reject malformed or negative values.
- Risk scoring before authorization (see [Fraud Detection](../../../ml-systems/cases/fraud-detection/)); the failure policy (block vs allow) is a merchant setting.

### Algorithms & Strategies
- **Idempotency:** key unique per merchant; request hash stored; replay returns the original response; concurrent duplicate gets 409. Expire after ~24 h.
- **Unknown-outcome handling:** `UNKNOWN` → scheduled lookups by reference → reconcile; never double-send.
- **Sharding:** by `merchant_id`. A very large merchant becomes a hot shard: give it a dedicated shard and per-shard system accounts. See [Sharding](../../patterns/sharding/).
- **Outbox:** state change and event in one commit; relay to Kafka. See [Message Queues](../../patterns/message-queues/).
- **Retries:** only on transient failures and only with the same idempotency key / reference.

### Security Design
- **PCI-DSS scope reduction:** card numbers are collected directly by the vault or the PSP's hosted fields; the core system handles tokens only. CVV is never stored. Vault runs in an isolated network with HSM-backed keys.
- AuthN: merchant API keys (hashed at rest), scoped and rotatable; AuthZ per merchant; mTLS to PSPs.
- 3-D Secure / SCA step-up when the issuer or regulation requires it.
- Encryption at rest and in transit; field-level encryption for PII; secrets in a manager.
- Immutable audit log of every state change and ledger posting.
- Rate limits per merchant and per card; see [Rate Limiting](../../patterns/rate-limiting/).

---

## Observability

### Metrics
| Metric | Type | Alert threshold |
|---|---|---|
| Authorization success rate (per PSP, per BIN) | Gauge | drop > 3 points |
| Payment API latency p99 | Histogram | > 3 s |
| PSP latency / timeout rate | Histogram / Counter | timeout > 1% |
| Payments in `UNKNOWN` and their age | Gauge | any older than 15 min |
| Ledger imbalance (audit job) | Gauge | **any non-zero** |
| Outbox lag / webhook failure rate | Gauge | lag > 30 s |
| Reconciliation exceptions | Gauge | growing |

### Logging
- Structured logs with payment id, merchant id, status transitions, PSP reference.
- Never log PAN, CVV or full tokens.

### Tracing
- Trace API → idempotency → risk → PSP → ledger → outbox. Keep 100% of failures and anything slower than 2 s.

### Alerting
| Alert | Threshold | Action |
|---|---|---|
| Ledger imbalance | any | Page immediately; freeze affected shard writes |
| UNKNOWN backlog | age > 15 min | Page; run lookup/reconcile |
| PSP degradation | success rate falling or timeouts > 1% | Shift routing, open breaker |

---

## Tradeoffs

| Decision | Chose | Sacrificed |
|---|---|---|
| Strong consistency in the ledger | Correct money, auditability | Availability/latency in partitions; regional active-passive |
| Shard by merchant | Local transactions | Big merchants are hot shards |
| Per-shard fee/clearing accounts | No global hot row | Aggregation needed for reporting |
| Fail over only on definitive failure | No double charges | Lower availability during ambiguous PSP failures |
| Outbox + at-least-once webhooks | Never lose events | Merchants must dedupe |
| Append-only ledger | Audit and replay | Corrections are new entries, never edits |
| Token vault | Small PCI scope | Extra component and hop |

---

## Failure Modes

| Failure | Cause | Fix |
|---|---|---|
| Double charge | Client retry, ambiguous PSP result | Idempotency key + PSP reference + resolve `UNKNOWN` before any re-send |
| Lost response | Network drop after success | Replay stored response for the same key |
| PSP timeout | Slow/failed PSP | `UNKNOWN`, lookup by reference, reconcile; do not fail over blindly |
| Ledger imbalance | Bug or partial write | Single transaction posting; audit job; alert and freeze |
| Race on refund/capture | Concurrent requests | Conditional updates on status and version; sum limits |
| Webhook storm / merchant down | Endpoint failing | Backoff, per-endpoint circuit breaker, replay UI |
| Hot shard | One huge merchant | Dedicated shard; split by sub-account |
| Settlement mismatch | Timing, fees, missing records | Reconciliation categories and exception queue |
| Duplicate PSP webhook | Provider retries | Dedupe by PSP event id; state machine ignores stale transitions |

---

## Patterns Used
- [Idempotency & Saga](../../patterns/idempotency-and-saga/) — mandatory Idempotency-Key on every mutation; capture and refund as compensatable steps; unknown PSP outcomes resolved before any retry
- [Message Queues](../../patterns/message-queues/) — transactional outbox publishes payment events to webhook delivery and downstream consumers
- [Rate Limiting](../../patterns/rate-limiting/) — per-merchant API limits; per-card attempt limits against card testing
- [Sharding](../../patterns/sharding/) — shard by merchant_id so a payment's ledger entries commit in one local transaction; per-shard fee and clearing accounts avoid a global hot row

---

## Interview Tips

### What Interviewers Expect
- Idempotency keys end to end, including toward the PSP
- Double-entry ledger and why balances are derived
- What you do when the PSP call times out (unknown ≠ failed)
- Reconciliation, because external systems disagree with you

### Common Follow-ups
- Why not a distributed transaction across ledger and PSP? The PSP is external; you cannot enlist it in 2PC. Use state + idempotency + reconciliation.
- How do you avoid a hot platform-fee account? Per-shard accounts, aggregate on read.
- Exactly-once webhooks? Impossible; at-least-once with event ids.
- How do you handle chargebacks? Reverse ledger entries via new transactions, with their own reason codes and state.
