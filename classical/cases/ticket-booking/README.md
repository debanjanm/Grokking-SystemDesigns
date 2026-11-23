# Ticket Booking (Ticketmaster / BookMyShow)

Design a system that sells reserved-seat tickets for events, including a flash on-sale where 1M people compete for 50K seats, without ever selling the same seat twice.

---

## Requirements

### Functional Requirements
- Browse events and see a live seat map
- Select up to 8 seats; hold them for a few minutes while the user pays
- Pay, confirm and receive tickets; release seats if payment fails or time runs out
- Fair access during high-demand on-sales (virtual waiting room)
- Cancellations release seats back to inventory

### Non-Functional Requirements
- Latency: seat hold < 200 ms p99; seat map fresh within ~1–2 s
- Availability: 99.9% for browsing; **booking prefers correctness over availability**
- Consistency: a seat is never sold twice (strong consistency per seat)
- Security & Privacy: bot resistance, per-account purchase caps; payment data handled by the payment system
- Scalability: 10M DAU browsing; one event may see 1M users for 50K seats

### Out of Scope
- Seat-map authoring and pricing engines
- Secondary resale marketplace
- General-admission-only events (variant noted in Interview Tips)

---

## Back-of-Envelope Estimation

### Traffic Estimation
| Metric | Value |
|---|---|
| Browsing | 10M DAU × 20 page views = 200M/day ≈ 2.3K/s avg, ~23K/s peak |
| Hot on-sale | 1M users, 50K seats (20 users per seat) |
| Admission rate (waiting room) | 2,000 users/s → the 1M queue drains in 500 s (~8 min) |
| Hold attempts on the hot event | ~3 per admitted user → ~6,000/s |

### Storage Estimation
| Metric | Value |
|---|---|
| Seat rows | 100K events/year × 5K seats × ~100 B ≈ 50 GB/year |
| Orders/tickets | 100M tickets/year × ~500 B ≈ 50 GB/year |
| Event/venue metadata | small |

### Memory Estimation
| Metric | Value |
|---|---|
| Seat-map snapshot (2 bits per seat × 50K) | 12.5 KB per event |
| Waiting-room queue (1M entries × ~100 B) | ~100 MB |
| Hot-event holds in cache | small |

### Bandwidth Estimation
| Metric | Value |
|---|---|
| 200K viewers polling every 5 s | 40K req/s |
| Raw seat states (1 byte/seat = 50 KB) | 40K × 50 KB = 2 GB/s |
| Bitmap snapshot (12.5 KB) | 40K × 12.5 KB = 500 MB/s ≈ 4 Gbps |
| Origin load with a 1 s CDN TTL | ~1 request/s per event (the CDN absorbs the rest) |

---

## High-Level Design

### Architecture Style
**Protect a small, strongly consistent core with a queue in front.** The booking core (seat inventory + orders) is a sharded SQL database that must never oversell. Everything else (browsing, seat maps, waiting room, notifications) is cached, queued or asynchronous so the core only sees controlled load.

### Architecture Diagram
```
Client ──▶ CDN (event pages, waiting-room page, seat-map snapshot, 1 s TTL)
   │
   ▼
Virtual Waiting Room (Redis sorted set per event)  ── admits N users/s, issues signed admit token
   │  token (event_id, user_id, exp)
   ▼
API Gateway (verify token, per-account / per-IP limits)
   ▼
Booking Service
   ├── Seat Inventory (SQL, sharded by event_id)  ◀── source of truth; conditional UPDATE holds
   ├── Order Service (saga: hold → pay → confirm → issue)
   │       └──▶ Payment Service                      [payment-system]
   ├── Seat-map Snapshotter (every ~1 s → bitmap → Redis/CDN)
   ├── Hold Expiry Sweeper (backstop; releases expired holds)
   └── Kafka: order/seat events → ticket issuance (PDF/QR) · email via Notification Service · analytics
```

### Core Components
| Component | Responsibility |
|---|---|
| Virtual Waiting Room | Turn a stampede into a steady, fair trickle |
| Seat Inventory | Per-seat state with atomic hold/confirm/release |
| Order Service | Orchestrates the saga and idempotent retries |
| Seat-map Snapshotter | Cheap, slightly stale view for the crowd |
| Hold Expiry Sweeper | Releases holds that nobody reclaimed lazily |
| Payment Service | Charges and refunds (separate system) |
| Notification Service | Confirmation emails/push |

### Data Flow
1. User opens the on-sale page (CDN) and joins the waiting room; a verified account gets one queue entry.
2. The room admits users at a controlled rate and issues a short-lived signed token.
3. The user loads the seat map (snapshot), picks seats, and calls `POST /holds`.
4. **Hold:** one atomic, all-or-nothing update marks the seats `HELD` with an expiry. The user has ~8 minutes.
5. **Pay:** the order moves to `PENDING_PAYMENT`; the hold is extended to cover the payment attempt, and the Payment Service charges.
6. **Confirm:** a conditional update turns the seats `SOLD` if they are still held by this user; the order becomes `CONFIRMED` and tickets are issued asynchronously.
7. If payment fails, the user abandons, or the hold expires, seats return to `AVAILABLE` (compensation).

### Key Design Decisions
- **The database decides, with one conditional UPDATE per seat.** Faster layers (Redis, caches) only improve UX; they never grant ownership.
- **Holds with expiry (a semantic lock).** Inventory has a `HELD` state so a seat is not sold while payment is in flight, and not stuck forever if the user leaves.
- **All-or-nothing multi-seat holds in a fixed order.** Seats are locked in ascending `seat_id`, so two buyers wanting overlapping sets cannot deadlock, and a group never ends up with half its seats.
- **Waiting room protects the core.** A million simultaneous hold attempts would melt any database; admission pacing is the main scaling tool, with fairness as a product feature.
- **Shard by `event_id`.** An event's seats are contended together, so they belong on one shard. A hot on-sale gets pre-scaled or a dedicated shard so it cannot hurt other events. See [Sharding](../../patterns/sharding/).
- **Use the database clock.** Expiry compares `hold_expires_at` with the database's `now()`, never app-server clocks (skew would let two buyers both think they hold a seat).

---

## Low-Level Design

### Data Models
```
seats (PostgreSQL, shard by event_id)
  event_id, seat_id, section, price_tier,
  status ENUM(AVAILABLE, HELD, SOLD), held_by, hold_expires_at, version
  PRIMARY KEY (event_id, seat_id)

orders
  order_id PK, event_id, user_id, status ENUM(PENDING_PAYMENT, CONFIRMED, CANCELLED, EXPIRED, REFUNDED),
  amount_minor, idempotency_key, created_at
  UNIQUE (user_id, idempotency_key)

tickets   -- defense in depth against overselling
  ticket_id, order_id, event_id, seat_id, status ENUM(VALID, VOID)
  UNIQUE (event_id, seat_id) WHERE status = 'VALID'

waiting_room (Redis)
  ZSET  wr:{event_id}   member=user_id, score=queue position score
  admitted token: signed JWT {event_id, user_id, exp}
```

### API Design
```
POST /v1/events/{id}/queue            → { position_estimate, queue_token }
GET  /v1/events/{id}/queue/status     → { state: waiting|admitted, admit_token?, eta_seconds }
GET  /v1/events/{id}/seatmap          → snapshot bitmap (CDN-cached ~1 s)
POST /v1/holds       Header: Idempotency-Key, Authorization: admit_token
{ "event_id": 1, "seat_ids": [101, 102] }   → 201 { hold_id, expires_at } | 409 { unavailable: [102] }
POST /v1/orders      Header: Idempotency-Key   { "hold_id": "..." }   → payment intent
POST /v1/orders/{id}/confirm                                         → issued tickets (async)
DELETE /v1/holds/{id}                                                → release early
```

### Component Deep-Dives

#### Atomic seat hold
All-or-nothing, in sorted order, with expired holds reclaimed lazily and the same user's retry accepted (idempotent):

```python
import sqlite3

SCHEMA = """CREATE TABLE seats (
  event_id INTEGER, seat_id INTEGER, status TEXT DEFAULT 'AVAILABLE',
  held_by TEXT, hold_expires_at REAL, PRIMARY KEY (event_id, seat_id))"""

def hold_seats(db, event_id, seat_ids, user, now, ttl=480):
    db.execute("BEGIN IMMEDIATE")                     # Postgres: SELECT ... ORDER BY seat_id FOR UPDATE
    try:
        for seat_id in sorted(seat_ids):              # fixed order => no deadlocks between buyers
            changed = db.execute(
                "UPDATE seats SET status='HELD', held_by=?, hold_expires_at=? "
                "WHERE event_id=? AND seat_id=? AND "
                "(status='AVAILABLE' OR (status='HELD' AND (hold_expires_at < ? OR held_by = ?)))",
                (user, now + ttl, event_id, seat_id, now, user)).rowcount
            if changed == 0:                          # someone else owns this seat
                db.execute("ROLLBACK")
                return False
        db.execute("COMMIT")
        return True
    except Exception:
        db.execute("ROLLBACK")
        raise

def confirm_seats(db, event_id, seat_ids, user):
    """Turn held seats into sold. No expiry check by design: if nobody else took the seat
    (held_by is still this user), the sale is valid even if the hold timer just passed."""
    db.execute("BEGIN IMMEDIATE")
    marks = ",".join("?" * len(seat_ids))
    changed = db.execute(
        f"UPDATE seats SET status='SOLD' WHERE event_id=? AND seat_id IN ({marks}) "
        "AND status='HELD' AND held_by=?", (event_id, *seat_ids, user)).rowcount
    if changed != len(seat_ids):
        db.execute("ROLLBACK")
        return False
    db.execute("COMMIT")
    return True
```
In production `now` is the database's `now()`; in PostgreSQL lock the seats first with `SELECT ... WHERE seat_id = ANY(:ids) ORDER BY seat_id FOR UPDATE`, then update.

#### Payment saga and the expiry race
```
hold seats ──▶ create order ──▶ extend hold to cover payment ──▶ charge ──▶ confirm seats ──▶ issue tickets
   │ fail: nothing to undo        │                                │ fail → release seats       │ retry forward
                                                                    └ confirm fails (seat lost) → refund
```
- Extending the hold at payment start (`hold_expires_at = max(current, now + payment_timeout)`) makes the race rare.
- If confirm still loses (the hold expired and another buyer took the seat), **compensate**: refund through the Payment Service, mark the order `EXPIRED`/`REFUNDED`, and notify the user. See [Idempotency & Saga](../../patterns/idempotency-and-saga/).
- Every step carries an idempotency key, so retries cannot double-charge or double-issue.

#### Virtual waiting room
```
join:  score = open_time + random() × W   for arrivals in the first W seconds (lottery window)
       score = arrival_time               afterwards (first come, first served)
admit: every second, ZPOPMIN k   (k = admission rate), issue signed tokens (~15 min expiry)
adapt: lower k when holds/second or DB latency rise; raise it when inventory is moving slowly
```
Treating the first seconds as simultaneous (a random order) stops bots with faster networks from winning purely on speed. The position shown to users is an estimate (`ZRANK`).

#### Seat map at scale
- The snapshotter builds a 2-bit-per-seat bitmap (12.5 KB for 50K seats) every ~1 s and publishes it; the CDN caches it with a 1-second TTL. 200K viewers cost the origin about one request per second per event.
- The view can be a second out of date; a stale click simply gets `409` and the UI refreshes. Ownership is still decided only by the database.
- Optional: push deltas over SSE/WebSocket for the busiest events.

#### Hold expiry
- **Lazy:** an expired `HELD` seat counts as available the next time anyone tries to hold it (the `hold_expires_at < now` clause).
- **Sweeper:** a background job flips long-expired holds to `AVAILABLE` so the seat map and counters stay accurate.

#### Guardrails / Safety Layer
- Verified account required to join; one queue entry per account; per-account and per-IP purchase caps (≤ 8 tickets per event).
- Challenge (CAPTCHA/device attestation) at queue join, not on every request.
- Hold-rate limits per user so scripted clients cannot lock seats without buying.
- All limits enforced at the gateway; see [Rate Limiting](../../patterns/rate-limiting/).

### Algorithms & Strategies
- **Concurrency control:** conditional UPDATE with state predicate (optimistic, no long locks), ordered locking for multi-seat requests, `UNIQUE ... WHERE status='VALID'` on tickets as a final guard against oversell.
- **Caching:** seat-map snapshots and event pages cached; inventory never. See [Caching](../../patterns/caching/).
- **Async work:** ticket PDFs/QRs, emails and analytics come off Kafka after confirmation. See [Message Queues](../../patterns/message-queues/).
- **Hot-event handling:** pre-scale the event's shard, pre-warm caches, pre-sign nothing that depends on admission.

### Security Design
- Admit tokens are signed, short-lived, bound to `event_id` and `user_id`; the gateway rejects tokens it did not issue.
- Ticket QR codes carry a signed, rotating payload so screenshots cannot be reused.
- Payment data never touches this service (tokens only; see the Payment System).
- Anti-bot signals: account age, device fingerprint, velocity; rate limits on joins and holds.

---

## Observability

### Metrics
| Metric | Type | Alert threshold |
|---|---|---|
| Hold success rate / conflict rate | Gauge | success collapses or conflicts explode |
| Hold latency p99 | Histogram | > 200 ms |
| Active holds / expired-unreleased holds | Gauge | sweeper lag |
| Waiting-room length and admit rate | Gauge | admit rate < target |
| Oversell checks (SOLD seats vs valid tickets) | Gauge | **any mismatch** |
| Payment failure and refund-after-hold-loss rate | Counter | rising |
| Seat-map staleness | Gauge | > 3 s |

### Logging
- Hold/confirm/release events with `event_id`, `seat_ids`, `user_id` hash, outcome, latency.

### Tracing
- Trace queue join → admit → hold → payment → confirm → issue. Keep 100% for failed confirms and refunds.

### Alerting
| Alert | Threshold | Action |
|---|---|---|
| Oversell detected | any | Page; freeze the event; reconcile |
| DB latency on hot shard | p99 > 100 ms | Lower admission rate; scale shard |
| Sweeper behind | expired holds > N | Restart sweeper; investigate |

---

## Tradeoffs

| Decision | Chose | Sacrificed |
|---|---|---|
| DB as source of truth | Never oversell | Throughput per event bounded by one shard (managed by the waiting room) |
| Optimistic conditional update | No long-held locks | Retries on conflict |
| Seat holds with expiry | No sale mid-payment; no stuck seats | A held seat looks unavailable to others for minutes |
| Lottery window then FIFO | Fairness against bots | Users cannot buy their way to the front by being fast |
| 1 s stale seat map | Origin protected, cheap | Users sometimes click taken seats |
| Waiting room | Core protected | Added friction; users wait |

---

## Failure Modes

| Failure | Cause | Fix |
|---|---|---|
| Oversell | Race, bug, cache trusted as truth | Conditional UPDATE guard; unique ticket constraint; reconcile job |
| Leaked holds | User vanished | Lazy expiry plus sweeper |
| Payment succeeds after hold lost | Expiry race | Extend hold at payment start; on lost confirm, refund (saga compensation) |
| Database melts | Stampede | Waiting room, rate limits, pre-scaling |
| Duplicate submit | Double click, retry | Idempotency keys on holds, orders and confirm |
| Partial group hold | Concurrent buyers on overlapping seats | All-or-nothing transaction in fixed seat order |
| Stale seat map | Snapshot lag | Acceptable; show a clear conflict message and refresh |
| Bots buy out the event | Scripted clients | Verified accounts, caps, challenges, lottery window |
| Clock skew | App-server clocks disagree | Use the database clock for all expiry decisions |

---

## Patterns Used
- [Caching](../../patterns/caching/) — seat-map snapshots cached at the CDN with a ~1 s TTL; inventory stays the source of truth
- [Idempotency & Saga](../../patterns/idempotency-and-saga/) — hold → pay → confirm as a saga; a refund compensates a confirm that lost its seat
- [Message Queues](../../patterns/message-queues/) — order and seat events feed ticket issuance, email and analytics asynchronously
- [Rate Limiting](../../patterns/rate-limiting/) — waiting-room admission rate, plus per-account and per-IP purchase caps
- [Sharding](../../patterns/sharding/) — seat inventory sharded by event_id; a hot on-sale gets a dedicated shard

---

## Interview Tips

### What Interviewers Expect
- A clear answer to "how do you prevent two people buying the same seat?" (atomic conditional update, not a cache)
- Hold/expiry semantics and what happens when payment finishes after the hold expires
- A plan for the flash-sale stampede (waiting room, admission control)
- Where caching is allowed (views) and where it is not (ownership)

### Common Follow-ups
- Pessimistic vs optimistic vs queue-per-event? Pessimistic row locks work but hold locks across slow steps; optimistic conditional updates are short; a per-event single-writer queue serializes everything and is simplest to reason about but caps throughput.
- General admission events? Replace seats with a counter: `UPDATE inventory SET remaining = remaining - :n WHERE remaining >= :n`, same hold/expire idea.
- How do you scale beyond one shard per event? Split the event into sections, each owning its seats, and route the user by section.
- How do you tell users where they are in line? Approximate rank and an ETA from the admission rate.
