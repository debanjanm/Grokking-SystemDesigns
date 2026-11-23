# Pattern: Idempotency & Saga

Make retries safe (idempotency) and keep multi-service workflows consistent without a global transaction (saga).

---

## What It Is

Networks fail in the middle: the request succeeded but the response was lost, so the client retries. Message systems redeliver. Both are normal, and both cause **duplicate effects** (double charge, double booking) unless operations are idempotent.

A workflow that spans several services cannot use one ACID transaction. A **saga** splits it into local transactions, each with a **compensating action** that undoes it, and runs the compensations if a later step fails.

- **Idempotency:** doing the same operation N times has the same effect as once.
- **Saga:** forward steps + compensations = eventual consistency with a defined way back.

---

## When to Use

| Use | Avoid |
|---|---|
| Any write that can be retried (payments, orders, sends) | Reads and naturally idempotent operations (`PUT x=5`) |
| Consumers of at-least-once queues | A single-database workflow (use one ACID transaction) |
| Workflows across services/databases that own their own data | Steps that cannot be undone and need all-or-nothing (use 2PC if you truly can, or redesign) |
| Long-running business processes (hold → pay → confirm) | Compensation is meaningless (you cannot "unsend" an email; mark it and apologize) |

---

## Core Concepts

### Idempotency key
The client generates a unique key (UUID) **per logical operation** and sends the same key on every retry. The server stores the key with the outcome and replays that outcome for duplicates.

Rules:
- **Scope** keys (per merchant/user) so tenants cannot collide.
- **Fingerprint** the request body. Same key with a different body is a client bug: reject (422).
- **Concurrent duplicates:** second request sees `IN_PROGRESS`: return 409 (or wait), do not run the work twice.
- **Expire** keys after your retry horizon (commonly around a day).
- Natural idempotency is free where it exists: `PUT`/`DELETE`, unique business keys (`order_id`), conditional updates (`WHERE version = ?`).

### Saga: orchestration vs choreography

| | Orchestration | Choreography |
|---|---|---|
| Control | Central orchestrator tells each service what to do | Services react to each other's events |
| Visibility | One place shows state and history | Flow is implicit across services |
| Coupling | Services know the orchestrator | Services know each other's events |
| Best for | Business-critical flows (payments, bookings) | Simple, short chains |

### Saga vs two-phase commit (2PC)

| | 2PC | Saga |
|---|---|---|
| Atomicity | All-or-nothing, locks held across services | Eventually consistent, no cross-service locks |
| Availability | Coordinator/participant failure blocks everyone | Each step is a local transaction |
| Isolation | Strong | **None**: other requests can see intermediate states |
| Fits | Closed systems on one database/cluster | Microservices, third-party APIs |

### Step types
- **Compensatable steps:** before the point of no return; each has an undo (release seat, void authorization).
- **Pivot step:** the one that decides the outcome (capture the payment).
- **Retryable steps:** after the pivot; must eventually succeed, so retry forward (issue the ticket, send the receipt), never roll back.

### Lack of isolation: countermeasures
A saga's intermediate state is visible. Typical defenses:
- **Semantic locks:** mark records `PENDING`/`HELD` so others treat them as unavailable.
- **Commutative updates:** design operations so order does not matter.
- **Re-read before write:** verify the value is still what you assumed (`WHERE status='HELD' AND held_by=?`).

---

## Architecture

```
Client ──(Idempotency-Key)──▶ API ──▶ idempotency store (unique key)
                                      │ first time: run workflow, store response
                                      └ repeat: replay stored response

Saga orchestrator (state persisted after every step)
   step 1: reserve seat   ── compensate: release seat
   step 2: authorize card ── compensate: void authorization
   step 3: capture        ◀── pivot
   step 4: issue ticket   ── retry until done (no rollback)
   failure before pivot → run compensations in reverse order
```

---

## Implementation Details

### Idempotency store
```python
import hashlib, json, sqlite3

db = sqlite3.connect(":memory:")
db.execute("""CREATE TABLE idempotency (
    scope TEXT, key TEXT, request_hash TEXT, status TEXT, response TEXT,
    PRIMARY KEY (scope, key))""")

def handle(scope, key, request, work):
    h = hashlib.sha256(json.dumps(request, sort_keys=True).encode()).hexdigest()
    try:
        db.execute("INSERT INTO idempotency VALUES (?,?,?,?,NULL)", (scope, key, h, "IN_PROGRESS"))
        db.commit()
    except sqlite3.IntegrityError:                       # key already seen
        req_hash, status, response = db.execute(
            "SELECT request_hash, status, response FROM idempotency WHERE scope=? AND key=?",
            (scope, key)).fetchone()
        if req_hash != h:
            return 422, "key reused with a different request"
        if status == "IN_PROGRESS":
            return 409, "request in progress"
        return 200, json.loads(response)                 # replay the stored outcome
    result = work(request)
    db.execute("UPDATE idempotency SET status='DONE', response=? WHERE scope=? AND key=?",
               (json.dumps(result), scope, key))
    db.commit()
    return 200, result
```
Caveats:
- If `work` writes to the **same database**, run insert + work + update in one transaction, so a crash leaves nothing behind.
- If `work` calls an external system (a payment provider), a crash can leave `IN_PROGRESS` forever. Store a lease/timeout, and forward your own idempotency key or reference to the provider so a retry resolves instead of repeating.

### Saga orchestrator with compensations
```python
def run_saga(steps, ctx, log, max_retries=3):
    """steps: list of (name, action, compensate). Compensations run in reverse on failure."""
    done = []
    for name, action, compensate in steps:
        try:
            action(ctx)
        except Exception as exc:
            log.append(f"FAILED {name}: {exc}")
            for done_name, comp in reversed(done):
                for attempt in range(max_retries + 1):
                    try:
                        comp(ctx)
                        log.append(f"COMPENSATED {done_name}")
                        break
                    except Exception:
                        if attempt == max_retries:
                            log.append(f"STUCK {done_name}")
                            raise                         # page a human; saga is not finished
            return "ROLLED_BACK"
        done.append((name, compensate))
        log.append(f"DONE {name}")
    return "COMPLETED"
```
A real orchestrator persists its state after every step (a database row, or a durable-execution engine such as Temporal), so a crash resumes instead of restarting. It also adds backoff between compensation retries.

### Compensation rules
- Compensations must be **idempotent** (they will be retried) and **retryable until they succeed**.
- They semantically undo, not time-travel: a refund does not return processing fees; an email cannot be unsent. Document what "undo" means.
- A compensation that can fail permanently needs an alert and a manual queue.

---

## Tradeoffs

| Decision | Chose | Sacrificed |
|---|---|---|
| Saga over 2PC | Availability, no cross-service locks | Isolation; temporary inconsistency |
| Orchestration | Visibility, easier reasoning | Central component to build and keep available |
| Idempotency store | Safe retries | An extra write on the hot path; storage with TTL |
| Short key TTL | Small store | Late retries after expiry would repeat the effect |
| Retry forward after pivot | Completes the business transaction | Steps must be designed to be retryable |

---

## Common Pitfalls

| Pitfall | Fix |
|---|---|
| Recording the key only after the work finishes | Insert the key first (unique constraint), then work |
| Same key accepted with a different body | Store and compare a request fingerprint |
| Server generates the idempotency key | Client must generate it so retries reuse it |
| Compensation not idempotent | Key compensations by saga id + step |
| Forgetting the "in between" state | Add `PENDING`/`HELD` states and treat them as unavailable |
| Assuming the saga is atomic | Anything can read intermediate state; design for it |
| Retrying non-retryable errors | Classify: transient → retry, permanent → compensate |
| Unknown outcome treated as failure | On timeout, query the other side or reconcile before compensating |

---

## Used In
- [Uber](../../cases/uber/) — the fare charge is keyed by trip_id so a retried trip completion cannot double-charge
- [Payment System](../../cases/payment-system/) — mandatory Idempotency-Key on every mutation; capture and refund as compensatable steps; unknown PSP outcomes resolved before any retry
- [Ticket Booking](../../cases/ticket-booking/) — hold → pay → confirm as a saga; a refund compensates a confirm that lost its seat
- [Notification Service](../../cases/notification-service/) — producer idempotency key plus a content-hash window suppress duplicate sends
- [Chat System](../../cases/chat-system/) — client-generated msg_id makes send retries safe; recipients dedupe on it

---

## Tools & Implementations
| Tool | Notes |
|---|---|
| Temporal / Cadence | Durable workflow engines; sagas as code |
| AWS Step Functions | Managed state machines with retry/catch |
| Camunda / Zeebe | BPMN-based orchestration |
| Postgres unique constraints | Simplest idempotency store |
| Redis `SET NX` | Fast duplicate guard (pair with durable store for results) |
