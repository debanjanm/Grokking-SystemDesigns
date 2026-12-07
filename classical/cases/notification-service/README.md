# Notification Service

Design a platform that sends push, SMS and email notifications for many producer services, honoring user preferences, with reliable delivery and per-channel provider failover.

---

## Requirements

### Functional Requirements
- Send notifications over push (APNs/FCM), SMS and email, plus in-app
- Producers call one API with a template and parameters; the platform renders per channel and locale
- Respect user preferences: channel opt-outs, category mutes, quiet hours, frequency caps
- Priority classes: critical (OTP, security), transactional, bulk/marketing
- Scheduled and timezone-aware sends; large campaigns to a segment
- Retry transient failures; fail over between providers
- Track status: queued, sent, delivered, failed, suppressed; handle bounces and unsubscribes

### Non-Functional Requirements
- Latency: critical p99 < 5 s end to end; transactional < 30 s; bulk best-effort
- Availability: 99.99% on the intake API; sending degrades gracefully when a provider fails
- Consistency: at-least-once sending with duplicate suppression; status is eventually consistent
- Security & Privacy: consent respected (GDPR/TCPA); no sensitive content in push payloads; producers cannot exceed their quotas
- Scalability: 1.5B notifications/day, campaign bursts of 100M in 10 minutes

### Out of Scope
- Building the SMS/email delivery networks (use providers)
- Message authoring UI and analytics dashboards
- Two-way messaging (replies)

---

## Back-of-Envelope Estimation

### Traffic Estimation
| Metric | Value |
|---|---|
| Users | 500M, ~3 notifications/user/day → 1.5B/day |
| Average rate | 1.5B ÷ 86,400 ≈ 17.4K/s |
| Campaign burst | 100M in 10 min ≈ 167K/s → design peak 200K/s |
| Channel mix | Push 1.35B, email 145M, SMS 5M (mostly OTP) |

### Storage Estimation
| Metric | Value |
|---|---|
| Notification record | ~500 B |
| Per day | 1.5B × 500 B = 750 GB |
| Retained 90 days | 67.5 TB |
| Device tokens | 500M users × 2 devices × 200 B ≈ 200 GB |
| Preferences | 500M × 500 B ≈ 250 GB (hot subset cached) |

### Memory Estimation
| Metric | Value |
|---|---|
| Preference + token cache (hot 10%) | ~45 GB |
| Frequency counters (active users × categories) | a few GB |
| Idempotency keys (24 h) | 1.5B × ~100 B ≈ 150 GB (sharded) |

### Bandwidth Estimation
| Metric | Value |
|---|---|
| Intake at peak (200K/s × 1 KB) | ~200 MB/s |
| Kafka partitions at ~10 MB/s each | ≥ 20 per hot topic |

### Cost Estimation
Illustrative list prices; verify with your providers.

| Channel | Volume/day | Unit price | Cost/day |
|---|---|---|---|
| Push | 1.35B | ~free | infra only |
| Email | 145M | ~$0.0001 | ~$14.5K |
| SMS | 5M | ~$0.01 | ~$50K |

SMS is about 0.3% of volume but roughly 78% of provider spend. Route OTPs to push or email where acceptable and cap SMS per user.

---

## High-Level Design

### Architecture Style
**Event-driven pipeline with priority-isolated queues.** Intake is a thin synchronous API; everything after it is asynchronous Kafka stages, so a slow provider or a huge campaign cannot block critical messages.

### Architecture Diagram
```
Producers (services, campaign tool, cron)
   ↓ POST /v1/notifications   (Idempotency-Key, producer quota check)
Notification API ── validate · authenticate · dedupe · persist · enqueue → 202
   ↓
Kafka: notif.critical │ notif.transactional │ notif.bulk      (separate topics + consumer groups)
   ↓
Orchestrator workers
   ├── Preference & Policy:  opt-outs · quiet hours (user tz) · frequency caps · channel choice
   ├── Template Renderer:    locale · variables · per-channel format
   └── Router ──▶ push.out │ sms.out │ email.out
                      ↓
Channel Workers (token bucket per provider) → Provider Adapters
      push: APNs, FCM    sms: provider A / B    email: ESP A / B
      ↓ transient failure                ↓ provider callbacks / webhooks
   retry topics (1 m → 10 m → 1 h) → DLQ     Status Processor → status store, metrics,
                                              token pruning, bounce/unsubscribe → preferences
Scheduler (delayed + timezone sends)    Campaign Service (segment → chunks → throttled enqueue)
```

### Core Components
| Component | Responsibility |
|---|---|
| Notification API | Authenticate producer, enforce quota, dedupe, persist, enqueue, return 202 |
| Priority topics | Isolate OTPs from bulk traffic (separate partitions and consumers) |
| Preference & Policy | Single place that decides whether and where to send |
| Template Renderer | Localized, per-channel content from template + params |
| Channel Workers | Rate-limited calls to providers; classify errors; retry |
| Provider Adapters | Normalize provider APIs; failover pairs per channel |
| Status Processor | Consume provider callbacks; update status; prune dead tokens |
| Scheduler | Delayed, recurring and timezone-based sends |
| Campaign Service | Expand a segment into chunked, throttled sends |

### Data Flow
1. A producer posts a notification with an `Idempotency-Key`. The API checks the producer's quota, dedupes, stores the record as `queued`, and publishes to the priority topic matching its class. It returns `202` immediately.
2. An orchestrator worker consumes it, loads preferences (cached), and applies policy: opted out? muted category? quiet hours? frequency cap reached? Suppressed messages are recorded as `suppressed` with a reason.
3. The renderer produces per-channel content. The router publishes one message per chosen channel.
4. A channel worker takes a token from that provider's bucket, calls the provider, and records `sent` with the provider's message id.
5. Transient failure → retry topic with backoff; permanent failure → `failed` (and prune the token or mark the number invalid); retries exhausted → DLQ.
6. Provider callbacks (delivered, bounced, unsubscribed, token invalid) update status and preferences.

### Key Design Decisions
- **Priority isolation by topic.** A 100M-user campaign sits on `notif.bulk`; OTPs on `notif.critical` have their own partitions, consumers and provider capacity. Sharing one queue would let bulk traffic delay logins.
- **Preferences enforced centrally.** Individual producers cannot forget to check opt-outs or quiet hours.
- **At-least-once with dedupe.** Exactly-once across third-party providers is impossible; suppress duplicates with an idempotency key and a content-hash window, and accept rare repeats.
- **Provider failover per channel.** Two SMS and two email providers behind one adapter interface; fail over on health, not on every error.
- **Collapse keys.** For repeated events ("5 new likes") use APNs/FCM collapse ids so the device shows one.

---

## Low-Level Design

### Data Models
```
notifications (Cassandra)
  PK: (user_id)   clustering: (notif_id timeuuid DESC)
  channel, template_id, category, priority, status
    ENUM(queued, suppressed, sent, delivered, failed, dead), reason,
  provider, provider_msg_id, created_at, updated_at, ttl

idempotency (Redis / DynamoDB)
  key: "{producer_id}:{idempotency_key}" → notif_id        TTL 24 h

preferences (DynamoDB / PostgreSQL)
  user_id, channel_opt_in{push,sms,email}, muted_categories[], quiet_hours{start,end}, tz

device_tokens
  user_id → [{token, platform, last_seen, app_version}]    # pruned on provider "invalid token"

templates
  (template_id, locale, channel, version) → body, subject, required_params

frequency counters (Redis)
  key: "freq:{user_id}:{category}:{yyyymmdd}" → INCR, TTL 48 h

scheduled (Cassandra)
  PK: (minute_bucket)  clustering: (notif_id)   # a sweeper drains each due minute into the API
```

### API Design
```
POST /v1/notifications            Header: Idempotency-Key
{ "user_id": "u123" | "audience": {segment_id},
  "template_id": "order_shipped", "params": {...},
  "category": "orders", "priority": "transactional",
  "channels": ["push","email"],          # optional hint; policy decides
  "send_at": "2026-12-01T09:00:00",      # optional; local time if "tz": "user"
  "collapse_key": "order-123", "ttl_seconds": 3600 }
→ 202 { "notification_id": "..." }

GET  /v1/notifications/{id}               → status + per-channel attempts
POST /v1/campaigns                        → { segment_id, template_id, send_window, rate }
PUT  /v1/users/{id}/preferences
POST /v1/devices                          → register or refresh a push token
POST /v1/provider-callbacks/{provider}    → signed webhook from providers
```

### Component Deep-Dives

#### Priority and starvation
- Three topics with separate consumer groups and worker pools. Critical has reserved capacity even when bulk is saturated.
- Campaigns enter through the Campaign Service, which expands a segment into chunks of ~10K recipients and enqueues them at a configured rate, so a campaign cannot flood the topic.

#### Retry policy
- Classify errors: **permanent** (invalid token, unreachable number, hard bounce) → no retry; **transient** (timeouts, 5xx, 429) → retry.
- Backoff: `delay = random(0, min(cap, base × 2^attempt))` (full jitter); honor `Retry-After`.
- Retry topics at 1 min, 10 min, 1 h; then DLQ with an alert. A message never blocks a partition.
- A timeout after the provider may have accepted an SMS can cause a duplicate on retry. Use the provider's client reference id where supported, otherwise accept at-least-once.

#### Provider failover
- Health per provider (error rate, latency) from callbacks and send results. A circuit breaker opens at a threshold and traffic shifts to the secondary.
- Fail over on **provider unavailability**, not on a user-specific error such as an invalid number.

#### Quiet hours and frequency caps
- Quiet hours are evaluated in the user's timezone; held messages are rescheduled to the end of the quiet window. Critical messages bypass them.
- Frequency cap: `INCR freq:{user}:{category}:{day}` and compare to the category limit. Critical is exempt.

#### Guardrails / Safety Layer
- Consent required for marketing; unsubscribe link in every email; SMS honors STOP replies.
- Push payloads carry no sensitive data (show "You have a new message", not the content).
- OTP content has a short expiry and is never logged.
- Per-producer quotas stop a buggy or compromised service from blasting users.

### Algorithms & Strategies
- **Dedupe:** `Idempotency-Key` at the API, plus a hash of `(user, template, params)` within a window (for example 10 minutes) to suppress accidental double-triggers.
- **Rate limiting:** per-provider token buckets (their limits) and per-user frequency caps. See [Rate Limiting](../../patterns/rate-limiting/).
- **Scheduling:** time-bucketed table plus a sweeper per minute; timezone sends compute `send_at` per user.
- **Caching:** preferences, templates and tokens cached in Redis with short TTLs; invalidated on update. See [Caching](../../patterns/caching/).
- **Collapse and digest:** batch rapid events into one notification per window.

### Security Design
- Producers authenticate with service credentials; each has a quota per priority.
- Provider webhooks are verified by signature before they change any state.
- Provider API keys in a secrets manager; rotated.
- Stored contact data and tokens encrypted at rest; access audited.
- Notification history is partitioned by `user_id`, so deletion on a GDPR request is a single-partition operation.

---

## Observability

### Metrics
| Metric | Type | Alert threshold |
|---|---|---|
| Enqueue → send latency per priority | Histogram | critical p99 > 5 s |
| Provider success rate (per provider) | Gauge | < 98% |
| Retry depth / DLQ size | Gauge | DLQ growing |
| Suppression rate by reason | Counter | sudden jump |
| Consumer lag per topic | Gauge | critical > 2 s; bulk > 30 min |
| Complaint / opt-out rate | Counter | spike after a campaign |

### Logging
- Per notification: ids, category, priority, channel, status, provider, attempt, latency.
- Never log OTP codes, message bodies or full addresses.

### Tracing
- Trace API → topic → policy → render → channel worker → provider → callback. Sample 1%; keep 100% of critical-path failures.

### Alerting
| Alert | Threshold | Action |
|---|---|---|
| Critical latency | p99 > 5 s for 5 min | Page on-call; check provider health and worker scale |
| Provider error rate | > 5% for 2 min | Trip circuit breaker, shift to secondary |
| DLQ growth | > 1,000 in 10 min | Investigate poison pattern |

---

## Tradeoffs

| Decision | Chose | Sacrificed |
|---|---|---|
| Separate priority topics | OTPs never wait behind bulk | More topics, consumers and capacity planning |
| Central preference enforcement | Consistent compliance | One more hop and a critical dependency |
| At-least-once + dedupe | No lost notifications | Rare duplicates |
| Dual providers per channel | Resilience | Cost, config drift, differing delivery quality |
| Async 202 intake | Fast, resilient producers | Producers learn the outcome later (poll or callback) |
| Frequency caps | Fewer annoyed users | Some legitimate messages suppressed (critical exempt) |

---

## Failure Modes

| Failure | Cause | Fix |
|---|---|---|
| Provider outage | APNs/SMS/ESP down | Circuit breaker, secondary provider, retry topics |
| Duplicate sends | Producer retry or provider timeout | Idempotency key, content-hash window, provider client reference |
| Campaign starves OTPs | Shared capacity | Separate topics, worker pools and provider capacity |
| Dead tokens | App uninstalled | Prune on "invalid token" callbacks; stop sending to them |
| Poison message | Bad payload or template | Validate at intake; bounded retries; DLQ |
| Timezone burst | Everyone's 9am arrives together | Spread sends over a window; admission rate limits |
| Quiet-hours bug | Wrong timezone data | Default to a safe timezone; alert on night-time sends |
| Webhook forgery | Unauthenticated callbacks | Signature verification |

---

## Feedback Loop & Improvements
- Use delivery and open data to choose send times and channels per user (send-time optimization).
- Auto-suppress a category after N consecutive ignores; surface re-opt-in prompts.
- A/B test templates and measure opt-out and complaint rates, not just opens.

---

## Patterns Used
- [Caching](../../patterns/caching/) — user preferences, templates and device tokens cached in Redis in front of their stores
- [Idempotency & Saga](../../patterns/idempotency-and-saga/) — producer idempotency key plus a content-hash window suppress duplicate sends
- [Message Queues](../../patterns/message-queues/) — priority topics, retry topics and a DLQ isolate OTPs from bulk campaigns
- [Rate Limiting](../../patterns/rate-limiting/) — per-user frequency caps and per-provider token buckets

---

## Interview Tips

### What Interviewers Expect
- Priority isolation so critical messages are not blocked by bulk
- Idempotency and retries with error classification (transient vs permanent)
- Where preferences and frequency caps are enforced, and why centrally
- Provider failover and rate limits as first-class design inputs

### Common Follow-ups
- How do you send 100M notifications in 10 minutes? Chunked fan-out, many partitions, per-provider rate limits, pre-warmed workers.
- Exactly-once? Not possible with third-party providers; dedupe and accept rare repeats.
- How do you handle a user who changes timezone? Store timezone with the preference; re-evaluate scheduled sends.
- What breaks first at 10× load? Provider rate limits and consumer lag; scale partitions and workers, and negotiate provider quotas.
