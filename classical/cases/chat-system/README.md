# Chat System (WhatsApp-style Messaging)

Design a real-time messaging service: 1:1 and group chat, delivery receipts, offline delivery, presence and media, for 500M daily users.

---

## Requirements

### Functional Requirements
- 1:1 and group messaging (groups up to 1,024 members)
- Delivery states: sent, delivered, read
- Offline delivery: store and forward until the recipient reconnects
- Multi-device: up to 4 linked devices per user, all receive messages
- Media messages (images, video, files) via blob storage
- Presence (online / last seen) and typing indicators
- Push notification when the recipient is offline

### Non-Functional Requirements
- Latency: online delivery < 200 ms p99 in-region
- Availability: 99.99%; a gateway failure must not lose messages
- Consistency: messages ordered per conversation; at-least-once delivery with client dedupe (exactly-once *display*); no loss after the sender sees "sent"
- Security & Privacy: end-to-end encrypted; the server routes opaque ciphertext and keeps minimal metadata
- Scalability: 500M DAU, ~20B messages/day

### Out of Scope
- Voice and video calls
- Cloud history backup and search (history lives on devices)
- Signal-protocol internals (only its design impact is covered)
- Channels / broadcast to millions of subscribers

---

## Back-of-Envelope Estimation

### Traffic Estimation
| Metric | Value |
|---|---|
| DAU | 500M |
| Messages sent/user/day | 40 → 20B messages/day |
| Messages/sec | ~231K avg, ~700K peak (3×) |
| Deliveries per message (groups + multi-device) | ~2.5 device envelopes |
| Device deliveries/sec | ~580K avg, ~1.7M peak |
| Concurrent connections | 30% of DAU → 150M WebSockets |
| Gateway servers | 150M ÷ 250K per server = 600; with 30% headroom ≈ 800 |

### Storage Estimation
The server is a relay, not the system of record. It keeps only undelivered envelopes.

| Metric | Value |
|---|---|
| Envelope size (ciphertext + metadata) | ~300 B |
| Device deliveries/day | 20B × 2.5 = 50B |
| Waiting offline (5% of deliveries, ~1 day average wait) | 2.5B envelopes ≈ 750 GB |
| With replication factor 3 | ~2.25 TB |
| Inbox TTL | 30 days (bounds worst case) |
| Media uploads | 5% of messages × 100 KB = 1B × 100 KB = 100 TB/day |
| Media at rest | ~100 TB (1 day kept) + 5% undownloaded × 29 days ≈ 245 TB → ~250 TB |

### Memory Estimation
| Metric | Value |
|---|---|
| Per connection (socket + buffers) | ~10 KB → 2.5 GB per 250K-connection gateway |
| Session registry (Redis): 150M users × 1.5 devices × ~100 B | ~22 GB → ~25 GB |
| Presence | small (reuses registry TTL) |

### Bandwidth Estimation
| Metric | Value |
|---|---|
| Message ingress (peak 700K/s × 300 B) | ~210 MB/s |
| Message egress (peak 1.7M/s × 300 B) | ~520 MB/s |
| Media upload | 100 TB/day ≈ 1.2 GB/s ≈ 9.3 Gbps avg |
| Media download (×2.5 fan-out) | ~23 Gbps avg, ~70 Gbps peak → served from CDN/blob store |

### Message bus sizing
Peak ingest 210 MB/s ÷ ~10 MB/s per partition → at least 21 partitions. Use 256 for headroom and consumer parallelism.

---

## High-Level Design

### Architecture Style
**Stateful edge + stateless core.** Gateways hold long-lived WebSocket connections (stateful, so they are the scaling and failure unit). Everything behind them is stateless services plus Kafka. Delivery is event-driven.

### Architecture Diagram
```
Client (phone / web / desktop)
   ↕ WebSocket over TLS
Edge Gateway fleet (~800 nodes; auth, heartbeat, socket ↔ user mapping)
   ↓ send                                       ↑ push to socket
Chat Service (stateless)                   Gateway (target looked up in registry)
   ├── dedupe on msg_id, validate, rate limit        ▲
   └── Kafka topic `messages`  (key = conversation_id)│
              ↓  durable ⇒ now ack "sent ✓"           │
        Delivery Workers (one consumer per partition)
          ├── Group Service: resolve members → device list
          ├── Session Registry (Redis Cluster): user → device → gateway
          ├── online  → push via that gateway ──────────┘
          └── offline → Inbox Store (Cassandra, TTL 30d)
                        + Notification Service (APNs / FCM)   [see notification-service]
Presence Service (Redis, TTL heartbeats)    Media Service (pre-signed upload → blob store → CDN)
```

### Core Components
| Component | Responsibility |
|---|---|
| Edge Gateway | Terminate TLS/WebSocket, authenticate the device, heartbeat, forward frames, deliver pushes |
| Chat Service | Validate, dedupe by `msg_id`, rate limit, publish to Kafka, return the "sent" ack |
| Kafka `messages` | Durable, ordered per conversation; the point after which a message is not lost |
| Delivery Workers | Fan out to device envelopes, find the gateway, push or park in the inbox |
| Session Registry | Which gateway holds each device's connection |
| Inbox Store | Undelivered envelopes per device, 30-day TTL, deleted on delivery ack |
| Group Service | Membership lists (≤ 1,024) |
| Presence Service | Online/last-seen with TTL heartbeats |
| Media Service | Pre-signed URLs; media lives in the blob store, messages carry a reference |

### Data Flow

**Online 1:1 message**
1. Sender's gateway receives `send {msg_id, conv_id, per-device envelopes}`.
2. Chat Service dedupes on `msg_id`, rate-limits, and writes to Kafka (`acks=all`).
3. Only after the write succeeds, it acks `sent ✓` to the sender.
4. The delivery worker for that partition reads the message, looks up the recipient's devices in the registry, and pushes through each device's gateway.
5. The recipient device acks `delivered`; the ack travels the same path as a small message back to the sender's devices (`delivered ✓✓`). `read` works the same way.

**Offline recipient**
- Step 4 finds no live session, so the envelope goes to the inbox (30-day TTL) and a push notification fires. On reconnect the device sends `sync {cursor per conversation}`, receives its backlog in order, and acks; acked rows are deleted.

**Group message**
- Same path. The delivery worker resolves members (≤ 1,024) and fans out one envelope per member device (fan-out on write; bounded by the group cap).

### Key Design Decisions
- **WebSocket, not polling.** One persistent connection per device gives sub-second push; polling at that latency would cost millions of requests per second.
- **Durability point = Kafka write.** "Sent" means the message survives a gateway crash. Until then the client retries with the same `msg_id`.
- **Order per conversation via the partition key.** One partition per `conversation_id`, one consumer per partition: a single writer, no counters. The order key is the Kafka offset (monotonic per partition). If the partition count ever changes, bump a topic epoch so `(epoch, offset)` stays monotonic.
- **Client-generated `msg_id`.** Retries after a lost ack are safe, and recipients dedupe on it (see [Idempotency & Saga](../../patterns/idempotency-and-saga/)).
- **Server is a relay.** Store-and-forward with TTL keeps cost low and fits end-to-end encryption; history is on devices.
- **Per-device envelopes.** E2E encryption means the sender encrypts for every recipient device; cost grows with devices, not just users.

---

## Low-Level Design

### Data Models
```
inbox (Cassandra) — undelivered envelopes per device
  PK: (device_id)   clustering: (epoch, offset) ASC      -- the order key
  conversation_id, sender_id, msg_id, envelope BLOB, type, ts
  TTL 30 days; row deleted on delivery ack

group_members (Cassandra)
  PK: (group_id)    clustering: (user_id)   role, joined_at     -- at most 1,024 rows

user_devices
  user_id → [{device_id, push_token, platform, last_seen}]

session registry (Redis Cluster)
  key "sess:{user_id}" → hash {device_id: "gateway_id:conn_id"}
  TTL 90 s, refreshed by a 30 s heartbeat

presence (Redis)
  key "pres:{user_id}" → last_seen_ts   (TTL; absent = offline)

dedupe (Redis)
  key "dedupe:{sender_id}:{msg_id}" → order key   TTL 24 h
```
Receipts are not stored long term: they are small messages relayed to the sender's devices.

### API Design
```
WebSocket frames
→ send     { msg_id, conv_id, type, recipients: [{ device_id, envelope }] }
← ack      { msg_id, status: "accepted", server_ts }              # the "sent ✓" tick
← deliver  { conv_id, msg_id, order_key, sender, envelope }       # to a recipient device
→ ack      { msg_id, state: "delivered" | "read" }
→ sync     { cursors: { conv_id: order_key } }                    # on (re)connect
← presence { user_id, state, last_seen }                          # only to subscribed, online contacts

REST
POST /v1/media/upload-url   → { upload_url, media_id }            # pre-signed, then client uploads direct
GET  /v1/media/{media_id}   → 302 to signed CDN URL
GET  /v1/keys/{user_id}     → prekey bundle (for E2E session setup)
```

### Component Deep-Dives

#### Edge Gateway
- Terminates TLS and WebSocket, authenticates the device (key-based), and registers `sess:{user}` in Redis.
- Heartbeat every 30 s; no heartbeat for 90 s expires the registry entry.
- Stateless apart from sockets: a crashed gateway loses only its connections, never messages (those are in Kafka or the inbox).
- Targets ~250K connections per node; autoscale on connection count and CPU.

#### Delivery Worker
- Consumes `messages` partition-by-partition (so conversation order holds).
- For each device: registry lookup → gateway push. A push that fails (stale registry entry, gateway gone) falls through to the inbox + push notification, so a stale entry costs latency, not messages.
- Commits the Kafka offset only after every device is either pushed-and-acked or parked in the inbox.

#### Reconnect storm
A gateway with 250K connections dies. Clients reconnect at once. Mitigate with exponential backoff and **full jitter** on the client (`sleep = random(0, min(cap, base × 2^n))`), 30% spare gateway capacity, connection admission limits, and a registry that tolerates re-registration bursts.

#### Presence
- Online = live registry entry; last seen = timestamp written when the last connection drops.
- Do not fan presence out to everyone: send updates only to contacts who are online and have the chat open. Typing indicators are ephemeral and never persisted.

#### Guardrails / Safety Layer
- Rate limit per sender (messages/min, new-group creation, forwarding) to curb spam.
- E2E means the server cannot scan content. Abuse handling relies on metadata signals (burst sending, mass-forwarding, new-account behavior) and user reports that include the reported messages.
- Media: size and type limits, scanned on upload only where the client opts to share unencrypted previews.

### Algorithms & Strategies
- **Ordering:** `(epoch, offset)` of the `messages` partition; clients sort by it. Gaps are fine; missing data is found by the inbox/sync cursor, not by counting.
- **Dedupe:** `msg_id` checked at the Chat Service (24 h window) and on the recipient device.
- **Retry:** the client resends the same frame until it gets `ack`; exponential backoff with jitter.
- **Group fan-out:** write fan-out up to 1,024 members, chunked across workers; heavy groups are rate limited per sender.
- **Sharding:** inbox by `device_id`; `messages` by `conversation_id`; registry across Redis Cluster hash slots (consistent-hashing family). See [Sharding](../../patterns/sharding/).

### Security Design
- **End-to-end encryption** (Signal-style: X3DH key agreement + Double Ratchet). The server stores prekey bundles so a sender can start a session with an offline user, and relays ciphertext it cannot read.
- Metadata exposure is minimized: who/when/size is visible; content is not.
- TLS 1.3 to gateways; device authentication by key pair; rate limiting at the edge.
- Contact discovery is a hard privacy problem (hashing phone numbers is weak; private-set-intersection or enclave-based lookup is stronger).
- Inbox rows hold ciphertext only, so a data-store breach does not expose messages.

---

## Observability

### Metrics
| Metric | Type | Alert threshold |
|---|---|---|
| Send → deliver latency (online) p99 | Histogram | > 500 ms |
| Active connections / per gateway | Gauge | > 90% of capacity |
| Reconnect rate | Counter | spike > 3× baseline |
| Kafka consumer lag (per partition) | Gauge | > 5 s |
| Inbox size and oldest undelivered age | Gauge | age p99 growing |
| Push failure rate | Counter | > 2% |
| Duplicate-delivery rate (client dedupe hits) | Counter | > 1% |

### Logging
- Log ids and sizes only (`msg_id`, `conv_id` hash, device, latency, path taken).
- Never log envelopes or message content.

### Tracing
- Trace: gateway → chat service → Kafka → delivery worker → gateway → device ack.
- Sample 1%; keep 100% of messages slower than 1 s.

### Alerting
| Alert | Threshold | Action |
|---|---|---|
| Delivery latency high | p99 > 500 ms for 5 min | Check worker lag and gateway load |
| Gateway loss | > 5% of gateways down | Scale out, verify reconnect admission |
| Inbox growth | oldest age rising for 30 min | Check push provider and sync path |

---

## Tradeoffs

| Decision | Chose | Sacrificed |
|---|---|---|
| Server as relay (TTL inbox) | Low cost, fits E2E | No server-side history, search or easy multi-device backfill |
| Ack "sent" only after Kafka write | No loss after the tick | A few ms of extra send latency |
| Order by partition offset | No counters, single writer | Partition count changes need an epoch |
| Fan-out on write for groups | Fast reads, simple clients | Write amplification (bounded by 1,024 members) |
| Per-device envelopes | E2E with multi-device | Cost grows with devices per user |
| Best-effort presence | Cheap | Last-seen can be stale |

---

## Failure Modes

| Failure | Cause | Fix |
|---|---|---|
| Gateway crash | Node loss | Clients reconnect with jitter; messages safe in Kafka/inbox; registry TTL expires stale entries |
| Lost send ack | Network drop after server accepted | Client retries same `msg_id`; server dedupes |
| Duplicate delivery | Redelivery after worker crash | Recipient dedupes on `msg_id` |
| Stale registry entry | Gateway died, TTL not expired yet | Push fails → fall back to inbox + notification |
| Hot group | Huge group with message bursts | Chunk fan-out; per-sender limits; isolate hot partitions |
| Kafka partition leader loss | Broker failure | `acks=all`, `min.insync.replicas=2`; brief send latency bump |
| Push provider down | APNs/FCM outage | Messages still in the inbox; device syncs when it next connects |
| Regional outage | Datacenter loss | Reconnect to another region; inbox replicated asynchronously, so some delay |

---

## Patterns Used
- [Consistent Hashing](../../patterns/consistent-hashing/) — session registry sharded across Redis Cluster hash slots
- [Idempotency & Saga](../../patterns/idempotency-and-saga/) — client-generated msg_id makes send retries safe; recipients dedupe on it
- [Message Queues](../../patterns/message-queues/) — durable `messages` topic keyed by conversation_id gives per-conversation ordering; "sent" is acked only after the write
- [Rate Limiting](../../patterns/rate-limiting/) — per-sender message, forward and group-create limits against spam
- [Sharding](../../patterns/sharding/) — inbox by device_id and messages topic by conversation_id: both keys match the only access patterns

---

## Interview Tips

### What Interviewers Expect
- Why WebSocket, and how a message finds the right gateway (registry)
- Where durability happens (before the "sent" ack) and what "delivered" means
- Ordering: per conversation, not global, and how you get it
- Offline path and reconnect sync

### Common Follow-ups
- How do you scale presence? Subscribe-only fan-out; TTL heartbeats; accept staleness.
- How do you handle a group of 1M? Switch to fan-out on read / pub-sub; the 1,024 cap is what makes write fan-out viable.
- Why per-device envelopes? E2E encryption; the server cannot re-encrypt.
- How do you add message search? Client-side index (E2E), or an opt-in encrypted backup service.
- Why not store messages forever on the server? Cost, privacy and E2E; history is a client concern.
