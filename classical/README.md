# Classical Systems

Traditional distributed systems design.

**Core concerns:** Scalability, Availability, Consistency (CAP), Latency, Throughput

## Cases

| System | Key Challenge |
|---|---|
| [URL Shortener](./cases/url-shortener/) | Read-heavy, hashing, redirects at scale |
| [Twitter Feed](./cases/twitter-feed/) | Fan-out, timeline generation, hot users |
| [Uber](./cases/uber/) | Geo-spatial indexing, real-time matching, surge pricing |
| [Chat System](./cases/chat-system/) | Persistent connections, ordering, offline delivery, receipts |
| [Notification Service](./cases/notification-service/) | Priority isolation, retries, provider failover, preferences |
| [Payment System](./cases/payment-system/) | Idempotency, double-entry ledger, unknown outcomes, reconciliation |
| [Ticket Booking](./cases/ticket-booking/) | Seat holds, no oversell, flash-sale waiting room |

## Patterns

| Pattern | Used In |
|---|---|
| [Rate Limiting](./patterns/rate-limiting/) | API gateways, abuse prevention |
| [Caching](./patterns/caching/) | Feed, search, session |
| [Consistent Hashing](./patterns/consistent-hashing/) | Distributed caches, sharding |
| [Message Queues](./patterns/message-queues/) | Async work, fan-out, replay, decoupling |
| [Sharding](./patterns/sharding/) | Scaling writes and storage past one node |
| [Idempotency & Saga](./patterns/idempotency-and-saga/) | Safe retries, workflows across services |

---

Guide: [How to solve classical system design problems](./HOW_TO_SOLVE.md)
