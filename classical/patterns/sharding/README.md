# Pattern: Sharding

Split one logical dataset across many machines by a shard key, so storage and write throughput scale past a single node.

---

## What It Is

Replication copies the **same** data to more machines (scales reads, adds durability). Sharding puts **different** data on different machines (scales storage and writes). Most large systems use both: each shard is itself replicated.

| Technique | Splits | Scales | Example |
|---|---|---|---|
| Replication | Nothing (copies) | Reads, availability | Read replicas |
| Vertical partitioning | Columns / tables | Isolation | Hot columns in their own store |
| **Sharding** | Rows | Storage, writes | `user_id` → shard |

Sharding is expensive: cross-shard queries, transactions and resharding all get harder. Delay it until a single (replicated, well-indexed, cached) database genuinely cannot cope.

---

## When to Use

| Use | Avoid |
|---|---|
| Write throughput or dataset size exceeds one node | Read-heavy only (add replicas and caching first) |
| Access is by a key that partitions cleanly (user, tenant, conversation) | Workload is dominated by ad-hoc joins across entities |
| Hot data can be isolated per tenant/region | Dataset fits comfortably on one primary |
| You need failure isolation (one shard down ≠ all down) | You need frequent multi-row transactions across arbitrary rows |

---

## Core Concepts

### Strategies

| Strategy | How | Good for | Weakness |
|---|---|---|---|
| **Hash** | `hash(key) % N` (or via logical shards) | Even spread; point lookups | Range scans touch all shards |
| **Range** | Key ranges per shard | Range scans, time series | Hot tail on monotonic keys |
| **Directory / lookup** | Table maps key → shard | Flexible placement, tenant moves | Lookup is a dependency and a bottleneck |
| **Geo / tenant** | Region or tenant picks the shard | Data residency, isolation | Uneven sizes; big tenants hot |

### Choosing the shard key
A good key is:
1. **High cardinality** (millions of values, not 200 countries).
2. **Evenly distributed**, with no value dominating traffic.
3. **Aligned with the main query**, so most requests hit one shard.
4. **Stable.** Changing a key means moving the row.

### Shard keys used in this repo

| System | Shard key | Why |
|---|---|---|
| URL Shortener | `short_code` | Every request is a single-key lookup |
| Twitter Feed | `author_id` (tweets), `user_id` (follows) | Timelines read an author's recent tweets |
| Chat | `conversation_id` (messages), `device_id` (inbox) | Order per conversation; deliver per device |
| Payments | `merchant_id` | A payment's ledger entries commit in one local transaction |
| Ticket booking | `event_id` | All seats of an event are contended together |
| Uber | region / geo cell | Matching only needs nearby drivers |

### Logical vs physical shards
**Do not map keys straight to machines.** Hash keys to many *logical* shards (say 1,024), then map logical shards to physical nodes. Adding a node moves whole logical shards, not individual keys, and nothing has to be rehashed. (This is the same idea as virtual nodes in [Consistent Hashing](../consistent-hashing/).)

```
key ──hash──▶ logical shard (0..1023) ──shard map──▶ physical node
                                         ▲
                              the only thing that changes when you rebalance
```

---

## Architecture

```
Client ──▶ Router (client library / proxy / coordinator)
              │   holds: shard map {logical shard → node}
              ├──▶ Shard A  (primary + replicas)
              ├──▶ Shard B  (primary + replicas)
              └──▶ Shard C  (primary + replicas)

Cross-shard read: Router fans out to all shards and merges (scatter-gather)
Cross-shard write: avoid; or use a saga (see Idempotency & Saga)
```

Where the router lives: in the client library (fast, but every client needs the map), in a proxy (Vitess, ProxySQL, mongos), or inside the database itself (Cassandra, DynamoDB, CockroachDB, Redis Cluster).

---

## Implementation Details

### Logical shard map with cheap rebalancing
```python
import hashlib

N_LOGICAL = 1024

def logical_shard(key: str) -> int:
    return int.from_bytes(hashlib.md5(key.encode()).digest()[:8], "big") % N_LOGICAL

class ShardMap:
    """Fixed logical shards -> movable physical nodes. Resharding moves whole logical shards."""
    def __init__(self, nodes):
        self.owner = {s: nodes[s % len(nodes)] for s in range(N_LOGICAL)}

    def node_for(self, key: str) -> str:
        return self.owner[logical_shard(key)]

    def add_node(self, new_node: str) -> list:
        by_node = {}
        for shard, node in self.owner.items():
            by_node.setdefault(node, []).append(shard)
        target = N_LOGICAL // (len(by_node) + 1)       # fair share for the new node
        moved = []
        for _ in range(target):                        # always steal from the fullest node
            donor = max(by_node, key=lambda n: len(by_node[n]))
            shard = by_node[donor].pop()
            self.owner[shard] = new_node
            moved.append(shard)
        return moved                                   # these logical shards must be copied over
```
Going from 4 to 5 nodes moves about 20% of the data. With `hash(key) % N` it would be about 80%, because most keys change `key % 4` → `key % 5`.

### IDs that carry their shard
Embed the shard in the ID so you can route without a lookup:
```
64-bit id = [41 bits timestamp][10 bits shard][12 bits sequence]
```
Time-ordered per shard, unique globally, and `id >> 12 & 0x3FF` gives the shard.

### Resharding playbook (online)
1. Create the new shard; copy a logical shard's data (snapshot + replay changes).
2. Dual-write (or tail the change log) until the copy catches up.
3. Verify counts/checksums.
4. Flip the shard map entry for that logical shard; stop old writes.
5. Delete from the old node after a safety window.

Move one logical shard at a time so any problem has a small blast radius.

### Cross-shard concerns
| Need | Approach |
|---|---|
| Query without the shard key | Scatter-gather (slow, load on all shards) or a **global secondary index** maintained asynchronously |
| Join across shards | Denormalize; or join in the application |
| Transaction across shards | Avoid by choosing the key well; else a saga with compensations |
| Unique constraint on a non-key column | A lookup table keyed by that column |
| Aggregates | Per-shard partials merged at the router; or a separate analytics store |

---

## Tradeoffs

| Decision | Chose | Sacrificed |
|---|---|---|
| Hash sharding | Even load | Efficient range scans |
| Many logical shards | Cheap rebalancing | Slightly larger shard map; more small files/connections |
| Shard by tenant/merchant | Local transactions, isolation | Large tenants become hot shards |
| Router in a proxy | Clients stay simple | Extra hop; proxy must scale and stay available |
| Denormalize to avoid joins | Single-shard reads | Storage, write amplification, consistency work |

---

## Common Pitfalls

| Pitfall | Fix |
|---|---|
| Low-cardinality key (country, status) | Pick a high-cardinality key or a composite |
| Monotonic key (timestamp, auto-increment) in range sharding | Hash it, or prefix with a bucket (`user_id` or `hour % k`) |
| One hot key (celebrity, flash sale) | Split the key (`key#0..k`), cache, or give it a dedicated shard |
| Sharding too early | Replicas + cache + indexes first; shard when measured need appears |
| Too few logical shards | Start with 1,024 or more; cannot split below the logical unit |
| Global counters or accounts in a sharded ledger | Partition them per shard and aggregate on read |
| Resharding in one big bang | One logical shard at a time with dual-write and verification |
| Cross-shard transactions everywhere | Revisit the shard key; the key probably does not match the access pattern |

---

## Used In
- [URL Shortener](../../cases/url-shortener/) — Cassandra partitions by short_code; every lookup is a single-key read
- [Twitter Feed](../../cases/twitter-feed/) — tweets partitioned by author_id, follow edges stored per user; celebrity accounts are the hot-key risk
- [Uber](../../cases/uber/) — location index sharded by region; each city's drivers live in a regional Redis cluster
- [Chat System](../../cases/chat-system/) — inbox by device_id and messages topic by conversation_id: both keys match the only access patterns
- [Payment System](../../cases/payment-system/) — shard by merchant_id so a payment's ledger entries commit in one local transaction; per-shard fee and clearing accounts avoid a global hot row
- [Ticket Booking](../../cases/ticket-booking/) — seat inventory sharded by event_id; a hot on-sale gets a dedicated shard

---

## Tools & Implementations
| Tool | Notes |
|---|---|
| Cassandra / DynamoDB | Built-in hash partitioning by partition key |
| Redis Cluster | 16,384 hash slots mapped to nodes |
| Vitess / Citus | Sharding layer for MySQL / PostgreSQL |
| MongoDB | Sharded clusters (hashed or ranged keys) |
| CockroachDB / Spanner | Automatic range splitting and rebalancing |
| ProxySQL / custom router | Application-level routing |
