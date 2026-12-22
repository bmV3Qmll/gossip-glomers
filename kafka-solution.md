# Kafka-style log: protocol design

Design for challenges [5a, 5b and 5c](kafka-problem.md) in one solution. It targets the Maelstrom `kafka` workload with 1 or more nodes, no nemesis, and `lin-kv` as the only shared service.

## Decisions

| Concern | Decision |
| --- | --- |
| Leadership | One leader per key, chosen statically by hashing the key over the node list from `init` |
| Message storage | The leader keeps an in-memory array per key. The offset is the array index |
| Send | Any node accepts it. A non-leader forwards it once to the leader and returns the leader's reply |
| Poll | Answered from local memory. A leader serves its own array. Other keys are served from a cache that is refreshed periodically from the leader |
| Committed offsets | One value per key in `lin-kv`, updated with read and compare-and-swap. They are shared by all clients |
| Node-to-node RPCs | None added. The original `send` and `poll` messages are reused |

## Cluster model

On `init`, a node records its own id and the sorted `node_ids`. Every node computes the same leader for a key:

```
leader(key) = sorted_node_ids[ fnv1a_32(key) mod len(node_ids) ]
```

- The hash must be the same on every node, so use a fixed algorithm and never a per-process seeded hash.
- Maelstrom sends `init` to every node and waits for `init_ok` before any client request, so the node list is known before the first operation.
- A key with no data yet is an empty log on its leader. There is no cold-start step.

## No new RPC types

Four message types are enough. A node sends them to a peer exactly as a client would, and the receiving node runs the same handler.

| Node-to-node need | Message | Why the existing type works |
| --- | --- | --- |
| Append on the leader | `send` to the leader | The leader is the node that appends, so the handler is the same code path |
| Fetch messages for a cache | `poll` to the leader with `offsets: {key: next_offset}` | The leader answers its own keys from its array. The reply shape is the client's `poll_ok` |

Every handler decides per key whether this node leads it. If it does, it uses the authoritative array. If not, a `send` is forwarded and a `poll` is answered from the cache. A request that came from a peer is always for a key the receiving node leads, so it is never forwarded again.

Commits do not involve other nodes. Any node talks to `lin-kv` directly.

## Data stored

### On each node, in memory

| State | Shape | Meaning |
| --- | --- | --- |
| `self`, `node_ids` | string, sorted list | From `init` |
| `log[key]` | array of messages, per key this node leads | Authoritative. Index equals offset. Dense, starting at 0 |
| `cache[key]` | array of messages, per remote key that has been polled here | A contiguous prefix of the leader's array, starting at offset 0. Its length is the next offset to fetch |
| `commit_lb[key]` | integer, default -1 | The highest committed offset this node knows of for the key. The stored value is never lower. Used only to skip commits that cannot advance anything |

Each key has a lock. The leader holds it while it assigns an offset and appends. Readers copy the slice they return under the same lock.

### In `lin-kv`

| Key | Value | Meaning |
| --- | --- | --- |
| `commit/<key>` | integer | The committed offset for the key, shared by all clients. Absent means never committed |

Nothing else is in the store. Messages and the leader mapping are not.

## Handling each request

Responses carry `in_reply_to` set to the request's `msg_id`. A forwarded or store request has its own `msg_id`, never the client's.

### `init`

Record `self` and sorted `node_ids`, then reply `init_ok`.

### `send`

Request: `{"type": "send", "key": "k1", "msg": 123}`

1. Compute `L = leader(key)`.
2. If `L == self`: take the key's lock, set `offset = len(log[key])`, append `msg`, release the lock, and reply `send_ok` with that offset.
3. Otherwise forward `{"type": "send", "key": ..., "msg": ...}` to `L` and wait for its reply, with a timeout of about 1 second.
  - `send_ok` with an offset: reply to the client with the same offset.
  - An error from the leader: pass its body through.
  - No reply: reply with error `0` (timeout), which is indefinite. The message may have been appended, so do not retry.

Reply: `{"type": "send_ok", "offset": 5}`

The acknowledgement means the message is in the leader's array. It does not promise that another node can poll it yet.

### `poll`

Request: `{"type": "poll", "offsets": {"k1": 1000, "k2": 2000}}`

For each key and requested offset `o`:

1. If this node leads the key, take the slice `log[key][o:]`.
2. Else if the key is in `cache`, take `cache[key][o:]`.
3. Else it is a cache miss. Collect it, grouped by leader, and send one `poll` per leader with `offsets: {key: 0}`. Put each returned run into `cache[key]`, creating an empty entry when the leader returns nothing for that key, then take the slice as in step 2.

Reply with a `poll_ok` listing `[offset, msg]` pairs, starting exactly at `o`:

```json
{"type": "poll_ok", "msgs": {"k1": [[1000, 9], [1001, 5]]}}
```

- If the slice is empty, or `o` is past the end of the array, omit the key.
- A miss fetch that times out is treated as empty for that key. The rest of the reply is still sent.
- The reply may be capped to a maximum number of messages per key. The spec allows any contiguous run starting at `o`.
- A client that asks for an offset beyond a lagging cache gets nothing for that key. It never gets older messages, or a later run with a gap.

### Cache refresh (background)

Every refresh interval `T`, for each remote leader with cached keys, send one `poll` with `offsets: {key: len(cache[key])}` for all of them. Apply each returned run only from the first offset not already held, so overlap or duplicates do nothing and the array stays contiguous. Choose `T` well under the 10-second final read-back, for example 100 to 500 ms. The refresh could also run from a poll when the cache is older than `T`.

### `commit_offsets`

Request: `{"type": "commit_offsets", "offsets": {"k1": 1000, "k2": 2000}}`

For each key `k` and value `n`, in parallel, loop:

1. If `n <= commit_lb[k]`, this key is done. No message is sent.
2. CAS `commit/k` from `commit_lb[k]` (or 0 if not exist) to `n`, create new key if `from == 0`
  - On `cas_ok`, set `commit_lb[k] = n` and finish.
  - Error 22 (unequal comparison): `current value {v} is not {from}`. Update `commit_lb[k] = x`.

The retry ends as soon as one node has committed at least `n`, so the cluster made progress in each loop.

Reply `{"type": "commit_offsets_ok"}` after every key is done. Merge concurrent commits for the same key on this node into one request with the higher value.

### `list_committed_offsets`

Request: `{"type": "list_committed_offsets", "keys": ["k1", "k2"]}`

For each key, in parallel, read `commit/k` from `lin-kv`. Do not answer from `commit_lb`: it can be lower than the stored value. Update `commit_lb` from what was read.

Reply with only the keys that have a value:

```json
{"type": "list_committed_offsets_ok", "offsets": {"k1": 1000}}
```

### Errors

| Situation | Reply |
| --- | --- |
| Forwarded send has no reply in time | Error `0`, timeout, indefinite |
| Leader or store returns an error | Pass the error body through |
| Unknown message type | Error `10`, not-supported |
| Malformed body, for example `offsets` is not an object | Error `12`, malformed-request |
| Missing key in `lin-kv` on a read | Not an error. The key is left out of `list_committed_offsets_ok` |


## Sequence diagrams

Examples use two nodes. `n1` leads key `k`, and `n2` does not.

### Send through a non-leader

```mermaid
sequenceDiagram
   participant C as client c1
   participant N2 as node n2 (follower for k)
   participant N1 as node n1 (leader for k)
   C->>N2: send key k, msg m (msg_id 7)
   N2->>N1: send key k, msg m (msg_id 41)
   Note over N1: lock k, offset = len(log), append m
   N1-->>N2: send_ok offset 5 (in_reply_to 41)
   N2-->>C: send_ok offset 5 (in_reply_to 7)
```

When the client talks to `n1`, there are no node-to-node messages: `n1` appends and replies.

### Poll: cold key, cached key and refresh

```mermaid
sequenceDiagram
   participant C as client c1
   participant N2 as node n2 (follower for k)
   participant N1 as node n1 (leader for k)
   C->>N2: poll k from 0
   Note over N2: miss, k not in cache
   N2->>N1: poll k from 0
   N1-->>N2: poll_ok k offsets 0 to 4
   Note over N2: cache k = 5 messages
   N2-->>C: poll_ok k offsets 0 to 4
   Note over N1: a send appends offsets 5 and 6
   C->>N2: poll k from 5
   N2-->>C: poll_ok with no entry for k, cache is behind
   N2->>N1: refresh, poll k from 5
   N1-->>N2: poll_ok k offsets 5 to 6
   Note over N2: cache k = 7 messages
   C->>N2: poll k from 5
   N2-->>C: poll_ok k offsets 5 and 6
```

The empty reply is allowed because there is no recency rule. The client keeps its cursor at 5, and nothing is skipped. An empty poll produces no commit.

### Commits racing on one key

```mermaid
sequenceDiagram
   participant A as client on n1
   participant N1 as node n1
   participant N2 as node n2
   participant B as client on n2
   participant KV as lin-kv
   A->>N1: commit k 10
   B->>N2: commit k 9
   N1->>KV: cas commit/k from 0 to 10, create if not exists
   N2->>KV: cas commit/k from 0 to 9, create if not exists
   KV-->>N1: cas_ok
   N1-->>A: commit_offsets_ok
   KV-->>N2: error 22, current value 10 is not 7, update cache
   N2->>KV: read commit_lb[k] cache
   KV-->>N2: 10
   Note over N2: 10 is at least 9, nothing to write
   N2-->>B: commit_offsets_ok
```

Once `n1` knows the bound is 10, a later commit of 10 or lower on `n1` replies with no store messages at all.

### Listing committed offsets

```mermaid
sequenceDiagram
   participant C as client
   participant N as any node
   participant KV as lin-kv
   C->>N: list_committed_offsets keys k1, k2
   N->>KV: read commit/k1
   N->>KV: read commit/k2
   KV-->>N: 1000
   KV-->>N: error 20, key does not exist
   N-->>C: list_committed_offsets_ok k1 is 1000, k2 omitted
```

## Expected message cost

These are estimates from the design, not measurements.

| Operation | Messages between nodes and the store |
| --- | --- |
| `send` on the leader | 0 |
| `send` on a follower | 2 (forward and reply) |
| `poll` for a leader key or a cached key | 0 |
| `poll` on a cold key | 2 per leader involved |
| Cache refresh | 2 per peer per interval, however many keys |
| `commit_offsets` that cannot advance | 0 when the local bound covers it, otherwise 1 for unknown key |
| `commit_offsets` that advances | 1 per key when it wins the first compare-and-swap |
| `list_committed_offsets` | 1 per key |

## Why this passes the checks

- **Unique, increasing offsets.** Only the leader assigns them, under one lock, and the offset is the array index.
- **No gaps are visible.** Arrays are dense and a send is acknowledged after the append. A cache is only ever extended from its own length, so it is always a contiguous prefix.
- **No lost writes.** An acknowledged message is in the leader's array, and every other node that serves that key reaches it at its next refresh. The leader node sees it immediately.
- **Monotonic and no skips.** A reply always starts at the requested offset and ascends. If a node has nothing at or past the requested offset it returns nothing, never a later run. A client moving between nodes keeps its own cursor.
- **Commits cannot overtake data.** A client only commits offsets it polled, and every poll is served from the leader's array or a prefix of it. The stored value only rises, and a stale read is lower, which only causes re-reads.

## Drawbacks and what an industry build does

### Leadership

- **Static assignment has no failover.** If a leader dies, its keys are unavailable and its in-memory data is gone. Skew is also possible, because the hash ignores load.
- **Fix:** elect leaders with a lease or epoch, held in a coordination service or a replicated state machine, and fence old leaders with the epoch number. Move keys with consistent hashing so adding a node doesn't reshuffle everything.

### Storage

- **One in-memory copy.** A leader restart loses all messages, and memory grows without bound.
- **Fix:** write to durable storage first. In this challenge, the leader could write through to `seq-kv`. In a real system it would append to disk segments, replicate to followers and wait for a quorum before acknowledging, and enforce retention or compaction.

### Send

- **Not idempotent.** A timeout is indefinite, and a retry can append a duplicate at a new offset. This design never retries, so a lost reply looks like a failure to the client.
- **Fix:** an idempotent producer. The client sends a producer id and a per-key sequence number. The leader remembers the last few and answers a repeat with the original offset. Add batching, backpressure and bounded retries with backoff.

### Poll and cache

- **Stale reads.** A follower trails the leader by up to the refresh interval, and the first poll on a cold key waits for a round trip. Memory is duplicated across nodes, and a cold fetch starts from offset 0.
- **Fix:** give followers push-based replication or long polls, like Kafka's replica fetchers, and expose a high watermark that moves only when data is safe. Keep a base offset with each cache entry, bound the cache with eviction, limit the bytes per poll, and let clients that need read-your-writes pass a minimum offset or poll the leader.

### Commits

- **One committed offset per key for all clients.** Real consumers belong to groups and are tracked individually. This design cannot represent two consumers that progress at different rates, and it cannot move the committed offset backwards on purpose, because the value only rises.
- **Contention.** Commits after every poll all swap one value per key.
- **Fix:** store offsets per consumer group, key and partition, with a generation id to fence zombie consumers. Batch and coalesce commits, allow async commits, and keep them in a compacted log, like Kafka's `__consumer_offsets`.
- **`list_committed_offsets` costs a read per key.** Fix: batch reads, or serve from a leader that owns the group.

### Failure handling

- **No nemesis is assumed.** Partitions, delayed messages and node crashes are not handled, and forwarded calls have only a simple timeout.
- **Fix:** retries with idempotence, health checks, circuit breakers, rebalancing on membership change, and tests with the partition nemesis turned on.

## Assumptions

- Nodes do not crash or restart, and the network does not partition.
- Node membership is fixed for the whole test.
- Clients commit only offsets they have polled.
- A bounded batch size per `poll` reply is optional, but a larger refresh cap keeps caches catching up in few rounds.
