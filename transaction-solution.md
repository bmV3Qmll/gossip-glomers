# Transaction Processor — Commit Coordination Design

## 1. State

The transaction processor maintains a local database view and commit pointer.

```rust
struct DbState {
    // Highest consecutively applied commit index.
    last_commit: usize,

    // Database state after applying commits 1..=last_commit.
    view: HashMap<usize, usize>,
}
```

### Local state invariants

1. `last_commit` represents the highest commit whose effects have been applied to `view`, without skipping any preceding commit.
2. `view` represents the database state after applying exactly commits `1..=last_commit`.

### Global state in seq-kv

The seq-kv service maintains:

```text
idx          -> usize
commit/{n}   -> Vec<(key, value)>
```

- `idx` is the global commit index (high-water mark).
- `commit/{n}` stores the write set belonging to commit `n`.
- Commit indices start at 1.
- Commit records are immutable: once a `commit/{n}` key exists, its value cannot be replaced.

The global index is advanced through CAS A, while the corresponding WAL record is published through CAS B. These are separate operations, so `idx` can temporarily be ahead of the locally applied view.

Every commit position at or below `idx` is expected to have a valid WAL record. A record may temporarily be unavailable while its writer is between CAS A and CAS B, but this is a publication delay, not a reason to abandon or skip the position.

The following invariant holds:

```text
global_idx >= last_commit
```

This is because `idx` is monotonically increasing, while `last_commit` only advances after applying existing commit records.

### Applying a commit

Only the View Updater modifies the local database view.

```rust
fn apply_commit(state: &mut DbState, commit: &[(usize, usize)]) {
    for &(key, value) in commit {
        state.view.insert(key, value);
    }

    state.last_commit += 1;
}
```

Commit records must always be applied in ascending order.

---

## 2. Read-only transactions

A transaction with no writes does not need a new commit position.

### Protocol

1. Read `idx` from seq-kv. Let its value be `global_idx`.
2. Request a database snapshot at `global_idx` from the View Updater.
3. The View Updater ensures that all commits through `global_idx` have been fetched and applied.
4. Once the requested snapshot is available, resolve the transaction queries against it.
5. Finish the transaction and return the response.

For every query `(index, key)`:

```rust
let value = snapshot.view.get(&key).copied();
```

Pass the resulting values to `TransactionPlan::finish`.

### View synchronization

If `global_idx > last_commit`, the View Updater fetches:

```text
commit/{last_commit + 1}
...
commit/{global_idx}
```

These records can be fetched concurrently, but must be applied in ascending order.

Once the local view reaches the requested index, the corresponding snapshot can be served.

A snapshot must represent the database state at exactly `global_idx`, even if the View Updater subsequently advances further.

---

## 3. Transactions containing writes

Write transactions are coordinated by the Writer, while local database synchronization is handled independently by the View Updater.

### 3.1. Separation of responsibilities

**Writer**

- Maintains the candidate commit position `nxt` for its transaction.
- Performs CAS A and CAS B.
- Handles contention and retries.
- Determines when its transaction has successfully committed.
- Requests a snapshot at the position immediately preceding its commit.
- Resolves queries and finishes the transaction response.

The Writer does not directly modify `DbState`.

**View Updater**

- Reads the global commit index.
- Fetches outstanding WAL records, potentially concurrently.
- Applies records in ascending commit order.
- Maintains `last_commit` and `view`.
- Provides snapshots corresponding to requested commit indices.

The View Updater operates independently of the Writer. It can continue fetching and applying commits while Writers are performing CAS operations and retrying.

### 3.2. Writer protocol

#### Step 1: Determine the candidate commit position

Initially:

```rust
let mut nxt = last_commit + 1;
```

`nxt` is the commit position currently being attempted. It is independent of `last_commit`, which is maintained by the View Updater.

#### Step 2: Perform two CAS requests

Both requests must be attempted, even when the first one fails with a CAS conflict.

**Request A — advance the global index**

```text
CAS(
    key = "idx",
    from = nxt - 1,
    to = nxt,
    create_if_not_exists = (nxt == 1)
)
```

**Request B — publish the WAL record**

```text
CAS(
    key = "commit/{nxt}",
    from = 0,
    to = writes,
    create_if_not_exists = true
)
```

The two requests can be issued concurrently.

#### Step 3: Determine the outcome

CAS B determines whether our transaction owns the commit position.

- If B succeeds, our transaction is committed at `nxt`, regardless of A's outcome.
- If B fails, another transaction already owns `nxt`, so we must retry at a later position.

The detailed outcomes are described in Section 4.

#### Step 4: Resolve queries

After successfully publishing our WAL record at `nxt`:

1. Request a snapshot from the View Updater at `nxt - 1`.
2. Wait until that snapshot is available.
3. Resolve the transaction queries against this snapshot.
4. Call `TransactionPlan::finish(query_values)`.
5. Return the transaction response.

The snapshot must exclude our own commit and all subsequent commits.

The View Updater independently applies our commit as part of its normal synchronization process. The Writer must not apply the writes to `view` itself, avoiding duplicate application.

The ordering is therefore:

```text
Writer:
    CAS A + CAS B
        |
        v
    Commit established at nxt
        |
        v
    Request snapshot at nxt - 1
        |
        v
    Resolve queries
        |
        v
    Finish response

View Updater (concurrently):
    Fetch commit records
        |
        v
    Apply records in ascending order
        |
        v
    Update last_commit and view
```

---

## 4. CAS outcomes

Both CAS requests are attempted independently.

| CAS A | CAS B | Interpretation | Writer action |
|---|---|---|---|
| Success | Success | Our transaction owns `nxt`. | Commit successful. |
| Failure | Success | Our transaction owns `nxt`, despite losing CAS A. | Commit successful. |
| Success | Failure | Another transaction owns `nxt`. | Increment `nxt`, retry. |
| Failure | Failure | Another transaction owns `nxt`, and the global index is ahead. | Jump to `global_idx + 1`, retry. |

### Scenario 1: A succeeds, B succeeds

Both operations succeed.

Our transaction owns `commit/{nxt}`.

Proceed to Section 3.2, Step 4, to resolve the queries and finish the response.

### Scenario 2: A fails, B succeeds

Another transaction may have advanced `idx` first, but our CAS B successfully claimed the commit slot.

Our transaction is committed at `nxt`.

Proceed to Section 3.2, Step 4.

**CAS B success is sufficient to establish that our transaction committed.**

The other transaction that lost CAS B must handle the conflict and retry at a later position.

### Scenario 3: A succeeds, B fails

The index update succeeded, but another transaction already occupies `commit/{nxt}`.

The CAS B error contains the existing write set.

Our transaction has not committed.

1. Pass the existing commit record to the View Updater.
2. Increment the candidate position:

   ```rust
   nxt += 1;
   ```

3. Retry Step 2.

The Writer does not need to wait for the View Updater to finish applying this commit.

### Scenario 4: A fails, B fails

Another transaction has advanced the global index and already occupies `commit/{nxt}`.

The CAS errors provide:

- A: the current global index, `global_idx`.
- B: the existing write set at `commit/{nxt}`.

Our transaction has not committed.

1. Pass the existing commit record to the View Updater.
2. Request synchronization through `global_idx`. The View Updater can fetch all outstanding records concurrently.
3. Update the candidate position:

   ```rust
   nxt = global_idx + 1;
   ```

4. Retry Step 2 immediately. Do not wait for the View Updater to finish catching up.

The Writer can continue committing while the View Updater fetches and applies the outstanding records.

### Important distinction

The Writer's `nxt` and the View Updater's `last_commit` are independent pointers.

For example:

```text
last_commit = 5
global_idx  = 9
nxt         = 10
```

The Writer can attempt commit 10 immediately, even if the View Updater has only applied commits through 5.

Before resolving the transaction's queries, however, it must obtain the snapshot at commit index 9.

---

## 5. Proposed CommitHandler interface

`CommitHandler` encapsulates communication with seq-kv. It is stateless and does not own or modify the transaction handler's database view.

```rust
struct CommitHandler;

impl CommitHandler {
    // Read the global index.
    async fn read_index(&self) -> Result<usize>;

    // Read a specific immutable WAL record.
    async fn read_commit(
        &self,
        index: usize,
    ) -> Result<Option<Vec<(usize, usize)>>>;

    // Perform both CAS operations for a candidate commit position.
    async fn try_commit(
        &self,
        nxt: usize,
        writes: &[(usize, usize)],
    ) -> Result<CommitAttempt>;
}
```

The result of `try_commit` preserves both CAS outcomes:

```rust
enum CasOutcome<T> {
    Success,
    Conflict(T),
}

struct CommitAttempt {
    index_cas: CasOutcome<usize>,
    record_cas: CasOutcome<Vec<(usize, usize)>>,
}
```

`CommitHandler` responsibilities:

- Construct seq-kv CAS requests.
- Send both requests independently.
- Distinguish CAS conflicts (code 22) from actual transport/protocol errors.
- Extract the current index from CAS A errors.
- Extract the existing write set from CAS B errors.
- Provide methods for reading the index and individual commit records.

Both CAS requests must be attempted even if one returns a conflict.

`TransactionHandler` coordinates the Writer, while the View Updater consumes the read methods to maintain the local database view.

---

## 6. Component execution flow

The transaction processor consists of three singleton threads and an opportunistic Syncer.

- **H (Handler):** Accepts client requests and sends responses.
- **W (Writer):** Coordinates commits and interacts with seq-kv.
- **U (View Updater):** Maintains the local database view and resolves transactions.
- **Syncer:** Opportunistically requests background synchronization when the system is sufficiently idle.

```text
                         stdin
                           |
                           v
                   +---------------+
                   |       H       |
                   |    Handler    |
                   +---------------+
                           |
                      H -> W channel
                           |
                           v
                   +---------------+
                   |       W       |
                   |    Writer     |
                   |               |
                   | CommitHandler |
                   +---------------+
                           |
                      W -> U channel
                           |
                           v
                   +---------------+
                   |       U       |
                   | View Updater  |
                   |               |
                   |    DbState    |
                   +---------------+
                           |
                           v
                   Handler::respond()
                           |
                           v
                         stdout


                   +---------------+
                   |    Syncer     |
                   +---------------+
                           |
                    Empty transaction
                      (loopback, 0)
                           |
                           v
                       W channel
```

### 6.1. Handler (H)

The Handler is responsible for processing client requests.

For each incoming request:

1. Parse the request.
2. Extract the transaction operations.
3. Create a `TransactionPlan` using `TransactionPlan::new(txn)`.
4. Preserve the request's source and message ID as correlation information.
5. Send the plan and correlation information to W.
6. Continue accepting incoming requests without waiting for transaction completion.

The work item sent to W conceptually contains:

```rust
struct TransactionWork {
    src: String,
    id: usize,
    plan: TransactionPlan,
}
```

When U finishes resolving a transaction, it invokes a static method of H with the completed transaction and its correlation information.

H constructs and sends the corresponding `TransactionResponse`.

H does not need to maintain a separate response channel for each transaction.

### 6.2. Writer (W)

The Writer coordinates commit operations and communicates with seq-kv through `CommitHandler`.

It receives `TransactionWork` requests from H through a FIFO channel and processes them sequentially.

W maintains its own commit frontier, independent of U's `last_commit`.

```rust
struct WriterState {
    // Highest commit position already assigned or observed by W.
    commit_frontier: usize,
}
```

This is necessary because W can commit multiple transactions without waiting for U to catch up.

The frontier is initialized from the recovered global commit index.

#### Read-only transaction

When `plan.writes` is empty:

1. Read the global commit index from seq-kv (`idx`).
2. Determine the required view position:

   ```rust
   let pre_commit = global_idx.max(commit_frontier);
   ```

3. Advance the Writer's frontier if necessary.
4. Forward the plan and `pre_commit` to U.

This also covers Syncer requests.

#### Transaction containing writes

When `plan.writes` is nonempty:

1. Determine the next candidate commit position:

   ```rust
   let nxt = commit_frontier + 1;
   ```

2. Perform CAS A and CAS B through `CommitHandler`.
3. Handle conflicts and retry until our transaction successfully owns a commit position.
4. Once CAS B succeeds, our transaction is committed at `nxt`.
5. Update the Writer's frontier using the highest global index observed.
6. Set:

   ```rust
   let pre_commit = nxt - 1;
   ```

7. Forward the plan and `pre_commit` to U.

The Writer does not wait for U to finish resolving a transaction. It can continue processing its queue and committing subsequent transactions.

#### Maintaining target order

Every request forwarded to U must have a nondecreasing `pre_commit`.

The Writer guarantees this by maintaining its own `commit_frontier`.

For example:

```text
Transaction A: writes, commit at 5  -> pre_commit = 4
Transaction B: writes, commit at 6  -> pre_commit = 5
Transaction C: read-only, idx = 8  -> pre_commit = 8
Transaction D: writes, commit at 9  -> pre_commit = 8
```

U therefore receives requests in an order that never requires its view to move backwards.

### 6.3. View Updater (U)

The View Updater exclusively owns `DbState`.

It does not poll seq-kv for `global_idx`.

Instead, it blocks on the W -> U channel, waiting for update requests.

The request structure is:

```rust
struct UpdateRequest {
    // Database state immediately preceding this transaction's commit.
    // For read-only transactions, this is simply the required view index.
    pre_commit: usize,

    plan: TransactionPlan,

    // Original request correlation information.
    src: String,
    id: usize,
}
```

Notice that there is no `committed_writes` field.

U already has the transaction's write set in `plan.writes`.

#### Processing an update request

U processes requests sequentially.

**Step 1: Catch up the local view**

If:

```rust
pre_commit > state.last_commit
```

Fetch the missing WAL records:

```text
commit/{last_commit + 1}
...
commit/{pre_commit}
```

The records can be fetched concurrently, but must be applied in ascending commit order.

For each record, update `view` and advance `last_commit`.

After synchronization:

```rust
assert_eq!(state.last_commit, pre_commit);
```

This equality relies on W submitting requests with nondecreasing `pre_commit` values.

**Step 2: Resolve transaction queries**

Resolve every query in `plan.query` against the current view:

```rust
let query_values: Vec<Option<usize>> = plan.query
    .iter()
    .map(|(_, key)| state.view.get(key).copied())
    .collect();
```

Pass the results to:

```rust
let completed_txn = plan.finish(query_values)?;
```

This produces the complete transaction in its original operation order.

Reads already satisfied by preceding writes within the same transaction are resolved by `TransactionPlan::new` and do not require DB queries.

**Step 3: Apply transaction-local writes**

After resolving the transaction's queries, check `plan.writes`.

If nonempty, this is a write transaction.

Apply the writes in their original order:

```rust
for (key, value) in plan.writes {
    state.view.insert(key, value);
}

state.last_commit = pre_commit + 1;
```

This advances the view through the transaction's own commit.

If `plan.writes` is empty, this is a read-only transaction or a Syncer request. No additional writes are applied.

The resulting `last_commit` remains `pre_commit`.

**Step 4: Return the completed transaction**

U constructs a result containing the completed transaction and its original correlation information:

```rust
struct ResolvedTransaction {
    src: String,
    id: usize,
    txn: Vec<TxnOp>,
}
```

Then invokes:

```rust
Handler::respond(ResolvedTransaction {
    src,
    id,
    txn: completed_txn,
});
```

U continues waiting for the next update request.

### 6.4. Syncer

The Syncer is responsible for opportunistic background synchronization.

Its purpose is to keep the local database view reasonably close to the global commit index, reducing catch-up work for future client transactions.

Unlike the Writer and View Updater, it does not maintain database state or perform commit operations.

#### Trigger condition

Syncing should happen only when the system has been sufficiently idle for a configurable period.

For example:

- H has received no client requests for the configured idle duration.
- W has no pending real transactions.
- U has no pending foreground transaction resolutions.

This avoids unnecessary synchronization work competing with client transactions.

#### Synchronization protocol

When the idle condition is satisfied:

1. Create an empty transaction:

   ```rust
   let plan = TransactionPlan::new(&[]);
   ```

2. Assign the reserved correlation information:

   ```rust
   let src = "loopback".to_string();
   let id = 0;
   ```

3. Send the transaction to W through its request channel.

The Syncer does not interact with seq-kv directly.

#### Writer handling

W treats the empty transaction like any other read-only transaction:

1. Read `idx` from seq-kv.
2. Determine `pre_commit = max(global_idx, commit_frontier)`.
3. Forward the empty plan and `pre_commit` to U.

#### View Updater handling

U processes the request normally:

1. Catch up the local view through `pre_commit`.
2. Resolve the empty query.
3. Call `TransactionPlan::finish` with an empty query result.
4. Apply no writes.
5. Return an empty completed transaction.

The result carries:

```text
src = "loopback"
id  = 0
txn = []
```

When H receives this completion, it recognizes the reserved correlation tuple and discards it without sending a client response.

The Syncer therefore reuses the existing transaction-processing pipeline rather than introducing a separate synchronization protocol.

#### Scheduling considerations

Sync requests should have lower priority than real transactions.

Ideally, W should:

- Process real client transactions before pending Syncer requests.
- Coalesce multiple pending Syncer requests into one.
- Avoid submitting another synchronization request while one is already pending or running.

A separate low-priority Syncer channel is one possible implementation.

The idle condition is an optimization, not a correctness guarantee. Even without background synchronization, real transactions remain correct because W explicitly requests the appropriate `pre_commit` from U.

### 6.5. Overall execution flow

#### Client transaction

```text
H:
  Receive client request
        |
        v
  Parse transaction
        |
        v
  TransactionPlan::new()
        |
        v
  Send TransactionWork to W
        |
        v
  Continue accepting requests


W:
  Receive TransactionWork
        |
        v
  Has writes?
     /     \
   Yes      No
    |        |
    v        v
  CAS A/B   Read global idx
    |        |
    v        v
  Commit    pre_commit = global_idx
  at nxt     |
    |        |
    v        |
  pre_commit |
    = nxt-1  |
    |        |
    +----+---+
         |
         v
  Send UpdateRequest to U
         |
         v
  Continue processing queue


U:
  Receive UpdateRequest
         |
         v
  Catch up through pre_commit
         |
         v
  Resolve plan.query
         |
         v
  TransactionPlan::finish()
         |
         v
  Does plan have writes?
       /     \
     Yes      No
      |        |
      v        |
  Apply writes |
  Advance      |
  last_commit  |
      |        |
      +----+---+
           |
           v
  Construct ResolvedTransaction
           |
           v
  Handler::respond()
           |
           v
  Wait for next request
```

#### Background synchronization

```text
Syncer:
  Wait for sufficient idle period
           |
           v
  Create empty TransactionPlan
           |
           v
  Correlation = ("loopback", 0)
           |
           v
  Send request to W


W:
  Read global idx
           |
           v
  Determine pre_commit
           |
           v
  Forward empty plan to U


U:
  Catch up through pre_commit
           |
           v
  Finish empty transaction
           |
           v
  Handler::respond()
           |
           v
  Recognize ("loopback", 0)
           |
           v
  Discard completion
```

### 6.6. Concurrency and ordering guarantees

| Component | Input queue | Responsibility |
|---|---|---|
| H — Handler | stdin | Parse client requests and send responses. |
| W — Writer | H -> W channel, plus Syncer requests | Serialize commit coordination and interact with seq-kv. |
| U — View Updater | W -> U channel | Maintain the DB view and resolve transaction plans. |
| Syncer | Idle timer | Request opportunistic background synchronization. |

The architecture provides the following guarantees:

1. **Single ownership:** U is the only component allowed to modify `last_commit` and `view`.
2. **Ordered resolution:** U processes transaction plans sequentially, preventing their database views from being mixed.
3. **Monotonic synchronization:** W submits nondecreasing `pre_commit` positions.
4. **Read-your-writes:** `TransactionPlan` resolves reads satisfied by preceding writes within the same transaction.
5. **Snapshot consistency:** Queries are resolved before U applies the transaction's own writes.
6. **Independent progress:** W can continue committing while U catches up.
7. **Background synchronization:** Syncer keeps the local view fresh during idle periods without interfering unnecessarily with real transactions.
8. **Request correlation:** Every completed transaction carries its original `(src, id)` tuple. The reserved `("loopback", 0)` tuple identifies background synchronization.

The central architectural separation remains:

- **H owns client request handling.**
- **W owns distributed commit coordination.**
- **U owns local database state and transaction resolution.**
- **Syncer owns opportunistic synchronization scheduling.**

---

## 7. Important implementation considerations

### A. Protect local state

The View Updater owns modifications to `DbState`.

Use a synchronization primitive to protect `last_commit`, `view`, and snapshot access.

Do not hold the state lock while performing seq-kv network requests. Fetching records and attempting commits must not block unrelated local operations unnecessarily.

The Writer must not directly modify `last_commit` or `view`.

### B. Preserve commit ordering

Never apply commit records out of order.

For example, if `last_commit` is 5, only `commit/6` can be applied next.

The View Updater may fetch commits 6 through 10 concurrently, but must apply them in the order 6, 7, 8, 9, 10.

### C. Preserve transaction snapshots

A transaction committed at position `n` must resolve its unresolved reads against the database state after commits `1..=n-1`.

The View Updater may already have advanced beyond `n-1` by the time the Writer requests the snapshot.

Therefore, providing only the latest mutable `view` is insufficient.

The implementation must support retrieving an exact historical snapshot, for example through:

- Versioned snapshots retained for active transactions.
- MVCC (Multi-Version Concurrency Control).
- A coordinated snapshot boundary between the Writer and View Updater.

The Writer must never resolve queries against a view containing commits greater than or equal to its own commit position.

### D. Handle non-CAS errors separately

Error code 22 represents an expected CAS conflict.

Network failures, timeouts, and other seq-kv errors must not be interpreted as CAS conflicts.

A timeout can leave the outcome of a CAS operation uncertain. Before retrying, the Writer must inspect the relevant index and commit record to determine whether its write set was actually published.

### E. Seq-kv CAS value representation

The WAL record is a collection of `(key, value)` tuples, not a `usize`.

The CAS request representation must therefore support structured JSON values for `from` and `to`, or use separate typed request variants for index CAS and record CAS.

The `to` value for CAS B must serialize the complete write set.

---

## 8. Core correctness properties

The design should preserve these properties:

1. **Single owner per commit slot:** CAS B ensures only one write set can occupy a commit key.
2. **Contiguous application:** Local database views only advance through consecutive commit records.
3. **Read-your-writes:** `TransactionPlan` resolves reads satisfied by preceding writes within the same transaction.
4. **Snapshot reads:** Unresolved reads are evaluated against the view immediately before the transaction's own commit.
5. **Write ordering:** Commit records are applied in ascending index order.
6. **Independent progress:** Writers can continue committing while the View Updater fetches and applies outstanding WAL records.
7. **Local consistency:** Only the View Updater modifies the materialized view and its `last_commit` pointer.

The central rules are:

- **CAS B determines whether a transaction owns a commit slot.**
- **`nxt` determines which commit position the Writer attempts.**
- **`last_commit` determines how far the local database view has progressed.**
- **The View Updater is the sole owner of local view updates.**
- **A transaction's reads must use the snapshot immediately preceding its commit position.**