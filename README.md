"""minidb -- a miniature MVCC database with incremental subscriptions.

This is a compact, readable implementation of the mechanics behind
"database change feeds" (MongoDB change streams, Postgres logical
replication, RethinkDB changefeeds). It is not a production storage engine:
everything lives in memory, there is one writer, and SQL support is a
deliberate subset. The point is the *semantics*, which are exactly the ones
real systems have to get right:

1. **Consistent snapshot seeding.** A subscriber is created from a
   single, atomic view of committed state, plus a token that identifies
   that view.
2. **Committed deltas only.** After the snapshot, the subscriber receives
   only committed changes, in commit order, strictly after its token.
3. **Tentative rows cannot escape.** The engine stages rows while a
   statement/transaction is running. If the statement fails, those rows are
   undone. They are never visible to `SELECT`, a snapshot, or a delta.
4. **Independent progress & projection.** Two live subscribers may see
   different columns and consume at different rates; neither affects the
   other's output or token.
5. **Exact resumption.** A disconnected subscriber saves its token and row
   set, and a reconnect delivers exactly the changes it missed -- or
   refuses, if its history has been garbage-collected.

## Layout

| module | role |
|---|---|
| `minidb/sql.py` | tokenizer + recursive-descent parser for the supported grammar |
| `minidb/store.py` | `Schema`, immutable `Row`, `Table` row store, `ChangeLog` |
| `minidb/db.py` | engine: transactions, statement savepoints, commit, snapshots, GC |
| `minidb/subscription.py` | `Subscription`, `Change`, `ChangeBatch`, coalescing |
| `minidb/bench.py` | recompute-vs-delta benchmark |
| `tests/` | stdlib `unittest` suite (61 tests, incl. randomized cross-check) |

## Quick start

`python3 demo.py` runs the three scenarios below with assertions.

```python
from minidb import Database

db = Database()
db.execute("CREATE TABLE items (id INT PRIMARY KEY, name STRING, qty INT)")
db.execute("INSERT INTO items VALUES (1,'apple',10),(2,'pear',20)")

# Snapshot + token, atomically.
sub = db.subscribe("items", ["id", "qty"])

db.execute("BEGIN")
db.execute("INSERT INTO items VALUES (3,'plum',30)")
db.execute("UPDATE items SET qty = 11 WHERE id = 1")
# A failing statement undoes only its own tentative rows:
try:
    db.execute("INSERT INTO items VALUES (1,'dup',0)")
except Exception:
    pass
db.execute("COMMIT")

batch = sub.poll()          # ChangeBatch(token=..., changes=[insert 3, update 1])
assert len(batch) == 2
assert sub.materialize() == [
    {"id": 1, "qty": 11}, {"id": 2, "qty": 20}, {"id": 3, "qty": 30},
]
```

### Supported SQL

```
CREATE TABLE [IF NOT EXISTS] t (col TYPE [PRIMARY KEY|NOT NULL], ...)
DROP TABLE [IF EXISTS] t
INSERT INTO t [(cols...)] VALUES (...), (...)
UPDATE t SET col = expr, ... [WHERE expr]
DELETE FROM t [WHERE expr]
SELECT * | cols FROM t [WHERE expr] [ORDER BY col [ASC|DESC], ...]
BEGIN | START TRANSACTION | COMMIT | ROLLBACK
```

Expressions: literals, columns, `+ - * /`, `= <> != < <= > >=`,
`IS [NOT] NULL`, `AND`/`OR`/`NOT`, parentheses. Every table needs a primary
key (the delta feed is keyed by it).

## The semantics, precisely

### Tentative rows and statement-level undo

Mutations go to a private staging area (`Transaction.staged`) via
`Transaction.stage`, which records an undo entry *before* overwriting.
`run()` takes a savepoint (`len(undo)`) before dispatching each statement:

```
BEGIN; INSERT 3; INSERT 3 (fails); INSERT 4; COMMIT
        -> stages {3}, {3} fails -> undo back to before the 2nd INSERT,
           which leaves 3 intact; 4 is staged; COMMIT publishes 3 and 4.
```

Only `commit()` moves staged rows into `Table.rows` and appends `Change`
records to the log. So "tentative rows" literally never exist in observable
state: `open_cursor`, `subscribe`, and `poll` read committed data only. The
unit test `test_statement_undo_restores_earlier_tentative_image` pins this.

`Database.begin_manual()` exposes the staging area to tests
(`commit.staged_rows()`), so the "engine produces tentative rows first, then
fails" scenario is directly observable.

### Snapshot/delta partition

Each committed change gets a globally unique, increasing `seq` (not one id
per commit -- see the design note below). A snapshot returns the rows and
`db.seq` atomically (`open_cursor`); `subscribe()` does exactly that. A
subscription's `poll()` returns log entries with `seq > token` and advances
the token past every consumed entry. Therefore:

* changes at or before the snapshot are excluded (no duplication),
* changes after it are delivered exactly once (no gap),
* a subscriber created *inside* an open transaction seeds from committed
   rows and picks up the transaction's changes when it commits.

Per-change (rather than per-commit) sequences matter because `poll(limit=n)`
may split one multi-row commit across batches. With per-commit ids, resuming
"after seq S" would skip the remainder of that commit. The test
`test_limited_poll_mid_commit_does_not_skip` catches exactly that regression.

### Projections and independent progress

A subscription stores its own `columns`, `token`, and consumed changes.
The log is projection-agnostic; projection is applied at delivery
(`Change.payload`). Acknowledged consequence: an update that only touches
hidden columns appears (uncoalesced) as an update with identical before/after
images. With the default `coalesce=True` such a change nets out to nothing.

Subscriptions **must include the primary key** in their projection, since
deltas address rows by key.

### Coalescing

`coalesce=True` (default) folds all changes for a key within one poll into
its net effect: `insert+update -> insert(final)`, `insert+delete -> none`,
`update+delete -> delete(pre-batch image)`, `update A -> update B -> update A
-> none`. `coalesce=False` emits the raw per-change stream. Both leave
`materialize()` identical.

### Concurrent (or interleaved) subscribers

Single-writer in-memory engine, so "active subscribers" means two objects
over one database with different columns/tokens/poll schedules. One polling
never changes another's token; both materialize to the same row set at their
own positions (`test_interleaved_polls_keep_identical_state`).

### Disconnect / reconnect

```python
token = sub.token
state = sub.materialize()      # what the client has at token
sub.close()
# ... writes happen ...
sub2 = db.resume_subscription(table, columns, token, state=state)
```

`resume_subscription` does not trust the client: it reconstructs the exact
state at `token` by rewinding the retained log (`state_at`), and raises
`SubscriptionError` if the supplied rows differ. Then it seeds the new
subscription with that state and delivers exactly the missed changes. A
resume whose token is below the GC horizon also raises -- loudly, rather
than silently skipping changes.

### Garbage collection

`db.gc_log(token)` drops entries `<= token`; `db.gc_log()` (no argument)
keeps the oldest live subscription's position, i.e. it never breaks a live
subscriber. Memory of the log is the price of resumability: a laggard pins
the log, and the way to free it is for that subscriber to catch up, close,
or be explicitly cut loose.

## Benchmark: recompute vs. retained delta

`python3 -m minidb.bench` replays the same mixed insert/update/delete
workload (identical, pre-parsed statements) against two engines:

* **rescan** -- no delta log; after every commit the subscriber re-reads
  and re-projects all rows (`open_cursor`). Engine commit cost is minimal;
  subscriber cost is O(rows) per commit.
* **delta** -- the default engine; commit builds a `Change` per net changed
  row and the subscriber polls O(changes) per commit. Retained log memory
  grows until GC.

Sample output (CPython 3.11, one core, 300 commits of 2 changes each):

```
rows     commits  e2e rescan   e2e delta    speedup    engine ovh   log KiB      agree
-----------------------------------------------------------------------------------------
200      300      25.0         6.9          3.37-3.64   <1.2         ~726         True
1000     300      101.5        7.1          12.8-14.7   <1.2         ~733         True
5000     300      519.8        6.9          69-75       <1.2         ~738         True
```

Reading it honestly:

* The delta path's end-to-end cost is nearly flat in table size (~7 ms
  here) because the subscriber pays per changed row and the commit
  bookkeeping is a small fraction of the write itself.
* The rescan path grows linearly with rows and is ~3.6x / ~14x / ~75x
  slower at 200 / 1000 / 5000 rows, and worsens as the table grows.
* The engine-side delta overhead is sub-millisecond and partly inside
  timing noise (`engine ovh` swings between ~0.6 and ~1.1 ms across
  repeats); the win is on the *subscriber* side, not on the writer.
* The delta engine retains ~0.7 MiB of log for 600 changes until GC;
  the rescan engine retains nothing. That is the explicit trade.

Regenerate with `python3 -m minidb.bench --sizes 200,1000,5000 --commits 300`,
`--json` for machine-readable output, or `--sizes 4000 --commits 60` on a
small machine. The suite also asserts the delta path is materially faster at
scale (`tests/test_bench.py`), so a future regression that erases the
advantage fails CI.

## Tests

```bash
python3 -m unittest discover -s tests -p 'test_*.py'
```

Coverage: SQL basics, statement/txn atomicity, manual-commit boundary,
snapshot/delta crossing, projections, progress slicing, coalescing, log GC,
resume verification and rejection, plus a randomized differential test over
40 seeds that interleaves writes, failed statements, rollbacks, partial polls,
and disconnects/resumes, checking every subscriber against the
independently reconstructed ground truth.
"""
