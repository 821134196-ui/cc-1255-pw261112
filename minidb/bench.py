"""Cost comparison: "recompute after commit" vs. "retain a delta log".

The same write workload is replayed against two engines:

  A. ``Database(enable_delta_log=False)``. Commit publishes staged rows and
     does no delta bookkeeping. The subscriber refreshes by rescanning the
     whole table after each commit: O(rows*cols) read + project per commit.

  B. Default database. Commit additionally builds a ``Change`` per *net*
     changed row (before/after images) and appends it to the log. The
     subscriber refreshes by polling: O(changed rows) per commit, plus the
     log's retained memory until GC.

Two numbers are reported per size, because they are paid by different
parties:

  engine_ms  -- commit-time overhead of maintaining the log (B - A)
  catchup_ms -- subscriber-side refresh cost (incremental poll vs. rescan)

Run::

    python3 -m minidb.bench
    python3 -m minidb.bench --sizes 200,2000 --commits 200 --json
"""
from __future__ import annotations

import argparse
import json
import random
import time
from typing import Any, Dict, List

from .db import Database
from . import sql as sqlmod


def _build_workload(seed_count: int, commits: int, changes_per_commit: int,
                    seed: int):
    """Return (ddl_seed_sql, [commit_sql...]) for a mixed insert/update/delete mix."""
    rng = random.Random(seed)
    live = list(range(1, seed_count + 1))
    next_id = seed_count + 1
    seed_sql = "INSERT INTO t VALUES " + ",".join(
        "(%d,'r%d',%d)" % (i, i, rng.randrange(1, 1000)) for i in live)
    batches: List[str] = []
    for _ in range(commits):
        stmts = []
        for _ in range(changes_per_commit):
            r = rng.random()
            if r < 0.35 or len(live) < 2:
                stmts.append("INSERT INTO t VALUES (%d,'r%d',%d)"
                             % (next_id, next_id, rng.randrange(1, 1000)))
                live.append(next_id)
                next_id += 1
            elif r < 0.80:
                pk = rng.choice(live)
                stmts.append("UPDATE t SET qty = qty + %d WHERE id = %d"
                             % (rng.randrange(1, 9), pk))
            else:
                pk = rng.choice(live)
                live.remove(pk)
                stmts.append("DELETE FROM t WHERE id = %d" % pk)
        batches.append(";".join(stmts))
    return seed_sql, batches


def _time(fn) -> float:
    t0 = time.perf_counter()
    fn()
    return time.perf_counter() - t0


def run_benchmark(rows: int = 500, commits: int = 300,
                  changes_per_commit: int = 2, seed: int = 11,
                  include_memory: bool = True,
                  repeats: int = 7) -> Dict[str, Any]:
    seed_sql, batches = _build_workload(rows, commits, changes_per_commit, seed)
    ddl = "CREATE TABLE t (id INT PRIMARY KEY, name STRING, qty INT)"

    # Parse once. Replaying pre-parsed ASTs removes the (identical) parser
    # cost from both engines, so the measured difference is the engine's
    # commit-time delta bookkeeping -- which is the thing being compared.
    seed_ast = sqlmod.parse(seed_sql)
    batch_ast = [sqlmod.parse(sql) for sql in batches]
    flat_ast = [st for parsed in batch_ast for st in parsed]

    # End-to-end: every commit is followed by the subscriber refresh.
    # Strategy A = same commit + full rescan. Strategy B = commit + poll.
    # (A no-log engine has nothing to poll, so "rescan" is its only option;
    # that is precisely the point.)
    def replay_a(db) -> None:
        for parsed in batch_ast:
            for st in parsed:
                db.run(st)
            db.open_cursor("t", ["id", "qty"])

    def replay_b(db, sub) -> None:
        for parsed in batch_ast:
            for st in parsed:
                db.run(st)
            batch = sub.poll()

    e2e_a = float("inf")
    write_a = float("inf")
    rescan_secs = float("inf")
    e2e_b = float("inf")
    write_b = float("inf")
    poll_secs = float("inf")
    final_a = final_b = final_sub = None
    logged = 0
    log_bytes = 0

    # End-to-end replay: every commit is followed by the subscriber refresh.
    # A = write + full rescan (no log). B = write + log + delta poll.
    def replay_a(db) -> None:
        for parsed in batch_ast:
            for st in parsed:
                db.run(st)
            db.open_cursor("t", ["id", "qty"])

    def replay_b(db, sub) -> None:
        for parsed in batch_ast:
            for st in parsed:
                db.run(st)
            sub.poll()

    def fresh(delta_log: bool):
        db = Database(enable_delta_log=delta_log)
        db.execute(ddl)
        for stmt in seed_ast:
            db.run(stmt)
        return db

    for _ in range(repeats):
        db_a = fresh(False)
        write_a = min(write_a, _time(lambda: [db_a.run(st) for st in flat_ast]))
        final_a = sorted(db_a.table("t").rows)

        db_b = fresh(True)
        db_b.gc_log(db_b.seq)  # log size reflects measured commits only
        sub_b = db_b.subscribe("t", ["id", "qty"])
        write_b = min(write_b, _time(lambda: [db_b.run(st) for st in flat_ast]))
        logged = max(logged, db_b.change_count())
        log_bytes = max(log_bytes, sum(_deep_size(e) for e in db_b._log.entries))
        final_b = sorted(db_b.table("t").rows)
        t0 = time.perf_counter()
        while sub_b.poll(limit=changes_per_commit * 4).changes:
            pass
        poll_secs = min(poll_secs, time.perf_counter() - t0)
        final_sub = sorted(r["id"] for r in sub_b.materialize())

        # Subscriber-only rescan cost (no writes, just re-reads per commit).
        db_r = fresh(False)
        t0 = time.perf_counter()
        for _ in range(commits):
            db_r.open_cursor("t", ["id", "qty"])
        rescan_secs = min(rescan_secs, time.perf_counter() - t0)

        db_e = fresh(False)
        e2e_a = min(e2e_a, _time(lambda: replay_a(db_e)))

        db_e2 = fresh(True)
        sub_e2 = db_e2.subscribe("t", ["id", "qty"])
        e2e_b = min(e2e_b, _time(lambda: replay_b(db_e2, sub_e2)))

    # Verification: all three views agree on ids.
    agree = final_a == final_b == final_sub
    assert agree

    result: Dict[str, Any] = {
        "rows": rows,
        "commits": commits,
        "changes_per_commit": changes_per_commit,
        "final_rows": len(final_a),
        "end_to_end_ms_rescan": e2e_a * 1000,
        "end_to_end_ms_delta": e2e_b * 1000,
        "end_to_end_speedup": (e2e_a / e2e_b) if e2e_b else float("inf"),
        "engine_write_ms_no_log": write_a * 1000,
        "engine_write_ms_with_log": write_b * 1000,
        "engine_overhead_ms": (write_b - write_a) * 1000,
        "engine_overhead_per_change_ms":
            (write_b - write_a) * 1000 / max(1, logged),
        "subscriber_commit_ms": rescan_secs * 1000,
        "subscriber_poll_ms": poll_secs * 1000,
        "subscriber_overhead_ms": (rescan_secs - poll_secs) * 1000,
        "log_entries": logged,
        "rows_rescanned_per_commit": rows,
        "changes_per_commit_actual": logged / max(1, commits),
        "agree": agree,
    }
    if include_memory:
        result["log_bytes_approx"] = log_bytes
        result["log_entry_bytes_approx"] = log_bytes / max(1, logged)
    return result


def _deep_size(obj, seen=None) -> int:
    """Rough retained size of a Change (nested Rows/dicts counted)."""
    import sys
    if seen is None:
        seen = set()
    oid = id(obj)
    if oid in seen:
        return 0
    seen.add(oid)
    size = sys.getsizeof(obj)
    if isinstance(obj, dict):
        size += sum(_deep_size(k, seen) + _deep_size(v, seen)
                    for k, v in obj.items())
    elif isinstance(obj, (list, tuple, set, frozenset)):
        size += sum(_deep_size(x, seen) for x in obj)
    elif hasattr(obj, "__dict__"):
        size += _deep_size(obj.__dict__, seen)
    else:
        for slot in getattr(type(obj), "__slots__", ()):
            if hasattr(obj, slot):
                size += _deep_size(getattr(obj, slot), seen)
    return size


def _print_table(results: List[Dict[str, Any]]) -> None:
    header = ("%-8s %-8s %-12s %-12s %-10s %-12s %-12s %-8s"
              % ("rows", "commits", "e2e rescan", "e2e delta", "speedup",
                 "engine ovh", "log KiB", "agree"))
    print(header)
    print("-" * len(header))
    for r in results:
        print("%-8d %-8d %-12.1f %-12.1f %-10.2f %-12.2f %-12.1f %-8s"
              % (r["rows"], r["commits"], r["end_to_end_ms_rescan"],
                 r["end_to_end_ms_delta"], r["end_to_end_speedup"],
                 r["engine_overhead_ms"],
                 r.get("log_bytes_approx", 0) / 1024.0, r["agree"]))
    print()
    for r in results:
        print("rows=%d: subscriber rescans %d rows x2 cols per commit, delta "
              "poll yields %.1f changes/commit; log holds %d entries"
              % (r["rows"], r["rows_rescanned_per_commit"],
                 r["changes_per_commit_actual"], r["log_entries"]))
    print()
    print("e2e rescan = per commit: write + full re-read & re-project (no log)")
    print("e2e delta  = per commit: write + log bookkeeping + change poll")
    print("engine ovh = extra commit-time cost from maintaining the log")
    print("log KiB    = retained delta-log memory at end of run (before GC)")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="recompute-vs-delta cost comparison")
    p.add_argument("--sizes", default="200,1000,5000")
    p.add_argument("--commits", type=int, default=300)
    p.add_argument("--changes-per-commit", type=int, default=2)
    p.add_argument("--seed", type=int, default=11)
    p.add_argument("--json", action="store_true")
    args = p.parse_args(argv)
    sizes = [int(x) for x in args.sizes.split(",") if x.strip()]
    results = [run_benchmark(r, args.commits, args.changes_per_commit, args.seed)
               for r in sizes]
    if args.json:
        print(json.dumps(results, indent=2))
    else:
        _print_table(results)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
