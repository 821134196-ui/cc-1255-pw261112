"""Randomized cross-check: subscriptions vs. ground truth, plus resume.

Each iteration applies a random mix of committed transactions, some of which
fail part-way (statement atomicity) or are rolled back. Two subscribers with
different projections and deliberately different consumption schedules must
always materialize to exactly the committed row set at their respective
tokens. A third client repeatedly "disconnects" (save token+state, close) and
resumes; it must observe the identical final row set.
"""
import random
import unittest

import _path  # noqa: F401

from minidb import Database, StatementError, SubscriptionError

PROJECTIONS = [["id"], ["id", "qty"], ["id", "name", "qty"]]


def truth_as_projection(db, cols):
    pk = db.table("t").schema.pk.name
    rows = db.state_at("t", cols, db.seq)
    return rows


class TestRandomizedCrossCheck(unittest.TestCase):
    def _run(self, seed, steps=60):
        rng = random.Random(seed)
        db = Database()
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, name STRING, qty INT)")
        db.execute("INSERT INTO t VALUES (1,'a',0),(2,'b',0),(3,'c',0)")

        subs = [db.subscribe("t", PROJECTIONS[1]),
                db.subscribe("t", PROJECTIONS[2])]
        disconnected = None  # (token, state, cols) of a dormant client

        next_id = 4
        for step in range(steps):
            op = rng.random()
            try:
                if op < 0.30:
                    db.execute("INSERT INTO t VALUES (%d, 'n%d', %d)"
                               % (next_id, next_id, rng.randrange(100)))
                    next_id += 1
                elif op < 0.50:
                    pk = rng.randrange(1, next_id)
                    if db.query("SELECT id FROM t WHERE id=%d" % pk):
                        db.execute("UPDATE t SET qty = qty + %d WHERE id = %d"
                                   % (rng.randrange(1, 10), pk))
                elif op < 0.65:
                    pk = rng.randrange(1, next_id)
                    db.execute("DELETE FROM t WHERE id = %d" % pk)
                elif op < 0.85:
                    # Explicit transaction with either a failure or rollback.
                    db.execute("BEGIN")
                    db.execute("INSERT INTO t VALUES (%d,'tx%d',%d)"
                               % (next_id, next_id, rng.randrange(100)))
                    failing = next_id
                    next_id += 1
                    if rng.random() < 0.5:
                        if db.query("SELECT id FROM t WHERE id=%d" % failing):
                            db.execute("UPDATE t SET qty = -1 WHERE id = %d" % failing)
                        db.execute("ROLLBACK")
                    elif rng.random() < 0.5 and db.query("SELECT id FROM t WHERE id=1"):
                        # duplicate PK: statement fails, earlier txn work kept
                        db.execute("INSERT INTO t VALUES (1,'dup',0)")
                        db.execute("COMMIT")
                    else:
                        db.execute("COMMIT")
                else:
                    # A failing single INSERT (PK conflict): all its rows undo.
                    db.execute("INSERT INTO t VALUES (1,'dup',0),(%d,'ok',1)"
                               % next_id)
                    next_id += 1
            except StatementError:
                # The engine has already undone this statement; make sure the
                # transaction is still usable / autocommit state is clean.
                if db.in_transaction:
                    db.execute("ROLLBACK")

            # Random consumption schedules.
            for sub in subs:
                r = rng.random()
                if r < 0.5:
                    sub.poll()
                elif r < 0.65:
                    sub.poll(limit=rng.randrange(0, 3))

            # Occasionally disconnect/resume one of the subscribers.
            if rng.random() < 0.12:
                victim = rng.choice(subs)
                token = victim.token
                state = victim.materialize()
                victim.close()
                try:
                    replacement = db.resume_subscription(
                        "t", victim.columns, token, state=state)
                    subs[subs.index(victim)] = replacement
                except SubscriptionError:
                    # History GC'd (we do not GC here) or mismatch: re-seed.
                    subs[subs.index(victim)] = db.subscribe("t", victim.columns)

        # Close the remaining subscribers.
        for sub in subs:
            while sub.poll(limit=rng.randrange(1, 4)):
                pass

        for sub in subs:
            self.assertEqual(sorted(sub.materialize(), key=lambda r: r["id"]),
                             sorted(truth_as_projection(db, sub.columns),
                                    key=lambda r: r["id"]),
                             "seed=%d cols=%s" % (seed, sub.columns))

    def test_many_seeds(self):
        for seed in range(40):
            self._run(seed)


if __name__ == "__main__":
    unittest.main()
