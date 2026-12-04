"""Deterministic regression tests for the hardest interleavings.

Every scenario here pins an exact expected row set -- no "it looks right".
"""
import unittest

import _path  # noqa: F401

from minidb import Database, StatementError, SubscriptionError


def ids(db):
    return [r["id"] for r in db.query("SELECT id FROM t")]


class TestTentativeRowsNeverCrossBoundary(unittest.TestCase):
    """A statement that produces tentative rows then fails must leave no
    delta entry, regardless of when the subscriber polls."""

    def setUp(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, qty INT)")
        self.db.execute("INSERT INTO t VALUES (1,10),(2,20)")

    def test_poll_before_and_after_failure(self):
        sub = self.db.subscribe("t", ["id", "qty"], coalesce=False)
        with self.assertRaises(StatementError):
            self.db.execute("INSERT INTO t VALUES (3,30),(1,99)")
        self.assertEqual(sub.poll().changes, [])
        self.db.execute("INSERT INTO t VALUES (4,40)")
        batch = sub.poll()
        self.assertEqual([(c.op, c.pk) for c in batch], [("insert", 4)])
        self.assertEqual(sub.materialize(),
                         [{"id": 1, "qty": 10}, {"id": 2, "qty": 20},
                          {"id": 4, "qty": 40}])

    def test_failure_inside_open_txn_then_commit(self):
        sub = self.db.subscribe("t", ["id", "qty"], coalesce=False)
        self.db.execute("BEGIN")
        self.db.execute("INSERT INTO t VALUES (5,50)")
        # The second statement fails; statement-level undo must not undo the
        # successful INSERT above it.
        with self.assertRaises(StatementError):
            self.db.execute("INSERT INTO t VALUES (1,0)")
        self.db.execute("COMMIT")
        self.assertEqual([(c.op, c.pk) for c in sub.poll()], [("insert", 5)])
        self.assertEqual(sub.materialize(),
                         [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}, {"id": 5, "qty": 50}])

    def test_rollback_after_failure_publishes_nothing(self):
        sub = self.db.subscribe("t", ["id", "qty"], coalesce=False)
        self.db.execute("BEGIN")
        self.db.execute("INSERT INTO t VALUES (6,60)")
        with self.assertRaises(StatementError):
            self.db.execute("UPDATE t SET qty = qty / 0 WHERE id = 1")
        self.db.execute("ROLLBACK")
        self.assertEqual(sub.poll().changes, [])
        self.assertEqual(sub.materialize(), [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])

    def test_state_at_ignores_rolled_back_and_failed_rows(self):
        # Point a resume at a token that preceded a failed statement and an
        # explicit rollback; the reconstructed state must be exact.
        token = self.db.seq
        state = self.db.open_cursor("t", ["id", "qty"])[1]
        with self.assertRaises(StatementError):
            self.db.execute("INSERT INTO t VALUES (7,70),(1,1)")
        self.db.execute("BEGIN")
        self.db.execute("INSERT INTO t VALUES (8,80)")
        self.db.execute("ROLLBACK")
        self.assertEqual(self.db.state_at("t", ["id", "qty"], token), state)
        resumed = self.db.resume_subscription("t", ["id", "qty"], token, state=state)
        self.assertEqual(resumed.poll().changes, [])
        self.assertEqual(resumed.materialize(), state)


class TestSnapshotDeltaCrossing(unittest.TestCase):
    """Snapshot and delta must partition the write stream with no gap and no
    overlap, even when a subscriber is created mid-transaction."""

    def test_subscribe_between_statement_and_commit(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, qty INT)")
        self.db.execute("INSERT INTO t VALUES (1,10)")
        self.db.execute("BEGIN")
        self.db.execute("INSERT INTO t VALUES (2,20)")     # tentative
        sub = self.db.subscribe("t", ["id", "qty"])         # sees only row 1
        self.db.execute("INSERT INTO t VALUES (3,30)")      # still tentative
        self.db.execute("COMMIT")
        batch = sub.poll()
        self.assertEqual([(c.op, c.pk) for c in batch], [("insert", 2), ("insert", 3)])
        self.assertEqual(sub.materialize(),
                         [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}, {"id": 3, "qty": 30}])

    def test_two_subscribers_created_on_either_side_of_a_commit(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, qty INT)")
        self.db.execute("INSERT INTO t VALUES (1,10)")
        early = self.db.subscribe("t", ["id", "qty"])
        self.db.execute("INSERT INTO t VALUES (2,20)")
        late = self.db.subscribe("t", ["id", "qty"])
        self.db.execute("INSERT INTO t VALUES (3,30)")
        eb, lb = early.poll(), late.poll()
        self.assertEqual([c.pk for c in eb], [2, 3])
        self.assertEqual([c.pk for c in lb], [3])
        self.assertEqual(early.materialize(),
                         [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}, {"id": 3, "qty": 30}])
        self.assertEqual(late.materialize(),
                         [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}, {"id": 3, "qty": 30}])

    def test_interleaved_polls_keep_identical_state(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, qty INT)")
        a = self.db.subscribe("t", ["id", "qty"])
        b = self.db.subscribe("t", ["id", "qty"])
        for i in range(1, 11):
            self.db.execute("INSERT INTO t VALUES (%d,%d)" % (i, i * 10))
            # a lags by one commit throughout.
            if i > 1:
                a.poll()
            b.poll()
        a.poll()
        self.assertEqual(a.materialize(), b.materialize())
        self.assertEqual(a.materialize(), self.db.state_at("t", ["id", "qty"], self.db.seq))

    def test_delete_reinsert_across_snapshot(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, qty INT)")
        self.db.execute("INSERT INTO t VALUES (1,10),(2,20)")
        before = self.db.subscribe("t", ["id", "qty"], coalesce=False)
        self.db.execute("DELETE FROM t WHERE id = 1")
        mid_token, mid_state = self.db.open_cursor("t", ["id", "qty"])
        mid = self.db.subscribe("t", ["id", "qty"], coalesce=False)
        self.db.execute("INSERT INTO t VALUES (1,11)")
        self.assertEqual([(c.op, c.pk, c.after) for c in before.poll()],
                         [("delete", 1, None), ("insert", 1, {"id": 1, "qty": 11})])
        self.assertEqual([(c.op, c.pk) for c in mid.poll()], [("insert", 1)])
        self.assertEqual(before.materialize(),
                         [{"id": 1, "qty": 11}, {"id": 2, "qty": 20}])
        self.assertEqual(mid.materialize(), before.materialize())
        self.assertEqual(self.db.state_at("t", ["id", "qty"], mid_token), mid_state)


class TestReconnectExactness(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, name STRING, qty INT)")
        self.db.execute("INSERT INTO t VALUES (1,'a',10),(2,'b',20),(3,'c',30)")

    def test_reconnect_after_partial_batch(self):
        sub = self.db.subscribe("t", ["id", "qty"], coalesce=False)
        self.db.execute("INSERT INTO t VALUES (4,'d',40),(5,'e',50),(6,'f',60)")
        sub.poll(limit=2)                      # consumed 4 and 5 only
        state, token = sub.materialize(), sub.token
        sub.close()
        self.db.execute("DELETE FROM t WHERE id = 2")
        self.db.execute("BEGIN")
        self.db.execute("UPDATE t SET qty = 99 WHERE id = 3")
        self.db.execute("ROLLBACK")
        again = self.db.resume_subscription("t", ["id", "qty"], token, state=state)
        self.assertEqual(again.initial_snapshot,
                         [{"id": 1, "qty": 10}, {"id": 2, "qty": 20},
                          {"id": 3, "qty": 30}, {"id": 4, "qty": 40},
                          {"id": 5, "qty": 50}])
        deltas = again.poll()
        self.assertEqual([(c.op, c.pk) for c in deltas], [("insert", 6), ("delete", 2)])
        self.assertEqual(again.materialize(),
                         [{"id": 1, "qty": 10}, {"id": 3, "qty": 30},
                          {"id": 4, "qty": 40}, {"id": 5, "qty": 50},
                          {"id": 6, "qty": 60}])
        self.assertEqual(again.materialize(),
                         self.db.state_at("t", ["id", "qty"], self.db.seq))

    def test_reconnect_rejects_tampered_state(self):
        token, state = self.db.open_cursor("t", ["id", "qty"])
        with self.assertRaises(SubscriptionError):
            self.db.resume_subscription("t", ["id", "qty"], token,
                                        state=state[:-1])
        with self.assertRaises(SubscriptionError):
            self.db.resume_subscription("t", ["id"], token,
                                        state=[{"id": 1, "qty": 10}])

    def test_reconnect_after_txn_that_was_rolled_back(self):
        # A disconnect happens "during" a rolled-back transaction: the
        # resumed client must receive only the rows that actually committed.
        token, state = self.db.open_cursor("t", ["id", "qty"])
        self.db.execute("BEGIN")
        self.db.execute("INSERT INTO t VALUES (9,'i',90)")
        sub = self.db.subscribe("t", ["id", "qty"])
        self.db.execute("ROLLBACK")
        self.assertEqual(sub.poll().changes, [])
        resumed = self.db.resume_subscription("t", ["id", "qty"], token, state=state)
        self.assertEqual(resumed.poll().changes, [])
        self.assertEqual(resumed.materialize(), state)


class TestProjectionContract(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, name STRING, qty INT)")
        self.db.execute("INSERT INTO t VALUES (1,'a',10)")

    def test_pk_required_in_projection(self):
        with self.assertRaises(SubscriptionError):
            self.db.subscribe("t", ["name"])

    def test_two_projections_same_token(self):
        wide = self.db.subscribe("t", ["id", "name", "qty"])
        narrow = self.db.subscribe("t", ["id", "qty"])
        self.assertEqual(wide.token, narrow.token)
        self.db.execute("UPDATE t SET name = 'z' WHERE id = 1")
        self.db.execute("INSERT INTO t VALUES (2,'b',20)")
        self.assertEqual([(c.op, c.pk) for c in wide.poll()], [("update", 1), ("insert", 2)])
        self.assertEqual([(c.op, c.pk) for c in narrow.poll()], [("insert", 2)])
        self.assertEqual(wide.materialize(), [{"id": 1, "name": "z", "qty": 10},
                                              {"id": 2, "name": "b", "qty": 20}])
        self.assertEqual(narrow.materialize(), [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])


if __name__ == "__main__":
    unittest.main()
