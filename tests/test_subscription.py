"""Subscription semantics: snapshots, deltas, projections, progress, resume."""
import unittest

import _path  # noqa: F401

from minidb import Database, StatementError, SubscriptionError


class TestSnapshotSeed(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, name STRING, qty INT)")
        self.db.execute("INSERT INTO t VALUES (1,'a',10),(2,'b',20)")

    def test_snapshot_token_matches_rows(self):
        token, rows = self.db.open_cursor("t", ["id", "qty"])
        self.assertEqual(token, self.db.seq)
        self.assertEqual(rows, [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])

    def test_seed_then_delta_is_exact(self):
        sub = self.db.subscribe("t", ["id", "qty"])
        self.db.execute("INSERT INTO t VALUES (3,'c',30)")
        self.db.execute("DELETE FROM t WHERE id = 1")
        self.db.execute("UPDATE t SET qty = 25 WHERE id = 2")
        changes = sub.poll().changes
        self.assertEqual([c.op for c in changes], ["insert", "delete", "update"])
        self.assertEqual(sub.materialize(),
                         [{"id": 2, "qty": 25}, {"id": 3, "qty": 30}])
        self.assertEqual(sorted(r["id"] for r in self.db.query("SELECT id FROM t")),
                         [2, 3])

    def test_snapshot_inside_open_txn_sees_only_committed(self):
        self.db.execute("BEGIN")
        self.db.execute("INSERT INTO t VALUES (3,'c',30)")
        token, rows = self.db.open_cursor("t", ["id"])
        self.assertEqual(rows, [{"id": 1}, {"id": 2}])
        self.assertEqual(token, self.db.seq)
        self.db.execute("ROLLBACK")

    def test_delete_of_committed_row_absent_from_seed(self):
        self.db.execute("DELETE FROM t WHERE id = 1")
        sub = self.db.subscribe("t", ["id"])
        self.assertEqual(sub.initial_snapshot, [{"id": 2}])


class TestProjections(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, name STRING, qty INT)")

    def test_two_subscribers_different_projections(self):
        self.db.execute("INSERT INTO t VALUES (1,'a',10),(2,'b',20)")
        wide = self.db.subscribe("t", ["id", "name", "qty"])
        narrow = self.db.subscribe("t", ["id", "qty"])
        self.assertEqual(wide.initial_snapshot,
                         [{"id": 1, "name": "a", "qty": 10},
                          {"id": 2, "name": "b", "qty": 20}])
        self.assertEqual(narrow.initial_snapshot,
                         [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])
        self.db.execute("UPDATE t SET name = 'zz', qty = 99 WHERE id = 1")
        wb, nb = wide.poll(), narrow.poll()
        self.assertEqual(wb.changes[0].after, {"id": 1, "name": "zz", "qty": 99})
        self.assertEqual(nb.changes[0].after, {"id": 1, "qty": 99})
        # Same delta stream token: projections must not change progress.
        self.assertEqual(wb.token, nb.token)

    def test_update_touching_only_hidden_columns_still_delivered(self):
        self.db.execute("INSERT INTO t VALUES (1,'a',10)")
        narrow = self.db.subscribe("t", ["id", "qty"], coalesce=False)
        self.db.execute("UPDATE t SET name = 'b' WHERE id = 1")
        batch = narrow.poll()
        # The log is projection-agnostic, so the raw stream carries the update
        # with identical before/after images for this subscriber. Consumers
        # that only care about their row set can skip it (see next test).
        self.assertEqual(len(batch), 1)
        self.assertEqual(batch.changes[0].op, "update")
        self.assertEqual(batch.changes[0].before, {"id": 1, "qty": 10})
        self.assertEqual(batch.changes[0].after, {"id": 1, "qty": 10})

    def test_coalescing_drops_projection_invisible_update(self):
        self.db.execute("INSERT INTO t VALUES (1,'a',10)")
        narrow = self.db.subscribe("t", ["id", "qty"])
        self.db.execute("UPDATE t SET name = 'b' WHERE id = 1")
        self.assertEqual(len(narrow.poll()), 0)
        self.assertEqual(narrow.materialize(), [{"id": 1, "qty": 10}])

    def test_invalid_projection_rejected(self):
        self.db.execute("INSERT INTO t VALUES (1,'a',10)")
        with self.assertRaises(Exception):
            self.db.subscribe("t", ["id", "missing"])
        with self.assertRaises(Exception):
            self.db.subscribe("t", [])


class TestProgress(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, qty INT)")
        self.db.execute("INSERT INTO t VALUES (1,10)")

    def test_subscribers_advance_independently(self):
        a = self.db.subscribe("t", ["id", "qty"])
        b = self.db.subscribe("t", ["id", "qty"])
        self.db.execute("INSERT INTO t VALUES (2,20)")
        self.assertEqual(len(a.poll()), 1)
        self.assertEqual(len(a.poll()), 0)
        # b has not consumed anything yet and still sees the original delta.
        self.assertEqual(len(b.poll()), 1)
        self.assertEqual(a.token, b.token)

    def test_limited_poll_mid_commit_does_not_skip(self):
        sub = self.db.subscribe("t", ["id", "qty"])
        # One statement, one commit, three log changes.
        self.db.execute("INSERT INTO t VALUES (2,20),(3,30),(4,40)")
        first = sub.poll(limit=1)
        self.assertEqual(len(first), 1)
        second = sub.poll(limit=1)
        self.assertEqual(len(second), 1)
        self.assertNotEqual(first.changes[0].pk, second.changes[0].pk)
        rest = sub.poll()
        self.assertEqual(len(rest), 1)
        self.assertEqual(sub.materialize(),
                         [{"id": 1, "qty": 10}, {"id": 2, "qty": 20},
                          {"id": 3, "qty": 30}, {"id": 4, "qty": 40}])

    def test_coalescing_net_effects(self):
        sub = self.db.subscribe("t", ["id", "qty"])
        self.db.execute("BEGIN")
        self.db.execute("UPDATE t SET qty = 11 WHERE id = 1")
        self.db.execute("UPDATE t SET qty = 12 WHERE id = 1")
        self.db.execute("UPDATE t SET qty = 13 WHERE id = 1")
        self.db.execute("COMMIT")
        batch = sub.poll()
        self.assertEqual(len(batch), 1)
        ch = batch.changes[0]
        self.assertEqual(ch.op, "update")
        self.assertEqual(ch.before, {"id": 1, "qty": 10})
        self.assertEqual(ch.after, {"id": 1, "qty": 13})
        self.assertEqual(ch.seq, self.db.seq)

    def test_log_records_committed_net_effect_only(self):
        # Intra-transaction history (10 -> 11 -> 12) is not in the log: the
        # commit publishes one change from the pre-txn image to the final one.
        sub = self.db.subscribe("t", ["id", "qty"], coalesce=False)
        self.db.execute("BEGIN")
        self.db.execute("UPDATE t SET qty = 11 WHERE id = 1")
        self.db.execute("UPDATE t SET qty = 12 WHERE id = 1")
        self.db.execute("COMMIT")
        batch = sub.poll()
        self.assertEqual(len(batch), 1)
        ch = batch.changes[0]
        self.assertEqual((ch.before["qty"], ch.after["qty"]), (10, 12))

    def test_poll_is_idempotent_when_empty(self):
        sub = self.db.subscribe("t", ["id"])
        self.assertEqual(len(sub.poll()), 0)
        self.assertEqual(len(sub.poll()), 0)
        self.assertEqual(sub.token, self.db.seq)


class TestDeltaLog(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, qty INT)")
        self.db.execute("INSERT INTO t VALUES (1,10)")

    def test_state_at_rewinds_exactly(self):
        tokens = [self.db.seq]
        self.db.execute("INSERT INTO t VALUES (2,20)")
        tokens.append(self.db.seq)
        self.db.execute("DELETE FROM t WHERE id = 1")
        tokens.append(self.db.seq)
        self.db.execute("UPDATE t SET qty = 21 WHERE id = 2")
        tokens.append(self.db.seq)
        expected = [
            [{"id": 1, "qty": 10}],
            [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}],
            [{"id": 2, "qty": 20}],
            [{"id": 2, "qty": 21}],
        ]
        for tok, exp in zip(tokens, expected):
            self.assertEqual(self.db.state_at("t", ["id", "qty"], tok), exp)

    def test_resume_from_token_reproduces_final_state(self):
        started = self.db.subscribe("t", ["id", "qty"])
        token = started.token
        state = started.materialize()
        started.close()
        self.db.execute("INSERT INTO t VALUES (2,20)")
        self.db.execute("DELETE FROM t WHERE id = 1")
        resumed = self.db.resume_subscription("t", ["id", "qty"], token, state=state)
        resumed.poll()
        self.assertEqual(resumed.materialize(), self.db.state_at(
            "t", ["id", "qty"], self.db.seq))

    def test_resume_rejects_wrong_state(self):
        token = self.db.seq
        with self.assertRaises(SubscriptionError):
            self.db.resume_subscription("t", ["id"], token,
                                        state=[{"id": 99}])

    def test_resume_rejects_future_token(self):
        with self.assertRaises(SubscriptionError):
            self.db.resume_subscription("t", ["id"], self.db.seq + 1)

    def test_gc_makes_old_tokens_unresumable(self):
        token = self.db.seq
        self.db.execute("INSERT INTO t VALUES (2,20)")
        self.db.gc_log(self.db.seq)
        with self.assertRaises(SubscriptionError):
            self.db.resume_subscription("t", ["id"], token)
        # A fresh snapshot still works after GC.
        fresh = self.db.subscribe("t", ["id"])
        self.assertEqual(len(fresh.initial_snapshot), 2)

    def test_log_disabled_refuses_subscription(self):
        db = Database(enable_delta_log=False)
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, qty INT)")
        with self.assertRaises(SubscriptionError):
            db.subscribe("t", ["id"])

    def test_poll_ignores_changes_to_other_tables(self):
        self.db.execute("CREATE TABLE u (id INT PRIMARY KEY, qty INT)")
        sub_t = self.db.subscribe("t", ["id", "qty"])
        self.db.execute("INSERT INTO u VALUES (100,1),(101,2)")
        self.db.execute("INSERT INTO t VALUES (2,20)")
        batch = sub_t.poll()
        self.assertEqual([(c.table, c.pk) for c in batch], [("t", 2)])
        # The token advanced past the other table's entries: a *later*
        # subscription to u must not see them.
        sub_u = self.db.subscribe("u", ["id"])
        self.assertEqual(len(sub_u.initial_snapshot), 2)
        self.db.execute("INSERT INTO u VALUES (102,3)")
        self.assertEqual([c.pk for c in sub_u.poll()], [102])
        self.assertEqual(sub_t.materialize(), [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])

    def test_lagging_subscriber_errors_after_gc_instead_of_dropping(self):
        sub = self.db.subscribe("t", ["id", "qty"])
        self.db.execute("INSERT INTO t VALUES (2,20)")
        self.db.gc_log(self.db.seq)
        with self.assertRaises(SubscriptionError):
            sub.poll()

    def test_auto_gc_preserves_open_subscriptions(self):
        slow = self.db.subscribe("t", ["id", "qty"])
        self.db.execute("INSERT INTO t VALUES (2,20)")
        fast = self.db.subscribe("t", ["id", "qty"])
        for i in range(3, 8):
            self.db.execute("INSERT INTO t VALUES (%d,%d)" % (i, i * 10))
        fast.poll(limit=3)
        dropped = self.db.gc_log()   # keeps everything the slow one needs
        self.assertGreater(dropped, 0)
        self.assertEqual(slow.token, 1)
        self.assertEqual([c.pk for c in slow.poll()], [2, 3, 4, 5, 6, 7])
        self.assertEqual(len(slow.materialize()), 7)
        # The laggard is now caught up, so a second GC can drop its history
        # while the fast subscriber (same token now) remains resumable.
        self.db.gc_log()
        # fast was sliced: it consumed 3 entries and still has 2 pending.
        resumed = self.db.resume_subscription("t", ["id", "qty"], fast.token)
        self.assertEqual([c.pk for c in resumed.poll()], [6, 7])
        self.assertEqual(len(resumed.materialize()), 7)


if __name__ == "__main__":
    unittest.main()
