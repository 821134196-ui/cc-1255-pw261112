"""Transaction / statement atomicity tests.

The key invariant under test: rows that exist only in the staging area
("tentative rows") are never observable, and a failed statement undoes only
its own tentative rows (the surrounding explicit transaction stays alive).
"""
import unittest

import _path  # noqa: F401

from minidb import Database, StatementError


def rows(db, sql="SELECT id, qty FROM t"):
    return db.query(sql)


class TestStatementAtomicity(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, qty INT)")
        self.db.execute("INSERT INTO t VALUES (1,10),(2,20)")

    def test_autocommit_rolls_back_failed_statement(self):
        with self.assertRaises(StatementError):
            self.db.execute("INSERT INTO t VALUES (1,99),(3,30)")
        self.assertEqual(rows(self.db), [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])
        self.assertEqual(self.db.commit_seq, 3)
        self.assertEqual(self.db.seq, 2)

    def test_multirow_insert_is_all_or_nothing(self):
        # Third row violates the PK; first two must not survive.
        with self.assertRaises(StatementError):
            self.db.execute("INSERT INTO t VALUES (3,30),(1,99)")
        self.assertEqual(rows(self.db), [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])
        self.assertEqual(self.db.commit_seq, 3)
        self.assertEqual(self.db.seq, 2)

    def test_failed_statement_inside_txn_keeps_earlier_work(self):
        self.db.execute("BEGIN")
        self.db.execute("INSERT INTO t VALUES (3,30)")
        with self.assertRaises(StatementError):
            self.db.execute("INSERT INTO t VALUES (3,30)")
        self.db.execute("INSERT INTO t VALUES (4,40)")
        self.db.execute("COMMIT")
        self.assertEqual(rows(self.db),
                         [{"id": 1, "qty": 10}, {"id": 2, "qty": 20},
                          {"id": 3, "qty": 30}, {"id": 4, "qty": 40}])

    def test_statement_undo_restores_earlier_tentative_image(self):
        # Staging: insert 3, update 3. Then a failing statement must not
        # disturb the tentative image of 3 (savepoint semantics).
        self.db.execute("BEGIN")
        self.db.execute("INSERT INTO t VALUES (3,30)")
        self.db.execute("UPDATE t SET qty = 31 WHERE id = 3")
        with self.assertRaises(StatementError):
            self.db.execute("INSERT INTO t VALUES (9,90),(3,99)")
        self.db.commit()
        self.assertEqual(rows(self.db)[-1], {"id": 3, "qty": 31})

    def test_rollback_discards_all_tentative_rows(self):
        self.db.execute("BEGIN")
        self.db.execute("INSERT INTO t VALUES (3,30)")
        self.db.execute("DELETE FROM t WHERE id = 1")
        self.db.execute("ROLLBACK")
        self.assertEqual(rows(self.db), [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])

    def test_read_your_writes_inside_txn(self):
        self.db.execute("BEGIN")
        self.db.execute("UPDATE t SET qty = 11 WHERE id = 1")
        self.assertEqual(rows(self.db)[0], {"id": 1, "qty": 11})
        self.db.execute("ROLLBACK")
        self.assertEqual(rows(self.db)[0], {"id": 1, "qty": 10})

    def test_ddl_disallowed_inside_txn(self):
        self.db.execute("BEGIN")
        with self.assertRaises(StatementError):
            self.db.execute("CREATE TABLE u (id INT PRIMARY KEY)")
        self.db.execute("ROLLBACK")
        self.assertEqual(self.db.tables(), ["t"])

    def test_double_begin_is_rejected(self):
        self.db.execute("BEGIN")
        with self.assertRaises(Exception):
            self.db.execute("BEGIN")
        self.db.execute("ROLLBACK")

    def test_commit_without_txn_is_rejected(self):
        with self.assertRaises(Exception):
            self.db.execute("COMMIT")
        self.assertEqual(rows(self.db), [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])

    def test_update_matching_no_rows_is_noop(self):
        before = self.db.seq
        self.db.execute("UPDATE t SET qty = 99 WHERE id = 42")
        self.assertEqual(self.db.seq, before)
        self.assertTrue(self.db.stats["commits"] >= 1)

    def test_tentative_rows_unreachable_from_snapshot(self):
        self.db.execute("BEGIN")
        self.db.execute("INSERT INTO t VALUES (3,30)")
        self.db.execute("UPDATE t SET qty = 55 WHERE id = 1")
        token, snap = self.db.open_cursor("t", ["id", "qty"])
        self.assertEqual(snap, [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])
        self.assertEqual(token, self.db.seq)
        self.db.execute("ROLLBACK")
        # Nothing about the rolled-back txn leaked into the cursor token.
        self.assertEqual(self.db.open_cursor("t", ["id", "qty"])[1],
                         [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])

    def test_no_op_txn_does_not_advance_seq(self):
        self.db.execute("BEGIN")
        self.db.execute("UPDATE t SET qty = qty WHERE id = 1")
        self.db.execute("COMMIT")
        # Audit: identical before/after images produce no log entries.
        self.assertEqual(self.db.commit_seq, 3)  # the COMMIT still counts
        self.assertEqual(self.db.seq, 2)


class TestManualCommit(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, qty INT)")
        self.db.execute("INSERT INTO t VALUES (1,10)")

    def test_tentative_rows_not_subscribable_before_publication(self):
        sub = self.db.subscribe("t", ["id", "qty"])
        with self.db.begin_manual() as commit:
            commit.step("INSERT INTO t VALUES (2,20)")
            self.assertEqual(commit.staged_rows(), {"t": {2: {"id": 2, "qty": 20}}})
            self.assertEqual(sub.poll().changes, [])
            self.assertEqual(sub.initial_snapshot, [{"id": 1, "qty": 10}])
            self.assertEqual(self.db.query("SELECT id, qty FROM t"),
                             [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])
        batch = sub.poll()
        self.assertEqual(len(batch), 1)
        self.assertEqual(batch.changes[0].op, "insert")
        self.assertEqual(sub.materialize(), [{"id": 1, "qty": 10}, {"id": 2, "qty": 20}])

    def test_failed_commit_rolls_back_whole_batch(self):
        sub = self.db.subscribe("t", ["id", "qty"])
        with self.assertRaises(StatementError):
            with self.db.begin_manual() as commit:
                commit.step("INSERT INTO t VALUES (2,20)")
                commit.step("INSERT INTO t VALUES (3,30)")
                commit.step("INSERT INTO t VALUES (2,99)")  # fails
        self.assertTrue(commit.rolled_back)
        self.assertEqual(self.db.query("SELECT id, qty FROM t"), [{"id": 1, "qty": 10}])
        self.assertEqual(sub.poll().changes, [])
        self.assertEqual(sub.materialize(), [{"id": 1, "qty": 10}])

    def test_commit_is_one_atomic_publication(self):
        self.db.execute("INSERT INTO t VALUES (3,30)")
        sub = self.db.subscribe("t", ["id", "qty"])
        with self.db.begin_manual() as commit:
            commit.step("INSERT INTO t VALUES (2,20)")
            commit.step("UPDATE t SET qty = 11 WHERE id = 1")
            commit.step("DELETE FROM t WHERE id = 3")
        self.assertEqual(commit.staging_sizes, [1, 2, 3])
        changes = sub.poll().changes
        self.assertEqual({c.op for c in changes}, {"insert", "update", "delete"})
        self.assertEqual(sub.materialize(),
                         [{"id": 1, "qty": 11}, {"id": 2, "qty": 20}])

    def test_insert_then_delete_in_one_commit_nets_to_nothing(self):
        sub = self.db.subscribe("t", ["id", "qty"])
        with self.db.begin_manual() as commit:
            commit.step("INSERT INTO t VALUES (2,20)")
            commit.step("DELETE FROM t WHERE id = 2")
        self.assertEqual(sub.poll().changes, [])


if __name__ == "__main__":
    unittest.main()
