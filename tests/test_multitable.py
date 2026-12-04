"""Differential fuzz across two tables and mixed write/DDL-free workloads.

The subscription token is a *global* log position while a subscription only
observes one table. This test makes sure advancing past other tables' entries
does not skip anything, under interleaved partial polls.
"""
import random
import unittest

import _path  # noqa: F401

from minidb import Database, StatementError, SubscriptionError


def truth(db, table, cols):
    return db.state_at(table, cols, db.seq)


class TestMultiTableFuzz(unittest.TestCase):
    def test_two_tables_interleaved(self):
        for seed in range(15):
            rng = random.Random(seed)
            db = Database()
            for name in ("t", "u"):
                db.execute("CREATE TABLE %s (id INT PRIMARY KEY, name STRING, qty INT)" % name)
            subs = {
                "t": db.subscribe("t", ["id", "qty"]),
                "u": db.subscribe("u", ["id", "name"]),
            }
            next_id = {"t": 1, "u": 1}
            for _ in range(40):
                table = rng.choice(["t", "u"])
                sub = subs[table]
                act = rng.random()
                try:
                    if act < 0.45:
                        db.execute("INSERT INTO %s VALUES (%d,'x',%d)"
                                   % (table, next_id[table], rng.randrange(20)))
                        next_id[table] += 1
                    elif act < 0.75:
                        rows = db.query("SELECT id FROM %s" % table)
                        if rows:
                            pk = rng.choice(rows)["id"]
                            db.execute("UPDATE %s SET qty = qty + 1 WHERE id = %d"
                                       % (table, pk))
                    else:
                        rows = db.query("SELECT id FROM %s" % table)
                        if rows:
                            db.execute("DELETE FROM %s WHERE id = %d"
                                       % (table, rng.choice(rows)["id"]))
                except StatementError:
                    pass
                # Partial polls of either subscriber.
                if rng.random() < 0.5:
                    other = "u" if table == "t" else "t"
                    subs[other].poll(limit=rng.randrange(0, 3))
                if rng.random() < 0.6:
                    sub.poll(limit=rng.randrange(0, 4))

            # Drain, then compare each subscriber to exact reconstruction.
            for table, sub in subs.items():
                while True:
                    batch = sub.poll(limit=5)
                    if not batch.changes and not any(
                            e.seq > sub.token for e in db._log.entries):
                        break
                self.assertEqual(sub.materialize(), truth(db, table, sub.columns),
                                 "seed=%d table=%s" % (seed, table))

    def test_resume_of_other_table_entries(self):
        db = Database()
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, qty INT)")
        db.execute("CREATE TABLE u (id INT PRIMARY KEY, val INT)")
        db.execute("INSERT INTO t VALUES (1,1)")
        sub_t = db.subscribe("t", ["id", "qty"])
        token = sub_t.token
        db.execute("INSERT INTO u VALUES (1,1),(2,2),(3,3)")
        db.execute("INSERT INTO t VALUES (2,2)")
        state = db.open_cursor("t", ["id", "qty"])[1]
        self.assertEqual(state, [{"id": 1, "qty": 1}, {"id": 2, "qty": 2}])
        # A resume from the old token must replay only the changes *since*
        # then, not the whole log (and must not choke on u's entries).
        resumed = db.resume_subscription("t", ["id", "qty"], token,
                                         state=[{"id": 1, "qty": 1}])
        self.assertEqual([c.pk for c in resumed.poll()], [2])
        self.assertEqual(resumed.materialize(), state)
        # Resuming with the stale pre-u state for a newer token is rejected.
        with self.assertRaises(SubscriptionError):
            db.resume_subscription("t", ["id", "qty"], db.seq,
                                   state=[{"id": 1, "qty": 1}])


if __name__ == "__main__":
    unittest.main()
