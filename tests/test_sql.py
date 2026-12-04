import unittest

import _path  # noqa: F401  (sets sys.path)

from minidb import Database, StatementError


class TestSQL(unittest.TestCase):
    def setUp(self):
        self.db = Database()
        self.db.execute("CREATE TABLE t (id INT PRIMARY KEY, name STRING, qty INT)")

    def test_insert_select(self):
        self.db.execute("INSERT INTO t VALUES (1,'a',10),(2,'b',20)")
        self.assertEqual(self.db.query("SELECT id, name FROM t"),
                         [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}])

    def test_where_and_order(self):
        self.db.execute("INSERT INTO t VALUES (1,'a',10),(2,'b',20),(3,'c',15)")
        rows = self.db.query("SELECT id FROM t WHERE qty >= 15 ORDER BY qty DESC")
        self.assertEqual([r["id"] for r in rows], [2, 3])

    def test_update_arithmetic(self):
        self.db.execute("INSERT INTO t VALUES (1,'a',10)")
        self.db.execute("UPDATE t SET qty = qty * 2 + 1 WHERE id = 1")
        self.assertEqual(self.db.query("SELECT qty FROM t")[0]["qty"], 21)

    def test_unknown_column_errors(self):
        with self.assertRaises(StatementError):
            self.db.execute("INSERT INTO t VALUES (1,'a',10,99)")
        with self.assertRaises(StatementError):
            self.db.execute("UPDATE t SET nope = 1 WHERE id = 1")

    def test_select_always_sorted_by_pk(self):
        self.db.execute("INSERT INTO t VALUES (3,'c',1),(1,'a',1),(2,'b',1)")
        ids = [r["id"] for r in self.db.query("SELECT id FROM t")]
        self.assertEqual(ids, [1, 2, 3])

    def test_parse_error_is_statement_error(self):
        with self.assertRaises(StatementError):
            self.db.execute("SELECT FROM WHERE")


if __name__ == "__main__":
    unittest.main()
