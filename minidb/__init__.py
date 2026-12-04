"""minidb: a tiny MVCC database with snapshot-seeded incremental subscriptions.

Public surface:

    from minidb import Database, Table, Row

    db = Database()
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, name STRING, qty INT)")
    db.execute("INSERT INTO t VALUES (1, 'alice', 10)")
    sub = db.subscribe("t", ["id", "name"])   # consistent snapshot is taken here
    db.execute("INSERT INTO t VALUES (2, 'bob', 20)")
    print(sub.poll())                          # -> ChangeBatch inserts
"""
from .db import Database, DatabaseError, StatementError
from .store import Table, Row, Schema
from .subscription import ChangeBatch, Change, Subscription, SubscriptionError

__all__ = [
    "Database",
    "DatabaseError",
    "StatementError",
    "Table",
    "Row",
    "Schema",
    "ChangeBatch",
    "Change",
    "Subscription",
    "SubscriptionError",
]
