"""Walk through the three scenarios the task asks about, with assertions.

Run: python3 demo.py
"""
from minidb import Database, StatementError, SubscriptionError


def section(title):
    print("\n== %s ==" % title)


db = Database()
db.execute("CREATE TABLE items (id INT PRIMARY KEY, name STRING, qty INT)")
db.execute("INSERT INTO items VALUES (1,'apple',10),(2,'pear',20)")

# ---------------------------------------------------------------------------
section("1. snapshot seed + incremental deltas, two projections")
wide = db.subscribe("items", ["id", "name", "qty"])
narrow = db.subscribe("items", ["id", "qty"])
print("wide seed  :", wide.initial_snapshot)
print("narrow seed:", narrow.initial_snapshot)

db.execute("INSERT INTO items VALUES (3,'plum',30)")
db.execute("UPDATE items SET qty = 11 WHERE id = 1")
db.execute("DELETE FROM items WHERE id = 2")
print("wide delta  :", wide.poll().changes)
print("narrow delta:", narrow.poll().changes)
assert wide.materialize() == [
    {"id": 1, "name": "apple", "qty": 11},
    {"id": 3, "name": "plum", "qty": 30},
]
assert narrow.materialize() == [{"id": 1, "qty": 11}, {"id": 3, "qty": 30}]

# ---------------------------------------------------------------------------
section("2. tentative rows: a failing statement must not leak")
sub = db.subscribe("items", ["id", "qty"], coalesce=False)
try:
    db.execute("INSERT INTO items VALUES (4,'fig',40),(1,'dup',0)")  # 2nd row fails
except StatementError as exc:
    print("statement failed:", exc)
assert sub.poll().changes == [], "failed statement leaked into the delta"
assert db.query("SELECT id, qty FROM items") == [
    {"id": 1, "qty": 11}, {"id": 3, "qty": 30},
]
print("no changes delivered; committed rows unchanged")

# Inside a still-open transaction the row is visible to the transaction but
# not to any subscriber; COMMIT publishes it, ROLLBACK discards it.
db.execute("BEGIN")
db.execute("INSERT INTO items VALUES (4,'fig',40)")
print("txn sees row 4 :", [r["id"] for r in db.query("SELECT id FROM items")])
print("subscriber sees:", sub.materialize())
db.execute("ROLLBACK")
assert sub.poll().changes == []
print("rolled back    :", sub.materialize())

# ---------------------------------------------------------------------------
section("3. disconnect / reconnect delivers exactly what was missed")
token = sub.token
state = sub.materialize()
sub.close()
print("disconnected at token", token, "holding", state)

db.execute("BEGIN")
db.execute("INSERT INTO items VALUES (4,'fig',40)")
db.execute("UPDATE items SET qty = 12 WHERE id = 1")
db.execute("COMMIT")
db.execute("DELETE FROM items WHERE id = 3")

back = db.resume_subscription("items", ["id", "qty"], token, state=state)
print("missed deltas:", back.poll().changes)
print("rebuilt rows :", back.materialize())
assert back.materialize() == db.state_at("items", ["id", "qty"], db.seq)

# A reconnect with a stale row set is rejected instead of silently diverging.
try:
    db.resume_subscription("items", ["id", "qty"], token, state=[{"id": 1, "qty": 1}])
    raise SystemExit("expected the stale state to be rejected")
except SubscriptionError as exc:
    print("stale state rejected:", exc)

print("\nall demo assertions passed")
