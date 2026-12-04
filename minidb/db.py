"""The database engine.

Semantics
---------
* One writer at a time. An explicit transaction buffers every mutation in a
  private staging area; committed state is only touched at ``COMMIT``.
* Statements are atomic even inside an open transaction (savepoint semantics):
  a failing statement undoes only its own tentative rows and leaves the
  transaction usable. Rows that exist only in staging are therefore never
  observable -- not by ``SELECT``, not by a snapshot, not by a subscription.
* Autocommit wraps each statement in an implicit transaction.
* Every *change* (not every commit) gets a globally unique, strictly
  increasing ``seq``. ``seq`` is both the ordering token of the delta stream
  and the token stored in a subscription. Using per-change sequences (rather
  than per-commit ids) makes a mid-commit poll split safe: ``limit`` can cut
  a multi-row commit in half and the token still resumes exactly after the
  last delivered change.
* A subscription seeds from the committed rows at the current ``seq`` and
  then consumes the change log strictly after it. Because the log only ever
  contains *committed* changes, tentative/undone rows cannot cross the
  subscription boundary.
* DDL is autocommit-only; it is rejected inside an explicit transaction.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

from . import sql as sqlmod
from .store import (
    Change,
    ChangeLog,
    DELETE,
    INSERT,
    UPDATE,
    Row,
    Schema,
    SchemaError,
    Table,
    _coerce,
)


class DatabaseError(Exception):
    """Base class for all errors raised by the engine."""


class StatementError(DatabaseError):
    """A statement failed; any tentative rows it produced were undone."""


class TransactionError(DatabaseError):
    """Bad transaction state (double BEGIN, COMMIT with no transaction, ...)."""


# -- results ----------------------------------------------------------------

@dataclass
class Result:
    kind: str = "ok"
    rows: List[Row] = field(default_factory=list)
    columns: List[str] = field(default_factory=list)
    row_count: int = 0
    info: str = ""

    def dicts(self) -> List[Dict[str, Any]]:
        return [r.values for r in self.rows]

    def __iter__(self):
        return iter(self.rows)

    def __len__(self) -> int:
        return len(self.rows)

    def __repr__(self) -> str:
        if self.kind == "select":
            return "Result(select, %d rows, columns=%s)" % (len(self.rows), self.columns)
        return "Result(%s, row_count=%d)" % (self.kind, self.row_count)


# -- transactions -----------------------------------------------------------

_MISSING = object()


@dataclass
class _StagedRow:
    row: Optional[Row]  # None means the row was deleted inside the transaction


@dataclass
class Transaction:
    """Buffered mutations for one explicit or implicit transaction."""

    staged: Dict[str, Dict[Any, _StagedRow]] = field(default_factory=dict)
    undo: List[Tuple[str, Any, Any]] = field(default_factory=list)
    statement_open: bool = True

    def stage(self, table: str, pk: Any, row: Optional[Row]) -> None:
        tbl = self.staged.setdefault(table, {})
        prev = tbl.get(pk, _MISSING)
        self.undo.append((table, pk, prev))
        tbl[pk] = _StagedRow(row)

    def savepoint(self) -> int:
        return len(self.undo)

    def rollback_to(self, mark: int) -> None:
        """Undo staging mutations down to ``mark`` (exclusive)."""
        for table, pk, prev in reversed(self.undo[mark:]):
            tbl = self.staged.setdefault(table, {})
            if prev is _MISSING:
                tbl.pop(pk, None)
            else:
                tbl[pk] = prev
        del self.undo[mark:]

    def clear(self) -> None:
        self.staged.clear()
        self.undo.clear()

    def is_empty(self) -> bool:
        return not any(self.staged.values())


# -- database ---------------------------------------------------------------

class Database:
    def __init__(self, enable_delta_log: bool = True):
        self._enable_delta_log = enable_delta_log
        self._tables: Dict[str, Table] = {}
        self._table_order: List[str] = []
        self._seq: int = 0       # last change sequence handed out
        self._commit_id: int = 0
        self._log = ChangeLog()
        self._txn: Optional[Transaction] = None
        self._horizon: int = 0  # entries with seq <= horizon were GC'd
        self._open_subs: List[Any] = []
        self.stats = {
            "commits": 0,
            "rollbacks": 0,
            "statements": 0,
            "failed_statements": 0,
            "changes_logged": 0,
        }

    # -- metadata ----------------------------------------------------------
    @property
    def seq(self) -> int:
        """Current delta-stream position (snapshot token / subscription token)."""
        return self._seq

    @property
    def commit_seq(self) -> int:
        """Number of commits applied so far (distinct from the change token)."""
        return self._commit_id

    @property
    def log_horizon(self) -> int:
        return self._horizon

    @property
    def in_transaction(self) -> bool:
        return self._txn is not None

    def table(self, name: str) -> Table:
        try:
            return self._tables[name]
        except KeyError:
            raise StatementError("no such table: %s" % name)

    def tables(self) -> List[str]:
        return list(self._table_order)

    # -- public API --------------------------------------------------------
    def execute(self, sql: str) -> Result:
        """Parse and run a SQL script; returns the result of the last statement."""
        try:
            statements = sqlmod.parse(sql)
        except sqlmod.ParseError as exc:
            raise StatementError(str(exc)) from None
        result = Result()
        for stmt in statements:
            result = self.run(stmt)
        return result

    def query(self, sql: str) -> List[Dict[str, Any]]:
        return self.execute(sql).dicts()

    def run(self, stmt) -> Result:
        self.stats["statements"] += 1
        kind = type(stmt).__name__
        if kind == "Begin":
            self.begin()
            return Result("begin")
        if kind == "Commit":
            self.commit()
            return Result("commit")
        if kind == "Rollback":
            self.rollback()
            return Result("rollback")

        implicit = self._txn is None
        if implicit:
            self.begin()
        txn = self._txn
        assert txn is not None
        mark = txn.savepoint()
        previous_implicit = getattr(self, "_implicit_txn", False)
        self._implicit_txn = implicit
        try:
            result = self._dispatch(stmt)
            if implicit:
                self.commit()
            return result
        except (SchemaError, sqlmod.ParseError, StatementError) as exc:
            # Undo only this statement's tentative rows.
            txn.rollback_to(mark)
            self.stats["failed_statements"] += 1
            if implicit:
                self.rollback()
            raise StatementError(str(exc)) from None
        except Exception as exc:
            # Any unexpected failure still must leave no tentative rows
            # behind, especially when this was an implicit transaction.
            txn.rollback_to(mark)
            self.stats["failed_statements"] += 1
            if implicit:
                self.rollback()
            raise StatementError("internal error: %s: %s"
                                 % (type(exc).__name__, exc)) from None
        finally:
            self._implicit_txn = previous_implicit

    # -- transaction control ----------------------------------------------
    def begin(self) -> None:
        if self._txn is not None:
            raise TransactionError("a transaction is already open")
        self._txn = Transaction()

    def commit(self) -> None:
        txn = self._txn
        if txn is None:
            raise TransactionError("no open transaction")
        if self._enable_delta_log:
            changes = self._collect_changes(txn, self._commit_id + 1)
            # Statements were validated while staging and application is
            # in-memory, so the apply loop below cannot fail halfway.
            for ch in changes:
                self._apply_committed(ch)
            self._log.append(changes)
            if changes:
                self._seq = changes[-1].seq
            self.stats["changes_logged"] += len(changes)
        else:
            self._apply_staged_direct(txn)
        self._commit_id += 1
        self.stats["commits"] += 1
        txn.clear()
        self._txn = None

    def _apply_staged_direct(self, txn: Transaction) -> None:
        """Fast path used when the delta log is disabled (bench baseline)."""
        for table_name in self._table_order:
            staged = txn.staged.get(table_name)
            if not staged:
                continue
            table = self._tables[table_name]
            for pk, entry in staged.items():
                if entry.row is None:
                    table.rows.pop(pk, None)
                else:
                    table.rows[pk] = entry.row

    def rollback(self) -> None:
        if self._txn is None:
            raise TransactionError("no open transaction")
        self._txn.clear()
        self._txn = None
        self.stats["rollbacks"] += 1

    def _collect_changes(self, txn: Transaction, commit_id: int) -> List[Change]:
        # Assign globally unique per-change sequences in commit order, so a
        # subscription token always cuts the stream at an exact change.
        changes: List[Change] = []
        seq = self._seq
        for table_name in self._table_order:
            if table_name not in txn.staged:
                continue
            table = self._tables[table_name]
            staged = txn.staged[table_name]
            for pk in sorted(staged, key=_sort_key):
                entry = staged[pk]
                before = table.rows.get(pk)
                after = entry.row
                if before is None and after is None:
                    continue
                if before is None:
                    op = INSERT
                elif after is None:
                    op = DELETE
                elif after.values == before.values:
                    continue
                else:
                    op = UPDATE
                seq += 1
                changes.append(Change(seq, table_name, op, pk, before, after))
        return changes

    def _apply_committed(self, ch: Change) -> None:
        table = self._tables[ch.table]
        if ch.op == DELETE:
            table.rows.pop(ch.pk, None)
        else:
            assert ch.after is not None
            table.rows[ch.pk] = ch.after

    # -- statement dispatch -----------------------------------------------
    def _dispatch(self, stmt) -> Result:
        kind = type(stmt).__name__
        if kind == "CreateTable":
            return self._create_table(stmt)
        if kind == "DropTable":
            return self._drop_table(stmt)
        if kind == "Insert":
            return self._insert(stmt)
        if kind == "Update":
            return self._update(stmt)
        if kind == "Delete":
            return self._delete(stmt)
        if kind == "Select":
            return self._select(stmt)
        raise StatementError("unsupported statement: %s" % kind)

    def _create_table(self, stmt) -> Result:
        self._require_autocommit_ddl("CREATE TABLE")
        name = stmt.table
        if name in self._tables:
            if stmt.if_not_exists:
                return Result("create")
            raise StatementError("table already exists: %s" % name)
        if not stmt.columns:
            raise StatementError("table %s has no columns" % name)
        names = [c.name for c in stmt.columns]
        if len(names) != len(set(names)):
            raise StatementError("duplicate column name in table %s" % name)
        schema = Schema(name, tuple(
            _make_column(c) for c in stmt.columns
        ))
        schema.validate_projection(schema.column_names)
        self._tables[name] = Table(schema)
        self._table_order.append(name)
        return Result("create")

    def _drop_table(self, stmt) -> Result:
        self._require_autocommit_ddl("DROP TABLE")
        name = stmt.table
        if name not in self._tables:
            if stmt.if_exists:
                return Result("drop")
            raise StatementError("no such table: %s" % name)
        del self._tables[name]
        self._table_order.remove(name)
        if self._txn is not None:
            self._txn.staged.pop(name, None)
        return Result("drop")

    def _insert(self, stmt) -> Result:
        table = self.table(stmt.table)
        schema = table.schema
        columns = stmt.columns
        if columns is None:
            columns = list(schema.column_names)
        columns = schema.validate_projection(columns)
        if len(columns) != len(stmt.rows[0]):
            raise StatementError(
                "table %s has %d columns but %d values were supplied"
                % (schema.table, len(columns), len(stmt.rows[0])
                   if stmt.rows else 0)
            )
        count = 0
        for exprs in stmt.rows:
            if len(exprs) != len(columns):
                raise StatementError("column/value count mismatch")
            values = {col: _eval(e, {}) for col, e in zip(columns, exprs)}
            pk = self._coerce_pk(schema, values.get(schema.pk.name))
            if self._visible(table.schema.table, pk) is not None:
                raise StatementError(
                    "duplicate primary key %r on table %s" % (pk, schema.table)
                )
            row = Row(schema.coerce_row(values))
            self._txn.stage(schema.table, pk, row)
            count += 1
        return Result("insert", row_count=count)

    def _update(self, stmt) -> Result:
        table = self.table(stmt.table)
        schema = table.schema
        for col, _ in stmt.assignments:
            schema.column(col)
        matches = self._matching_pks(table, stmt.where)
        count = 0
        for pk in matches:
            current = self._visible(schema.table, pk)
            assert current is not None
            values = dict(current.values)
            # SQL evaluates all assignments against the pre-update image.
            updates = {col: _eval(expr, current.values) for col, expr in stmt.assignments}
            values.update(updates)
            new_pk = schema.coerce_row(values)[schema.pk.name]
            if new_pk != pk:
                raise StatementError("updating the primary key is not supported")
            row = Row(schema.coerce_row(values))
            self._txn.stage(schema.table, pk, row)
            count += 1
        return Result("update", row_count=count)

    def _delete(self, stmt) -> Result:
        table = self.table(stmt.table)
        matches = self._matching_pks(table, stmt.where)
        for pk in matches:
            self._txn.stage(table.schema.table, pk, None)
        return Result("delete", row_count=len(matches))

    def _select(self, stmt) -> Result:
        table = self.table(stmt.table)
        schema = table.schema
        if stmt.columns == ["*"]:
            columns = list(schema.column_names)
        else:
            columns = schema.validate_projection(stmt.columns)
        for col, _desc in stmt.order_by:
            schema.column(col)
        rows: List[Row] = []
        for pk in self._visible_pks(table):
            row = self._visible(schema.table, pk)
            assert row is not None
            if stmt.where is None or _truthy(_eval(stmt.where, row.values)):
                rows.append(row)
        if stmt.order_by:
            for col, desc in reversed(stmt.order_by):
                rows.sort(key=lambda r, c=col: _sort_key(r.values.get(c)),
                          reverse=desc)
        else:
            rows.sort(key=lambda r: _sort_key(r.values.get(schema.pk.name)))
        if columns != list(schema.column_names):
            rows = [Row(r.project(columns)) for r in rows]
        return Result("select", rows=rows, columns=columns, row_count=len(rows))

    # -- visibility --------------------------------------------------------
    def _visible(self, table_name: str, pk: Any) -> Optional[Row]:
        """Row as seen by the current transaction (read-your-writes)."""
        if self._txn is not None:
            staged = self._txn.staged.get(table_name)
            if staged is not None and pk in staged:
                return staged[pk].row
        return self._tables[table_name].rows.get(pk)

    def _visible_pks(self, table: Table) -> List[Any]:
        pks = set(table.rows)
        if self._txn is not None:
            staged = self._txn.staged.get(table.schema.table, {})
            for pk, entry in staged.items():
                if entry.row is None:
                    pks.discard(pk)
                else:
                    pks.add(pk)
        return sorted(pks, key=_sort_key)

    def _matching_pks(self, table: Table, where) -> List[Any]:
        pks: List[Any] = []
        if where is not None:
            pk = self._pk_lookup(table, where)
            if pk is not _MISSING:
                return [] if pk is None else [pk]
        for pk in self._visible_pks(table):
            row = self._visible(table.schema.table, pk)
            assert row is not None
            if where is None or _truthy(_eval(where, row.values)):
                pks.append(pk)
        return pks

    def _pk_lookup(self, table: Table, where) -> Any:
        """Return the PK if ``where`` is a primary-key equality, else _MISSING.

        Point predicates are the overwhelmingly common case for UPDATE and
        DELETE, and resolving them through the PK index is O(1) instead of
        O(rows). Anything more complex (``id = 1 AND ...``) falls back to the
        scan, so semantics are unchanged.
        """
        if type(where).__name__ != "Binary" or where.op not in ("=",):
            return _MISSING
        pk_name = table.schema.pk.name
        left, right = where.left, where.right
        const_expr = None
        if type(left).__name__ == "ColRef" and left.name == pk_name:
            const_expr = right
        elif type(right).__name__ == "ColRef" and right.name == pk_name:
            const_expr = left
        if const_expr is None:
            return _MISSING
        if type(const_expr).__name__ != "Lit":
            return _MISSING
        try:
            pk = _coerce(table.schema.pk.decl, const_expr.value)
        except SchemaError:
            return _MISSING
        if pk is None:
            return None
        return pk if self._visible(table.schema.table, pk) is not None else None

    def _coerce_pk(self, schema: Schema, value: Any) -> Any:
        pk = schema.coerce_row({schema.pk.name: value})[schema.pk.name]
        if pk is None:
            raise StatementError("primary key may not be null")
        return pk

    def _require_autocommit_ddl(self, what: str) -> None:
        if self._txn is not None and not getattr(self, "_implicit_txn", False):
            raise StatementError("%s is only supported outside a transaction" % what)

    # -- test hook: step-by-step commits ---------------------------------
    def begin_manual(self) -> "ManualCommit":
        """Yield successive intents of a multi-statement commit one at a time.

        ``with db.begin_manual() as commit: commit.step(sql)`` runs a
        statement but *does not publish* its rows; they accumulate in the
        transaction's staging area. Only on clean exit are they applied and
        logged as one commit. If a step raises, the ``with`` block rolls the
        whole commit back -- so a subscriber can never observe a partially
        applied commit, nor tentative rows from one that failed.

        This is the "engine emits tentative rows first" scenario in
        miniature: the staging area is exactly where those tentative rows
        live, and they are unreachable from snapshots/deltas until commit.
        """
        return ManualCommit(self)

    # -- snapshots and subscriptions --------------------------------------
    def snapshot(self, table: str, columns: Optional[Sequence[str]] = None) -> Tuple[int, List[Dict[str, Any]]]:
        """Committed-state snapshot plus the sequence that identifies it."""
        return self.open_cursor(table, columns)

    def open_cursor(self, table: str, columns: Optional[Sequence[str]] = None
                    ) -> Tuple[int, List[Dict[str, Any]]]:
        """Read committed rows and the sequence atomically.

        The returned token is the log position that exactly matches the
        returned rows: a subscription seeded from them must consume log
        entries with ``seq > token``. Because this method observes committed
        state only, tentative rows can never be part of the seed.
        """
        tbl = self.table(table)
        cols = list(columns) if columns is not None else list(tbl.schema.column_names)
        tbl.schema.validate_projection(cols)
        rows = [tbl.rows[pk].project(cols) for pk in sorted(tbl.rows, key=_sort_key)]
        return self._seq, rows

    def subscribe(self, table: str, columns: Sequence[str],
                  coalesce: bool = True) -> "Subscription":
        from .subscription import Subscription, SubscriptionError
        if not self._enable_delta_log:
            raise SubscriptionError(
                "this database was opened with enable_delta_log=False; "
                "incremental subscriptions are unavailable"
            )
        cols = self._validate_subscription_columns(table, columns)
        token, rows = self.open_cursor(table, cols)
        sub = Subscription(self, table, cols, token, rows, coalesce=coalesce)
        self._open_subs.append(sub)
        return sub

    def _validate_subscription_columns(self, table: str, columns: Sequence[str]) -> List[str]:
        from .subscription import SubscriptionError
        tbl = self.table(table)
        try:
            cols = tbl.schema.validate_projection(list(columns))
        except SchemaError as exc:
            raise SubscriptionError(str(exc)) from None
        # The delta stream addresses rows by primary key; a projection that
        # omits it could not be applied to a subscriber's local row set.
        pk_name = tbl.schema.pk.name
        if pk_name not in cols:
            raise SubscriptionError(
                "subscription projection must include the primary key %r" % pk_name
            )
        return cols

    def resume_subscription(self, table: str, columns: Sequence[str], token: int,
                            coalesce: bool = True,
                            state: Optional[Sequence[Dict[str, Any]]] = None
                            ) -> "Subscription":
        """Reconnect a subscriber that persisted ``token`` and its row set.

        ``state`` is the row list the subscriber had materialized as of
        ``token`` (the output of ``Subscription.materialize()`` before the
        disconnect). It is *verified* against the database rather than
        trusted: we synthesize the state as of ``token`` by rewinding from
        the current committed rows using the log, then compare. If they
        differ the caller's rows were stale/corrupt and we raise. Net effect:
        a reconnect delivers exactly the changes the subscriber missed,
        and only if it truly dropped nothing.
        """
        from .subscription import Subscription, SubscriptionError
        tbl = self.table(table)
        cols = self._validate_subscription_columns(table, columns)
        if token > self._seq:
            raise SubscriptionError(
                "token %d is newer than the database (%d)" % (token, self._seq)
            )
        if token < self._horizon:
            raise SubscriptionError(
                "history for token %d was garbage-collected (horizon %d); "
                "re-seed from a fresh snapshot" % (token, self._horizon)
            )
        # The log may hold changes from other tables, but tokens are global;
        # a resumed subscription must therefore be told exactly the token its
        # last poll returned (which it is).
        if state is not None:
            expected = self.state_at(table, cols, token)
            actual = sorted((dict(r) for r in state), key=lambda r: _sort_key(
                r.get(tbl.schema.pk.name)))
            for row in actual:
                if set(row) != set(cols):
                    raise SubscriptionError(
                        "disconnected subscriber state has wrong columns"
                    )
            if actual != expected:
                raise SubscriptionError(
                    "disconnected subscriber state does not match token %d" % token
                )
        # Seed from the exact state at ``token`` so a resumed subscriber is
        # self-contained: materialize() returns the full row set, not just
        # post-resume deltas.
        rows = [dict(r) for r in state] if state is not None \
            else self.state_at(table, cols, token)
        sub = Subscription(self, table, cols, token, rows, coalesce=coalesce,
                           resumed=True)
        self._open_subs.append(sub)
        return sub

    def state_at(self, table: str, columns: Sequence[str], token: int
                 ) -> List[Dict[str, Any]]:
        """Reconstruct the committed row set as of ``token`` by rewinding.

        The log stores ``before``/``after`` images, so walking backwards
        from the live rows reproduces the exact state at any token whose
        history is still retained. O(rows + changes since token).
        """
        tbl = self.table(table)
        cols = tbl.schema.validate_projection(list(columns))
        rows: Dict[Any, Dict[str, Any]] = {
            pk: row.project(cols) for pk, row in tbl.rows.items()
        }
        for entry in reversed(self._log.since(token)):
            if entry.table != table:
                continue
            # Undo this change: restore the before image.
            if entry.before is None:
                rows.pop(entry.pk, None)
            else:
                rows[entry.pk] = entry.before.project(cols)
        return [rows[pk] for pk in sorted(rows, key=_sort_key)]


    def summary(self) -> Dict[str, Any]:
        """Cheap introspection for tooling / debugging."""
        return {
            "tables": {name: {"rows": len(self._tables[name].rows),
                              "columns": list(self._tables[name].schema.column_names)}
                       for name in self._table_order},
            "seq": self._seq,
            "commits": self._commit_id,
            "log_entries": len(self._log.entries),
            "log_horizon": self._horizon,
            "open_subscriptions": len(self._open_subs),
            "in_transaction": self._txn is not None,
            "stats": dict(self.stats),
        }

    def gc_log(self, keep_from_token: Optional[int] = None) -> int:
        """Drop log entries at or below ``keep_from_token``.

        With no argument, keeps exactly the history needed by open
        subscriptions: it GCs up to the *oldest* open subscriber token (the
        oldest subscriber needs every entry after its token; dropping those
        would break it silently). A single slow subscriber therefore pins the
        log until it catches up or closes -- that is the price of resumability.
        If a caller accepts breaking a laggard, it may pass an explicit token;
        the laggard then gets ``SubscriptionError`` on resume and on its next
        ``poll()`` instead of silently losing changes.
        """
        if keep_from_token is None:
            tokens = [s.token for s in self._open_subs]
            keep_from_token = min(tokens) if tokens else self._seq
        self._horizon = max(self._horizon, min(keep_from_token, self._seq))
        return self._log.truncate_before(self._horizon)

    def change_count(self) -> int:
        return len(self._log.entries)

    # -- introspection for tests / benchmarks -----------------------------
    def committed_rows(self, table: str) -> Dict[Any, Dict[str, Any]]:
        tbl = self.table(table)
        return {pk: dict(row.values) for pk, row in tbl.rows.items()}


def _make_column(c) -> Any:
    from .store import Column
    return Column(c.name, c.decl, c.primary_key, c.not_null)


class ManualCommit:
    """Context manager that publishes a multi-statement commit atomically."""

    def __init__(self, db: "Database"):
        self._db = db
        self._owner = db._txn is None
        self.committed = False
        self.rolled_back = False
        self.staging_sizes: List[int] = []

    def __enter__(self) -> "ManualCommit":
        self._db.begin()
        return self

    def step(self, sql: str) -> Result:
        """Run one statement inside the not-yet-published commit."""
        result = self._db.execute(sql)
        staged = sum(len(v) for v in self._db._txn.staged.values())
        self.staging_sizes.append(staged)
        return result

    def staged_rows(self) -> Dict[str, Dict[Any, Optional[Dict[str, Any]]]]:
        """Visible-before-publication contents of the staging area."""
        txn = self._db._txn
        if txn is None:
            return {}
        out: Dict[str, Dict[Any, Optional[Dict[str, Any]]]] = {}
        for table, rows in txn.staged.items():
            out[table] = {pk: (entry.row.values if entry.row else None)
                          for pk, entry in rows.items()}
        return out

    def __exit__(self, exc_type, exc, tb) -> bool:
        db = self._db
        if db._txn is None:
            return False
        if exc_type is None:
            db.commit()
            self.committed = True
        else:
            db.rollback()
            self.rolled_back = True
        return False


def _sort_key(value: Any) -> Tuple[int, Any]:
    # Make mixed-type comparison total and deterministic.
    if value is None:
        return (0, "")
    if isinstance(value, bool):
        return (1, int(value))
    if isinstance(value, (int, float)):
        return (2, value)
    return (3, str(value))


# -- expression evaluation -------------------------------------------------

def _eval(expr, values: Dict[str, Any]) -> Any:
    kind = type(expr).__name__
    if kind == "Lit":
        return expr.value
    if kind == "ColRef":
        if expr.name not in values:
            raise StatementError("unknown column: %s" % expr.name)
        return values[expr.name]
    if kind == "Unary":
        value = _eval(expr.operand, values)
        if expr.op == "not":
            if value is None:
                return None
            return not _truthy(value)
        if value is None:
            raise StatementError("arithmetic on NULL")
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise StatementError("unary - needs a number, got %r" % (value,))
        return -value
    if kind == "IsNull":
        value = _eval(expr.operand, values)
        return (value is None) if not expr.negate else (value is not None)
    if kind == "Binary":
        left = _eval(expr.left, values)
        right = _eval(expr.right, values)
        return _binary(expr.op, left, right)
    if kind == "BoolOp":
        left = _eval(expr.left, values)
        if expr.op == "and":
            if left is not None and not _truthy(left):
                return False
            right = _eval(expr.right, values)
            if right is not None and not _truthy(right):
                return False
            if left is None or right is None:
                return None
            return True
        if left is not None and _truthy(left):
            return True
        right = _eval(expr.right, values)
        if right is not None and _truthy(right):
            return True
        if left is None or right is None:
            return None
        return False
    raise StatementError("cannot evaluate expression of type %s" % kind)


def _binary(op: str, left: Any, right: Any) -> Any:
    if op in ("=", "<>", "!=", "<", "<=", ">", ">="):
        if left is None or right is None:
            return None
        try:
            if op == "=":
                return left == right
            if op in ("<>", "!="):
                return left != right
            if op == "<":
                return left < right
            if op == "<=":
                return left <= right
            if op == ">":
                return left > right
            return left >= right
        except TypeError:
            raise StatementError("cannot compare %r and %r" % (left, right))
    # arithmetic
    if left is None or right is None:
        return None
    if op == "+" and isinstance(left, str) and isinstance(right, str):
        return left + right
    if not (isinstance(left, (int, float)) and not isinstance(left, bool)) or \
            not (isinstance(right, (int, float)) and not isinstance(right, bool)):
        raise StatementError("arithmetic on non-numbers: %r %s %r" % (left, op, right))
    if op == "+":
        return left + right
    if op == "-":
        return left - right
    if op == "*":
        return left * right
    if op == "/":
        if right == 0:
            raise StatementError("division by zero")
        if isinstance(left, int) and isinstance(right, int):
            return left // right if left % right == 0 else left / right
        return left / right
    raise StatementError("unknown operator %s" % op)


def _truthy(value: Any) -> bool:
    if value is None:
        return False
    return bool(value)
