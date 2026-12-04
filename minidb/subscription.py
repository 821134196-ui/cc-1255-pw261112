"""Incremental subscriptions over the committed change log.

A subscription is created from a consistent snapshot:

    token, rows = db.snapshot("t", ["id", "qty"])     # token == commit seq
    sub = db.subscribe("t", ["id", "qty"])            # same thing, wrapped

It then yields *changes*, never re-sent snapshots: each ``poll()`` returns all
committed changes with ``seq > token``, projects them to the subscriber's
column set, and advances its token. Because only committed mutations ever
enter the log, a statement that produced tentative rows and then failed
leaves no trace in any delta.

Coalescing: by default, all changes for the same primary key within one poll
are folded into the net effect (insert+update -> insert of the final image,
insert+delete -> nothing, update+delete -> delete carrying the *pre-batch*
image as ``before``). Set ``coalesce=False`` to observe every committed
change individually, which is what the correctness tests use to verify
statement-level atomicity.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple


class SubscriptionError(Exception):
    pass


@dataclass(frozen=True)
class Change:
    """A subscriber-facing change, already projected to its columns."""

    seq: int
    table: str
    op: str  # "insert" | "update" | "delete"
    pk: Any
    before: Optional[Dict[str, Any]]
    after: Optional[Dict[str, Any]]

    def __repr__(self) -> str:
        return "Change(seq=%d, %s, pk=%r, before=%r, after=%r)" % (
            self.seq, self.op, self.pk, self.before, self.after)


@dataclass
class ChangeBatch:
    """The result of one ``poll()``."""

    table: str
    token: int                     # token *after* this batch
    changes: List[Change] = field(default_factory=list)

    def __iter__(self):
        return iter(self.changes)

    def __len__(self) -> int:
        return len(self.changes)

    def state(self) -> Dict[Any, Dict[str, Any]]:
        """Net row effects, as ``pk -> after-dict`` (``{pk: None}`` for deletes)."""
        out: Dict[Any, Any] = {}
        for ch in self.changes:
            if ch.op == "delete":
                out[ch.pk] = None
            else:
                out[ch.pk] = ch.after
        return out

    def __repr__(self) -> str:
        return "ChangeBatch(table=%s, token=%d, %d changes)" % (
            self.table, self.token, len(self.changes))


class Subscription:
    def __init__(self, db, table: str, columns: List[str], token: int,
                 snapshot_rows: List[Dict[str, Any]], *, coalesce: bool = True,
                 resumed: bool = False):
        self._db = db
        self.table = table
        self.columns = list(columns)
        self.token = token
        self.initial_rows = snapshot_rows
        self.coalesce = coalesce
        self.resumed = resumed
        self.batch_count = 0
        self.change_count = 0
        self._applied_changes: List[Change] = []

    # -- state -------------------------------------------------------------
    @property
    def initial_snapshot(self) -> List[Dict[str, Any]]:
        """Rows as of the token, projected to this subscriber's columns."""
        return [dict(r) for r in self.initial_rows]

    def materialize(self) -> List[Dict[str, Any]]:
        """Current row set according to snapshot + every delta consumed so far.

        ``initial_rows`` must already be complete for this projection: for a
        freshly-subscribed client it is the seed snapshot; for a resumed
        client it is the reconstructed state at the token.
        """
        pk_name = self._db.table(self.table).schema.pk.name
        rows = {r[pk_name]: dict(r) for r in self.initial_rows}
        for change in self._applied:
            if change.op == "delete":
                rows.pop(change.pk, None)
            elif change.op == "insert":
                rows[change.pk] = dict(change.after)
            else:
                # An update only refreshes the columns this subscriber sees;
                # the rest of its stored image is still valid.
                base = rows.setdefault(change.pk, dict(change.before or {}))
                base.update(change.after or {})
        return [rows[k] for k in sorted(rows, key=_sort_key)]

    # -- consumption -------------------------------------------------------
    def poll(self, limit: Optional[int] = None) -> ChangeBatch:
        """Return committed changes after this subscription's token.

        ``limit`` caps how many *log entries* are consumed so a slow
        subscriber can catch up in slices; the token advances past every
        consumed entry (including entries for other tables, which are
        filtered out of the delivered batch). The projection is applied
        before the batch is formed; the initial snapshot is unaffected.
        """
        db = self._db
        if self.token < db.log_horizon:
            raise SubscriptionError(
                "subscription token %d fell behind the GC horizon %d; "
                "re-seed from a fresh snapshot" % (self.token, db.log_horizon)
            )
        entries = db._log.since(self.token)
        if limit is not None:
            entries = entries[:max(0, limit)]
        projected: List[Change] = []
        token = self.token
        for entry in entries:
            # The token is the global log position; always advance it, even
            # past entries belonging to other tables.
            token = entry.seq
            if entry.table != self.table:
                continue
            before, after = entry.payload(self.columns)
            projected.append(Change(entry.seq, entry.table, entry.op, entry.pk,
                                    before, after))
        if self.coalesce:
            projected = _coalesce(projected, self.table)
        batch = ChangeBatch(self.table, token, projected)
        self.token = token
        self.batch_count += 1
        self.change_count += len(projected)
        self._applied_changes.extend(projected)
        return batch

    @property
    def _applied(self) -> List[Change]:
        return self._applied_changes

    def catch_up(self) -> ChangeBatch:
        """Drain every pending log entry into one coalesced batch."""
        return self.poll()

    def close(self) -> None:
        db = self._db
        if self in db._open_subs:
            db._open_subs.remove(self)

    def __enter__(self) -> "Subscription":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def __repr__(self) -> str:
        return "Subscription(table=%s, columns=%s, token=%d)" % (
            self.table, self.columns, self.token)


def _coalesce(changes: List[Change], table: str) -> List[Change]:
    """Fold per-pk change sequences into their net effect.

    For each pk: the batch starts from ``first_before`` (``None`` if the row
    did not exist) and ends at ``last_after`` (``None`` if it no longer
    exists). That pair fully determines the net operation.
    """
    if not changes:
        return []
    order: List[Any] = []
    first_before: Dict[Any, Optional[Dict[str, Any]]] = {}
    last_after: Dict[Any, Optional[Dict[str, Any]]] = {}
    last_seq: Dict[Any, int] = {}

    for ch in changes:
        if ch.pk not in last_seq:
            order.append(ch.pk)
            first_before[ch.pk] = ch.before
        last_after[ch.pk] = ch.after
        last_seq[ch.pk] = ch.seq

    out: List[Change] = []
    for pk in order:
        before = first_before[pk]
        after = last_after[pk]
        if before is None and after is None:
            continue  # net no-op (insert then delete)
        if before is None:
            op = "insert"
        elif after is None:
            op = "delete"
        elif before == after:
            continue  # net no-op (update and revert)
        else:
            op = "update"
        out.append(Change(last_seq[pk], table, op, pk, before, after))
    return out


def _sort_key(value: Any) -> Tuple[int, Any]:
    if value is None:
        return (0, "")
    if isinstance(value, bool):
        return (1, int(value))
    if isinstance(value, (int, float)):
        return (2, value)
    return (3, str(value))
