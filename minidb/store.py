"""Schema, rows and the per-table row store.

Rows are immutable value objects keyed by primary key. The store keeps the
canonical *visible* version of every row plus a monotonic commit sequence used
both as the snapshot token and as the ordering token for incremental deltas.

Design notes
------------
* ``version`` on a stored row is the commit id that last wrote it. Rows written
by a transaction that is still open are never in ``Table._rows``; they live in
the transaction's private staging area (see ``db.py``). That is what keeps
"tentative rows" from ever leaking into a snapshot or a delta.
* Deletes are tombstones. They are kept so that a snapshot taken after a delete
  and a delta stream derived from the same log can be reconciled: a subscriber
  starting at commit N sees the row absent, and any delta <= N is ignored.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Tuple


class SchemaError(Exception):
    """Raised for unknown columns / tables / bad row shapes."""


@dataclass(frozen=True)
class Column:
    name: str
    decl: str
    primary_key: bool = False
    not_null: bool = False


_INT_HINTS = ("INT", "INTEGER", "BIGINT", "SMALLINT")
_STR_HINTS = ("STRING", "TEXT", "VARCHAR", "CHAR")
_FLOAT_HINTS = ("FLOAT", "REAL", "DOUBLE", "NUMERIC", "DECIMAL")
_BOOL_HINTS = ("BOOL", "BOOLEAN")


def _coerce(decl: str, value: Any) -> Any:
    """Strict-ish coercion so that SQL literals and Python values agree."""
    upper = decl.upper()
    if value is None:
        return None
    if upper.startswith(_INT_HINTS):
        if isinstance(value, bool):
            raise SchemaError("boolean is not a valid %s value" % decl)
        if isinstance(value, int):
            return value
        if isinstance(value, float) and value.is_integer():
            return int(value)
        if isinstance(value, str):
            try:
                return int(value)
            except ValueError:
                raise SchemaError("cannot coerce %r to %s" % (value, decl))
        raise SchemaError("cannot coerce %r to %s" % (value, decl))
    if upper.startswith(_STR_HINTS):
        if not isinstance(value, str):
            raise SchemaError("cannot coerce %r to %s" % (value, decl))
        return value
    if upper.startswith(_FLOAT_HINTS):
        if isinstance(value, bool):
            raise SchemaError("boolean is not a valid %s value" % decl)
        try:
            return float(value)
        except (TypeError, ValueError):
            raise SchemaError("cannot coerce %r to %s" % (value, decl))
    if upper.startswith(_BOOL_HINTS):
        if isinstance(value, bool):
            return value
        raise SchemaError("cannot coerce %r to %s" % (value, decl))
    # Unknown/loose type: accept anything as-is.
    return value


class Row:
    """An immutable row image. ``values`` is a column-name -> value dict."""

    __slots__ = ("values",)

    def __init__(self, values: Dict[str, Any]):
        object.__setattr__(self, "values", dict(values))

    def __setattr__(self, name, value):  # pragma: no cover - defensive
        raise AttributeError("Row is immutable")

    def __getitem__(self, col: str) -> Any:
        return self.values[col]

    def get(self, col: str, default: Any = None) -> Any:
        return self.values.get(col, default)

    def project(self, columns: Iterable[str]) -> Dict[str, Any]:
        return {c: self.values[c] for c in columns}

    def copy(self, **updates: Any) -> "Row":
        values = dict(self.values)
        values.update(updates)
        return Row(values)

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, Row):
            return self.values == other.values
        if isinstance(other, dict):
            return self.values == other
        return NotImplemented

    def __hash__(self) -> int:
        return hash(tuple(sorted((k, _freeze(v)) for k, v in self.values.items())))

    def __repr__(self) -> str:
        return "Row(%s)" % ", ".join("%s=%r" % kv for kv in self.values.items())


def _freeze(v: Any) -> Any:
    if isinstance(v, list):
        return ("__list__", tuple(_freeze(x) for x in v))
    if isinstance(v, dict):
        return ("__dict__", tuple(sorted((k, _freeze(x)) for k, x in v.items())))
    return v


@dataclass(frozen=True)
class Schema:
    table: str
    columns: Tuple[Column, ...]

    @property
    def pk(self) -> Column:
        for c in self.columns:
            if c.primary_key:
                return c
        raise SchemaError("table %s has no primary key" % self.table)

    @property
    def column_names(self) -> Tuple[str, ...]:
        return tuple(c.name for c in self.columns)

    def column(self, name: str) -> Column:
        for c in self.columns:
            if c.name == name:
                return c
        raise SchemaError("unknown column %r on table %s" % (name, self.table))

    def validate_projection(self, columns: Iterable[str]) -> List[str]:
        cols = list(columns)
        if not cols:
            raise SchemaError("empty column projection")
        for name in cols:
            self.column(name)  # raises SchemaError on unknown column
        return cols

    def coerce_row(self, values: Dict[str, Any]) -> Dict[str, Any]:
        unknown = set(values) - set(self.column_names)
        if unknown:
            raise SchemaError("unknown columns: %s" % ", ".join(sorted(unknown)))
        out: Dict[str, Any] = {}
        for c in self.columns:
            if c.name not in values:
                if c.not_null:
                    raise SchemaError("column %r may not be null" % c.name)
                out[c.name] = None
            else:
                coercer = _coerce(c.decl, values[c.name])
                if coercer is None and c.not_null:
                    raise SchemaError("column %r may not be null" % c.name)
                out[c.name] = coercer
        if out[self.pk.name] is None:
            raise SchemaError("primary key %r may not be null" % self.pk.name)
        return out


@dataclass
class Table:
    """Row store for one table.

    ``rows`` holds the latest committed value per primary key. Mutations are
    applied only by the engine's commit path (``Database._apply_committed``
    / ``_apply_staged_direct``); statements never touch this directly, which
    is what makes tentative rows unobservable.
    """

    schema: Schema
    rows: Dict[Any, Row] = field(default_factory=dict)

    # -- observation -------------------------------------------------------
    def snapshot(self) -> Dict[Any, Row]:
        return dict(self.rows)

    def visible(self, pk: Any) -> Optional[Row]:
        return self.rows.get(pk)


# -- change log -------------------------------------------------------------

INSERT = "insert"
UPDATE = "update"
DELETE = "delete"


@dataclass(frozen=True)
class Change:
    """A single committed mutation, scoped to a projection by subscriptions."""

    seq: int
    table: str
    op: str
    pk: Any
    before: Optional[Row]   # image before the commit (None for insert)
    after: Optional[Row]    # image after the commit (None for delete)

    def payload(self, columns: Iterable[str]) -> Tuple[Optional[Dict[str, Any]],
                                                       Optional[Dict[str, Any]]]:
        cols = list(columns)
        before = self.before.project(cols) if self.before is not None else None
        after = self.after.project(cols) if self.after is not None else None
        return before, after


@dataclass
class ChangeLog:
    """Append-only log of committed changes, addressed by commit seq."""

    entries: List[Change] = field(default_factory=list)

    def append(self, changes: List[Change]) -> None:
        self.entries.extend(changes)

    def since(self, seq: int) -> List[Change]:
        """Changes with ``change.seq > seq`` (seq is the last-consumed token)."""
        # Entries are appended in (commit, intra-commit) order, all with a
        # strictly increasing ``seq``, so bisect is safe.
        lo, hi = 0, len(self.entries)
        while lo < hi:
            mid = (lo + hi) // 2
            if self.entries[mid].seq <= seq:
                lo = mid + 1
            else:
                hi = mid
        return self.entries[lo:]

    def truncate_before(self, seq: int) -> int:
        """Drop entries with seq <= ``seq``; returns the number dropped."""
        n = 0
        while n < len(self.entries) and self.entries[n].seq <= seq:
            n += 1
        if n:
            del self.entries[:n]
        return n
