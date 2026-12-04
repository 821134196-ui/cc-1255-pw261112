"""A deliberately small SQL front end.

Supported grammar (case-insensitive keywords, unquoted identifiers)::

    CREATE TABLE [IF NOT EXISTS] t (col TYPE [PRIMARY KEY] [NOT NULL], ...)
    DROP TABLE [IF EXISTS] t
    INSERT INTO t [(col, ...)] VALUES (expr, ...) [, (expr, ...) ...]
    UPDATE t SET col = expr [, ...] [WHERE expr]
    DELETE FROM t [WHERE expr]
    SELECT * | col [, ...] FROM t [WHERE expr] [ORDER BY col [ASC|DESC], ...]
    BEGIN | START TRANSACTION | COMMIT | ROLLBACK

Expressions support literals, column references, ``+ - * /``, comparisons
``= <> != < <= > >=``, ``IS [NOT] NULL``, ``AND``/``OR``/``NOT`` and
parentheses.  There are no functions, joins, or subqueries -- the point of this
project is transaction/subscription semantics, not SQL coverage.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, List, Optional, Sequence, Tuple


class ParseError(Exception):
    def __init__(self, message: str, sql: str, position: int):
        self.position = position
        snippet = sql[max(0, position - 12): position + 12].replace("\n", " ")
        super().__init__("%s near %r (at %d)" % (message, snippet, position))


_TOKEN_RE = re.compile(
    r"""
    (?P<WS>   \s+ )
  | (?P<STR>  '(?:[^']*(?:''[^']*)*)' )
  | (?P<NUM>  (?:\d+\.\d*|\.\d+|\d+) )
  | (?P<IDENT>[A-Za-z_][A-Za-z0-9_]* )
  | (?P<OP>   <=|>=|<>|!=|=|<|>|\(|\)|,|;|\+|-|\*|/ )
    """,
    re.VERBOSE,
)


@dataclass(frozen=True)
class Token:
    kind: str  # IDENT, NUM, STR, OP, EOF
    value: str
    pos: int


def tokenize(sql: str) -> List[Token]:
    tokens: List[Token] = []
    i = 0
    n = len(sql)
    while i < n:
        m = _TOKEN_RE.match(sql, i)
        if not m:
            raise ParseError("unexpected character %r" % sql[i], sql, i)
        kind = m.lastgroup
        text = m.group()
        if kind == "STR":
            tokens.append(Token("STR", text[1:-1].replace("''", "'"), i))
        elif kind == "WS":
            pass
        else:
            tokens.append(Token(kind, text, i))
        i = m.end()
    tokens.append(Token("EOF", "", n))
    return tokens


# -- AST --------------------------------------------------------------------

@dataclass
class Expr:
    pass


@dataclass
class Lit(Expr):
    value: Any


@dataclass
class ColRef(Expr):
    name: str


@dataclass
class Unary(Expr):
    op: str          # "-" or "not"
    operand: Expr


@dataclass
class Binary(Expr):
    op: str          # comparison / arithmetic
    left: Expr
    right: Expr


@dataclass
class BoolOp(Expr):
    op: str          # "and" | "or"
    left: Expr
    right: Expr


@dataclass
class IsNull(Expr):
    operand: Expr
    negate: bool


@dataclass
class ColumnDef:
    name: str
    decl: str
    primary_key: bool = False
    not_null: bool = False


@dataclass
class CreateTable:
    table: str
    columns: List[ColumnDef]
    if_not_exists: bool = False


@dataclass
class DropTable:
    table: str
    if_exists: bool = False


@dataclass
class Insert:
    table: str
    columns: Optional[List[str]]
    rows: List[List[Expr]]


@dataclass
class Update:
    table: str
    assignments: List[Tuple[str, Expr]]
    where: Optional[Expr]


@dataclass
class Delete:
    table: str
    where: Optional[Expr]


@dataclass
class Select:
    table: str
    columns: List[str]            # ["*"] expanded later
    where: Optional[Expr]
    order_by: List[Tuple[str, bool]] = field(default_factory=list)  # (col, desc)


@dataclass
class Begin:
    pass


@dataclass
class Commit:
    pass


@dataclass
class Rollback:
    pass


Statement = Any


class Parser:
    def __init__(self, sql: str):
        self.sql = sql
        self.tokens = tokenize(sql)
        self.i = 0

    # -- token helpers -----------------------------------------------------
    def peek(self, offset: int = 0) -> Token:
        return self.tokens[min(self.i + offset, len(self.tokens) - 1)]

    def advance(self) -> Token:
        tok = self.tokens[self.i]
        self.i += 1
        return tok

    def kw(self, *words: str) -> bool:
        """Consume the next token if it is one of ``words`` (as keywords)."""
        tok = self.peek()
        if tok.kind == "IDENT" and tok.value.upper() in [w.upper() for w in words]:
            self.i += 1
            return True
        return False

    def expect_kw(self, word: str) -> None:
        tok = self.peek()
        if tok.kind != "IDENT" or tok.value.upper() != word.upper():
            raise ParseError("expected %s" % word, self.sql, tok.pos)
        self.i += 1

    def expect_op(self, op: str) -> None:
        tok = self.peek()
        if tok.kind != "OP" or tok.value != op:
            raise ParseError("expected %r" % op, self.sql, tok.pos)
        self.i += 1

    def ident(self) -> str:
        tok = self.peek()
        if tok.kind != "IDENT":
            raise ParseError("expected identifier", self.sql, tok.pos)
        self.i += 1
        return tok.value

    def at_end(self) -> bool:
        return self.peek().kind == "EOF"

    def end_statement(self) -> None:
        if self.peek().kind == "OP" and self.peek().value == ";":
            self.i += 1

    # -- entry points ------------------------------------------------------
    def parse_script(self) -> List[Statement]:
        stmts: List[Statement] = []
        while not self.at_end():
            if self.peek().kind == "OP" and self.peek().value == ";":
                self.i += 1
                continue
            stmts.append(self.statement())
            self.end_statement()
        return stmts

    def statement(self) -> Statement:
        tok = self.peek()
        if tok.kind != "IDENT":
            raise ParseError("expected a statement", self.sql, tok.pos)
        word = tok.value.upper()
        if word == "CREATE":
            return self.create_table()
        if word == "DROP":
            return self.drop_table()
        if word == "INSERT":
            return self.insert()
        if word == "UPDATE":
            return self.update()
        if word == "DELETE":
            return self.delete()
        if word == "SELECT":
            return self.select()
        if word in ("BEGIN", "START"):
            self.advance()
            if word == "START":
                self.expect_kw("TRANSACTION")
            return Begin()
        if word == "COMMIT":
            self.advance()
            self.kw("TRANSACTION")
            return Commit()
        if word == "ROLLBACK":
            self.advance()
            self.kw("TRANSACTION")
            return Rollback()
        raise ParseError("unsupported statement %r" % tok.value, self.sql, tok.pos)

    # -- statements --------------------------------------------------------
    def create_table(self) -> CreateTable:
        self.advance()  # CREATE
        self.expect_kw("TABLE")
        if_not_exists = False
        if self.kw("IF"):
            self.expect_kw("NOT")
            self.expect_kw("EXISTS")
            if_not_exists = True
        table = self.ident()
        self.expect_op("(")
        columns: List[ColumnDef] = []
        table_pk: Optional[str] = None
        while True:
            if self.kw("PRIMARY"):
                self.expect_kw("KEY")
                self.expect_op("(")
                table_pk = self.ident()
                self.expect_op(")")
            else:
                name = self.ident()
                decl = self.ident()  # type name; keep it single-word
                if self.peek().kind == "OP" and self.peek().value == "(":
                    # VARCHAR(n) / CHAR(n): consume the size spec
                    depth = 0
                    while True:
                        t = self.advance()
                        if t.value == "(":
                            depth += 1
                        elif t.value == ")":
                            depth -= 1
                            if depth == 0:
                                break
                pk = False
                not_null = False
                while True:
                    if self.kw("PRIMARY"):
                        self.expect_kw("KEY")
                        pk = True
                    elif self.kw("NOT"):
                        self.expect_kw("NULL")
                        not_null = True
                    elif self.kw("UNIQUE"):
                        pass
                    else:
                        break
                columns.append(ColumnDef(name, decl, pk, not_null))
            if self.peek().kind == "OP" and self.peek().value == ",":
                self.i += 1
                continue
            break
        self.expect_op(")")
        if table_pk is not None:
            for c in columns:
                if c.name == table_pk:
                    c.primary_key = True
                elif c.primary_key:
                    raise ParseError("multiple primary keys", self.sql, self.peek().pos)
        if not any(c.primary_key for c in columns):
            raise ParseError("table %s needs a primary key" % table,
                             self.sql, self.peek().pos)
        return CreateTable(table, columns, if_not_exists)

    def drop_table(self) -> DropTable:
        self.advance()
        self.expect_kw("TABLE")
        if_exists = False
        if self.kw("IF"):
            self.expect_kw("EXISTS")
            if_exists = True
        return DropTable(self.ident(), if_exists)

    def insert(self) -> Insert:
        self.advance()
        self.expect_kw("INTO")
        table = self.ident()
        columns: Optional[List[str]] = None
        if self.peek().kind == "OP" and self.peek().value == "(":
            self.i += 1
            columns = [self.ident()]
            while self.peek().kind == "OP" and self.peek().value == ",":
                self.i += 1
                columns.append(self.ident())
            self.expect_op(")")
        self.expect_kw("VALUES")
        rows = [self.value_row()]
        while self.peek().kind == "OP" and self.peek().value == ",":
            self.i += 1
            rows.append(self.value_row())
        return Insert(table, columns, rows)

    def value_row(self) -> List[Expr]:
        self.expect_op("(")
        exprs = [self.expr()]
        while self.peek().kind == "OP" and self.peek().value == ",":
            self.i += 1
            exprs.append(self.expr())
        self.expect_op(")")
        return exprs

    def update(self) -> Update:
        self.advance()
        table = self.ident()
        self.expect_kw("SET")
        assignments = [self.assignment()]
        while self.peek().kind == "OP" and self.peek().value == ",":
            self.i += 1
            assignments.append(self.assignment())
        where = None
        if self.kw("WHERE"):
            where = self.expr()
        return Update(table, assignments, where)

    def assignment(self) -> Tuple[str, Expr]:
        col = self.ident()
        self.expect_op("=")
        return col, self.expr()

    def delete(self) -> Delete:
        self.advance()
        self.expect_kw("FROM")
        table = self.ident()
        where = None
        if self.kw("WHERE"):
            where = self.expr()
        return Delete(table, where)

    def select(self) -> Select:
        self.advance()
        columns: List[str] = []
        if self.peek().kind == "OP" and self.peek().value == "*":
            self.i += 1
            columns = ["*"]
        else:
            columns.append(self.ident())
            while self.peek().kind == "OP" and self.peek().value == ",":
                self.i += 1
                columns.append(self.ident())
        self.expect_kw("FROM")
        table = self.ident()
        where = None
        if self.kw("WHERE"):
            where = self.expr()
        order_by: List[Tuple[str, bool]] = []
        if self.kw("ORDER"):
            self.expect_kw("BY")
            while True:
                col = self.ident()
                desc = False
                if self.kw("DESC"):
                    desc = True
                else:
                    self.kw("ASC")
                order_by.append((col, desc))
                if self.peek().kind == "OP" and self.peek().value == ",":
                    self.i += 1
                    continue
                break
        return Select(table, columns, where, order_by)

    # -- expressions -------------------------------------------------------
    def expr(self) -> Expr:
        return self.or_expr()

    def or_expr(self) -> Expr:
        left = self.and_expr()
        while self.kw("OR"):
            left = BoolOp("or", left, self.and_expr())
        return left

    def and_expr(self) -> Expr:
        left = self.not_expr()
        while self.kw("AND"):
            left = BoolOp("and", left, self.not_expr())
        return left

    def not_expr(self) -> Expr:
        if self.kw("NOT"):
            return Unary("not", self.not_expr())
        return self.comparison()

    def comparison(self) -> Expr:
        left = self.additive()
        tok = self.peek()
        if tok.kind == "OP" and tok.value in ("=", "<>", "!=", "<", "<=", ">", ">="):
            op = self.advance().value
            right = self.additive()
            return Binary(op, left, right)
        if self.kw("IS"):
            negate = False
            if self.kw("NOT"):
                negate = True
            self.expect_kw("NULL")
            return IsNull(left, negate)
        return left

    def additive(self) -> Expr:
        left = self.multiplicative()
        while self.peek().kind == "OP" and self.peek().value in ("+", "-"):
            op = self.advance().value
            left = Binary(op, left, self.multiplicative())
        return left

    def multiplicative(self) -> Expr:
        left = self.unary()
        while self.peek().kind == "OP" and self.peek().value in ("*", "/"):
            op = self.advance().value
            left = Binary(op, left, self.unary())
        return left

    def unary(self) -> Expr:
        if self.peek().kind == "OP" and self.peek().value == "-":
            self.i += 1
            operand = self.unary()
            if isinstance(operand, Lit) and isinstance(operand.value, (int, float)) \
                    and not isinstance(operand.value, bool):
                return Lit(-operand.value)
            return Unary("-", operand)
        if self.peek().kind == "OP" and self.peek().value == "+":
            self.i += 1
            return self.unary()
        return self.primary()

    def primary(self) -> Expr:
        tok = self.peek()
        if tok.kind == "NUM":
            self.i += 1
            if "." in tok.value:
                return Lit(float(tok.value))
            return Lit(int(tok.value))
        if tok.kind == "STR":
            self.i += 1
            return Lit(tok.value)
        if tok.kind == "OP" and tok.value == "(":
            self.i += 1
            e = self.expr()
            self.expect_op(")")
            return e
        if tok.kind == "IDENT":
            upper = tok.value.upper()
            if upper == "NULL":
                self.i += 1
                return Lit(None)
            if upper == "TRUE":
                self.i += 1
                return Lit(True)
            if upper == "FALSE":
                self.i += 1
                return Lit(False)
            self.i += 1
            return ColRef(tok.value)
        raise ParseError("expected an expression", self.sql, tok.pos)


def parse(sql: str) -> List[Statement]:
    return Parser(sql).parse_script()


def split_statements(sql: str) -> List[str]:
    """Utility for tooling: split a script on top-level semicolons."""
    parts: List[str] = []
    start = 0
    in_str = False
    i = 0
    while i < len(sql):
        ch = sql[i]
        if ch == "'":
            if in_str and i + 1 < len(sql) and sql[i + 1] == "'":
                i += 2
                continue
            in_str = not in_str
        elif ch == ";" and not in_str:
            parts.append(sql[start:i].strip())
            start = i + 1
        i += 1
    tail = sql[start:].strip()
    if tail:
        parts.append(tail)
    return parts
