"""A conservative guard for the SQL sent to the Flink SQL Gateway.

The guard does not parse Flink SQL. It runs a small lexer that understands the
parts of Flink's lexical grammar that can hide text from a naive check:
``--`` and ``/* */`` comments (including ``/*+ hints */``), ``'...'`` string
literals with ``''`` escapes, and quoted identifiers in backticks or double
quotes. Everything else is reduced to words, numbers, punctuation and
semicolons.

With that token stream it checks, in read-only mode, that

* the input holds exactly one statement (a trailing semicolon is allowed);
* the statement starts with ``SELECT``, ``WITH``, ``VALUES``, ``SHOW``,
  ``DESCRIBE``/``DESC`` or ``EXPLAIN`` (a query may be wrapped in parentheses),
  and an ``EXPLAIN`` only explains a query;
* no keyword that changes data, metadata or session state (``INSERT``,
  ``CREATE``, ``SET``, ``EXECUTE``, ``ADD``, ``LOAD``, ``USE``...) appears
  anywhere outside a string literal, quoted identifier or comment.

The last rule is deliberately broad: it rejects a column called ``update``
unless it is quoted (`` `update` ``), but it also rejects ``INSERT`` hidden in a
CTE or a subquery without having to understand the grammar around it.

Words are compared after Unicode NFKC normalization, so ``INSERT`` spelled in
full-width letters (U+FF29 U+FF2E ...) counts as ``INSERT``. Characters that Flink's lexer would not
accept outside a literal (zero-width spaces, non-breaking spaces, a full-width
semicolon...) are rejected rather than guessed at.

With ``allow_write`` the statement type checks are skipped, but the input must
still be a single statement, and statements that load code into the gateway
(``ADD JAR``, ``REMOVE JAR``, ``LOAD MODULE``, ``UNLOAD MODULE`` and
``CREATE FUNCTION ... USING JAR``) are always rejected.
"""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass
from enum import Enum


class SqlGuardError(ValueError):
    """The statement was rejected by the guard."""


class Kind(Enum):
    WORD = "word"
    NUMBER = "number"
    STRING = "string"
    QUOTED_IDENT = "quoted_ident"
    PUNCT = "punct"
    SEMICOLON = "semicolon"


@dataclass(frozen=True)
class Token:
    kind: Kind
    text: str
    pos: int

    @property
    def keyword(self) -> str:
        """The word normalized for keyword comparison (empty for non-words)."""
        if self.kind is not Kind.WORD:
            return ""
        return unicodedata.normalize("NFKC", self.text).upper()


READ_ONLY_LEADING = frozenset({"SELECT", "WITH", "VALUES", "SHOW", "DESCRIBE", "DESC", "EXPLAIN"})
QUERY_LEADING = frozenset({"SELECT", "WITH", "VALUES"})

# Keywords that never appear in a read-only statement. Matching is on whole
# words outside literals, quoted identifiers and comments. Words that are also
# built-in function names (TRUNCATE, REPLACE...) are left out: they can only
# change state as the leading keyword, which is checked separately.
WRITE_KEYWORDS = frozenset(
    {
        "INSERT",
        "UPSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "OVERWRITE",
        "CREATE",
        "DROP",
        "ALTER",
        "EXECUTE",
        "EXEC",
        "STATEMENT",
        "BEGIN",
        "SET",
        "RESET",
        "CALL",
        "COMPILE",
        "ANALYZE",
        "REFRESH",
        "SUSPEND",
        "RESUME",
        "STOP",
        "ADD",
        "REMOVE",
        "LOAD",
        "UNLOAD",
        "USE",
        "GRANT",
        "REVOKE",
    }
)

# Statements that load code into the gateway process. Blocked in every mode.
CODE_LOADING = (("ADD", "JAR"), ("REMOVE", "JAR"), ("LOAD", "MODULE"), ("UNLOAD", "MODULE"))

_ASCII_PUNCT = set("()[]{},.:+-*/%<>=!|&^~?@#\\")


def tokenize(sql: str) -> list[Token]:
    """Split ``sql`` into tokens, dropping whitespace and comments.

    Raises SqlGuardError for unterminated literals or comments and for
    characters outside literals that Flink's lexer would not accept.
    """
    tokens: list[Token] = []
    i = 0
    n = len(sql)
    while i < n:
        c = sql[i]
        if c in " \t\r\n\f":
            i += 1
        elif sql.startswith("--", i):
            end = _find_line_end(sql, i)
            i = end
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            if end < 0:
                raise SqlGuardError(f"unterminated comment starting at offset {i}")
            i = end + 2
        elif c in "'`\"":
            end = _find_quote_end(sql, i, c)
            kind = Kind.STRING if c == "'" else Kind.QUOTED_IDENT
            tokens.append(Token(kind, sql[i : end + 1], i))
            i = end + 1
        elif c == ";":
            tokens.append(Token(Kind.SEMICOLON, c, i))
            i += 1
        elif c.isascii() and c.isdigit():
            j = i
            while j < n and sql[j].isascii() and (sql[j].isalnum() or sql[j] in "._"):
                j += 1
            tokens.append(Token(Kind.NUMBER, sql[i:j], i))
            i = j
        elif c == "_" or c == "$" or (c.isalpha()):
            j = i
            while j < n and (sql[j].isalnum() or sql[j] in "_$"):
                j += 1
            tokens.append(Token(Kind.WORD, sql[i:j], i))
            i = j
        elif c in _ASCII_PUNCT:
            tokens.append(Token(Kind.PUNCT, c, i))
            i += 1
        else:
            name = unicodedata.name(c, "unknown")
            raise SqlGuardError(
                f"unexpected character U+{ord(c):04X} ({name}) at offset {i}; "
                "put non-ASCII text inside a string literal or a quoted identifier"
            )
    return tokens


def _find_line_end(sql: str, start: int) -> int:
    for j in range(start, len(sql)):
        if sql[j] in "\r\n":
            return j
    return len(sql)


def _find_quote_end(sql: str, start: int, quote: str) -> int:
    """Index of the quote closing the literal opened at ``start``.

    A doubled quote is an escaped quote. A backslash has no special meaning,
    as in Flink SQL.
    """
    j = start + 1
    n = len(sql)
    while j < n:
        if sql[j] == quote:
            if j + 1 < n and sql[j + 1] == quote:
                j += 2
                continue
            return j
        j += 1
    what = "string literal" if quote == "'" else "quoted identifier"
    raise SqlGuardError(f"unterminated {what} starting at offset {start}")


def split_statements(tokens: list[Token]) -> list[list[Token]]:
    """Group tokens into statements at top-level semicolons.

    Semicolons inside ``EXECUTE STATEMENT SET BEGIN ... END`` belong to the
    statement set. Empty statements (``;;``) are dropped.
    """
    statements: list[list[Token]] = []
    current: list[Token] = []
    in_block = False
    for tok in tokens:
        if tok.kind is Kind.SEMICOLON and not in_block:
            if current:
                statements.append(current)
            current = []
            continue
        current.append(tok)
        kws = [t.keyword for t in current[-3:]]
        if kws == ["STATEMENT", "SET", "BEGIN"]:
            in_block = True
        elif in_block and tok.keyword == "END":
            in_block = False
    if current:
        statements.append(current)
    return statements


@dataclass(frozen=True)
class CheckedStatement:
    """A statement accepted by the guard."""

    sql: str
    """The statement text, without a trailing semicolon."""
    kind: str
    """Its leading keyword, upper-cased (``SELECT``, ``SHOW``, ``INSERT``...)."""


def check_statement(sql: str, *, allow_write: bool = False) -> CheckedStatement:
    """Validate ``sql`` and return the single statement it contains.

    Raises SqlGuardError with a message suitable for the caller when the
    statement is rejected.
    """
    if not sql or not sql.strip():
        raise SqlGuardError("the statement is empty")
    tokens = tokenize(sql)
    statements = split_statements(tokens)
    if not statements:
        raise SqlGuardError("the statement is empty (only comments or semicolons)")
    if len(statements) > 1:
        raise SqlGuardError(
            f"found {len(statements)} statements; send one statement per call "
            "(a semicolon inside a string must be part of a quoted literal)"
        )
    stmt = statements[0]
    _reject_code_loading(stmt)

    leading = _leading_keyword(stmt)
    if not allow_write:
        _check_read_only(stmt, leading)

    # Drop everything after the statement's last token (a trailing semicolon
    # and any comments), keep everything before it verbatim.
    last = stmt[-1]
    text = sql[: last.pos + len(last.text)].strip()
    return CheckedStatement(sql=text, kind=leading or stmt[0].text)


def _leading_keyword(stmt: list[Token]) -> str:
    """The first word of the statement, skipping opening parentheses."""
    for tok in stmt:
        if tok.kind is Kind.PUNCT and tok.text == "(":
            continue
        return tok.keyword
    return ""


def _reject_code_loading(stmt: list[Token]) -> None:
    words = [t.keyword for t in stmt]
    for i in range(len(words) - 1):
        pair = (words[i], words[i + 1])
        if pair in CODE_LOADING:
            raise SqlGuardError(
                f"{pair[0]} {pair[1]} loads code into the SQL Gateway and is never allowed"
            )
        if pair == ("USING", "JAR"):
            raise SqlGuardError("CREATE FUNCTION ... USING JAR loads code and is never allowed")


def _check_read_only(stmt: list[Token], leading: str) -> None:
    hint = "start the server with --allow-write to run statements that change state"
    if stmt[0].kind is Kind.PUNCT and stmt[0].text == "(" and leading not in QUERY_LEADING:
        raise SqlGuardError("only a query may be wrapped in parentheses")
    if leading not in READ_ONLY_LEADING:
        shown = leading or stmt[0].text
        raise SqlGuardError(
            f"{shown} statements are not allowed in read-only mode; allowed: "
            "SELECT, WITH, VALUES, SHOW, DESCRIBE, EXPLAIN. " + hint
        )

    skip: set[int] = set()
    first = _first_word_index(stmt)
    if leading == "SHOW" and first + 1 < len(stmt) and stmt[first + 1].keyword == "CREATE":
        # SHOW CREATE TABLE/VIEW/CATALOG/... only prints DDL.
        skip.add(first + 1)
    if leading == "EXPLAIN":
        _check_explain(stmt, first)

    for i, tok in enumerate(stmt):
        if i in skip:
            continue
        if tok.keyword in WRITE_KEYWORDS:
            raise SqlGuardError(
                f"{tok.keyword} (at offset {tok.pos}) is not allowed in read-only mode; "
                "quote identifiers that are also keywords with backticks. " + hint
            )


def _first_word_index(stmt: list[Token]) -> int:
    for i, tok in enumerate(stmt):
        if tok.kind is Kind.WORD:
            return i
    return 0


# Words that may follow EXPLAIN before the explained statement.
_EXPLAIN_DETAILS = frozenset(
    {
        "PLAN",
        "FOR",
        "ESTIMATED_COST",
        "CHANGELOG_MODE",
        "JSON_EXECUTION_PLAN",
        "PLAN_ADVICE",
    }
)


def _check_explain(stmt: list[Token], first: int) -> None:
    for tok in stmt[first + 1 :]:
        if tok.kind is Kind.PUNCT and tok.text in ",(":
            continue
        if tok.keyword in _EXPLAIN_DETAILS:
            continue
        if tok.keyword in QUERY_LEADING:
            return
        break
    raise SqlGuardError("EXPLAIN is only allowed for queries in read-only mode")


def quote_identifier(name: str) -> str:
    """Quote ``name`` as a Flink SQL identifier."""
    if not name:
        raise SqlGuardError("an identifier cannot be empty")
    return "`" + name.replace("`", "``") + "`"
