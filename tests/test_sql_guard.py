from __future__ import annotations

import pytest

from mcp_server_flink.sql_guard import (
    Kind,
    SqlGuardError,
    check_statement,
    quote_identifier,
    split_statements,
    tokenize,
)

ALLOWED = [
    "SELECT 1",
    "select * from orders",
    "  SELECT 1 ;  ",
    "SELECT 1; -- trailing comment",
    "SELECT 1; /* trailing */ ;",
    "WITH t AS (SELECT 1 AS x) SELECT x FROM t",
    "VALUES (1), (2)",
    "(SELECT 1) UNION ALL (SELECT 2)",
    "((SELECT 1))",
    "SHOW TABLES",
    "SHOW CATALOGS",
    "SHOW CREATE TABLE orders",
    "SHOW CREATE VIEW v",
    "SHOW JOBS",
    "SHOW FUNCTIONS",
    "SHOW FULL MODULES",
    "SHOW JARS",
    "SHOW CURRENT DATABASE",
    "SHOW TABLES FROM cat.db LIKE '%orders%'",
    "DESCRIBE orders",
    "DESC orders",
    "DESCRIBE `cat`.`db`.`orders`",
    "DESCRIBE JOB '45a6ae070b1afa4a854900a90f2e2f39'",
    "EXPLAIN SELECT 1",
    "EXPLAIN PLAN FOR SELECT * FROM t",
    "EXPLAIN ESTIMATED_COST, CHANGELOG_MODE SELECT * FROM t",
    "EXPLAIN WITH t AS (SELECT 1) SELECT * FROM t",
    # Keywords inside literals, quoted identifiers and comments are text.
    "SELECT 'INSERT INTO t VALUES (1)' AS s",
    "SELECT 'a;b' AS s",
    "SELECT 'it''s; DROP TABLE x' AS s",
    "SELECT `insert`, `drop` FROM t",
    "SELECT `weird``name;` FROM t",
    "SELECT 1 -- ; DROP TABLE t",
    "SELECT /* ; INSERT INTO t */ 1",
    "SELECT /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ * FROM t",
    "SELECT 'a\\' AS backslash_is_literal",
    "SELECT * FROM t ORDER BY x DESC LIMIT 10",
    # Built-in functions whose names are also statement keywords.
    "SELECT TRUNCATE(1.23, 1), REPLACE('ab', 'a', 'b')",
    "SELECT 'ünïcödé' AS s, `列` FROM t",
    "SELECT naïve FROM t",
    "SELECT * FROM t WHERE ts > TIMESTAMP '2024-01-01 00:00:00'",
    "SELECT x FROM TABLE(TUMBLE(TABLE t, DESCRIPTOR(ts), INTERVAL '1' MINUTES))",
    "SELECT 1e10, 1.5, .5",
]


@pytest.mark.parametrize("sql", ALLOWED)
def test_allowed(sql: str) -> None:
    check_statement(sql)


REJECTED = [
    ("INSERT INTO t SELECT 1", "INSERT statements are not allowed"),
    ("insert into t values (1)", "INSERT"),
    ("InSeRt INTO t VALUES (1)", "INSERT"),
    ("INSERT OVERWRITE t SELECT 1", "INSERT"),
    ("CREATE TABLE t (x INT) WITH ('connector'='blackhole')", "CREATE"),
    ("CREATE TEMPORARY VIEW v AS SELECT 1", "CREATE"),
    ("CREATE FUNCTION f AS 'com.example.F'", "CREATE"),
    ("CREATE TABLE t2 AS SELECT * FROM t", "CREATE"),
    ("DROP TABLE t", "DROP"),
    ("DROP CATALOG c", "DROP"),
    ("ALTER TABLE t SET ('x'='y')", "ALTER"),
    ("TRUNCATE TABLE t", "TRUNCATE"),
    ("DELETE FROM t WHERE x = 1", "DELETE"),
    ("UPDATE t SET x = 1", "UPDATE"),
    ("SET 'table.exec.resource.default-parallelism' = '100'", "SET"),
    ("SET", "SET"),
    ("RESET", "RESET"),
    ("RESET 'execution.runtime-mode'", "RESET"),
    ("USE CATALOG other", "USE"),
    ("USE db", "USE"),
    ("LOAD MODULE hive", "LOAD MODULE"),
    ("UNLOAD MODULE core", "UNLOAD MODULE"),
    ("ADD JAR '/tmp/evil.jar'", "ADD JAR"),
    ("REMOVE JAR '/tmp/x.jar'", "REMOVE JAR"),
    ("EXECUTE STATEMENT SET BEGIN INSERT INTO a SELECT 1; INSERT INTO b SELECT 2; END", "EXECUTE"),
    ("EXECUTE INSERT INTO t SELECT 1", "EXECUTE"),
    ("EXECUTE PLAN '/tmp/plan.json'", "EXECUTE"),
    ("BEGIN STATEMENT SET", "BEGIN"),
    ("COMPILE PLAN '/tmp/p.json' FOR INSERT INTO t SELECT 1", "COMPILE"),
    ("CALL cat.sys.compact('t')", "CALL"),
    ("STOP JOB '45a6ae070b1afa4a854900a90f2e2f39'", "STOP"),
    ("ANALYZE TABLE t COMPUTE STATISTICS", "ANALYZE"),
    ("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE", "MERGE"),
    # Hidden after a harmless-looking prefix.
    ("WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x", "INSERT"),
    ("WITH x AS (INSERT INTO t SELECT 1) SELECT 1", "INSERT"),
    ("SELECT * FROM (INSERT INTO t SELECT 1)", "INSERT"),
    ("(INSERT INTO t SELECT 1)", "only a query may be wrapped"),
    ("(SHOW TABLES)", "only a query may be wrapped"),
    ("EXPLAIN INSERT INTO t SELECT 1", "EXPLAIN is only allowed for queries"),
    ("EXPLAIN STATEMENT SET BEGIN INSERT INTO t SELECT 1; END", "EXPLAIN"),
    ("EXPLAIN CREATE TABLE t AS SELECT 1", "EXPLAIN"),
    ("EXPLAIN PLAN FOR EXECUTE INSERT INTO t SELECT 1", "EXPLAIN"),
    ("SHOW TABLES; DROP TABLE t", "2 statements"),
    ("DESCRIBE t; SET 'a'='b'", "2 statements"),
    # Multiple statements, however they are disguised.
    ("SELECT 1; INSERT INTO t SELECT 1", "2 statements"),
    ("SELECT 1;INSERT INTO t SELECT 1", "2 statements"),
    ("SELECT 1 /* x */ ; /* y */ DROP TABLE t", "2 statements"),
    ("SELECT 1 -- comment\n; DROP TABLE t", "2 statements"),
    ("SELECT 'a;b'; DROP TABLE t", "2 statements"),
    ("SELECT `a;b`; DROP TABLE t", "2 statements"),
    ("SELECT 'it''s'; DROP TABLE t", "2 statements"),
    ("SELECT 1; SELECT 2", "2 statements"),
    # A backslash does not escape a quote in Flink SQL, so the string ends
    # at the second quote and the DROP is a second statement.
    ("SELECT 'a\\'; DROP TABLE t; --'", "2 statements"),
    # Comment tricks.
    ("/* SELECT */ INSERT INTO t SELECT 1", "INSERT"),
    ("-- SELECT\nINSERT INTO t SELECT 1", "INSERT"),
    ("SELECT 1 /* unterminated", "unterminated comment"),
    ("/*/ INSERT INTO t SELECT 1 /*/", "only comments"),
    ("SEL/**/ECT 1", "SEL statements"),
    # Unterminated literals would let text escape the lexer.
    ("SELECT 'abc", "unterminated string"),
    ("SELECT `abc", "unterminated quoted identifier"),
    ('SELECT "abc', "unterminated quoted identifier"),
    # Unicode tricks.
    ("\uff29\uff2e\uff33\uff25\uff32\uff34 INTO t SELECT 1", "INSERT"),
    ("SELECT 1 FROM t WHERE \uff44\uff45\uff4c\uff45\uff54\uff45 = 1", "DELETE"),
    ("\ufeffINSERT INTO t SELECT 1", "U+FEFF"),
    ("SELECT 1\u200b; DROP TABLE t", "U+200B"),
    ("SELECT 1\u00a0FROM t", "U+00A0"),
    ("SELECT 1\uff1b DROP TABLE t", "U+FF1B"),
    ("SELECT 1 \u037e DROP TABLE t", "U+037E"),
    ("INSERT\u200bINTO t SELECT 1", "U+200B"),
    ("SELECT 1 FROM t WHERE x = 1\u2028; DROP TABLE t", "U+2028"),
    # Code loading is refused even when it is not the leading keyword.
    ("SELECT 1 FROM t WHERE ADD JAR", "ADD JAR"),
    # Empty input.
    ("", "empty"),
    ("   ", "empty"),
    (";", "empty"),
    ("-- just a comment", "empty"),
    ("/* only */", "empty"),
    # Keywords used as bare identifiers are refused; quote them instead.
    ("SELECT update FROM t", "UPDATE"),
    ("SELECT x FROM t WHERE set = 1", "SET"),
]


@pytest.mark.parametrize(("sql", "message"), REJECTED)
def test_rejected(sql: str, message: str) -> None:
    with pytest.raises(SqlGuardError, match=_escape(message)):
        check_statement(sql)


def _escape(text: str) -> str:
    import re

    return re.escape(text)


def test_rejection_explains_allow_write() -> None:
    with pytest.raises(SqlGuardError, match="--allow-write"):
        check_statement("INSERT INTO t SELECT 1")


WRITE_ALLOWED = [
    "INSERT INTO t SELECT 1",
    "CREATE TABLE t (x INT) WITH ('connector' = 'datagen')",
    "SET 'execution.runtime-mode' = 'batch'",
    "DROP TABLE t",
    "EXECUTE STATEMENT SET BEGIN INSERT INTO a SELECT 1; INSERT INTO b SELECT 2; END",
    "EXECUTE STATEMENT SET BEGIN INSERT INTO a SELECT 1; INSERT INTO b SELECT 2; END;",
    "SELECT 1",
    "CREATE FUNCTION f AS 'com.example.F'",
]


@pytest.mark.parametrize("sql", WRITE_ALLOWED)
def test_allow_write_accepts_single_statements(sql: str) -> None:
    check_statement(sql, allow_write=True)


WRITE_REJECTED = [
    ("INSERT INTO a SELECT 1; INSERT INTO b SELECT 2", "2 statements"),
    ("EXECUTE STATEMENT SET BEGIN INSERT INTO a SELECT 1; END; DROP TABLE t", "2 statements"),
    ("ADD JAR '/tmp/x.jar'", "ADD JAR"),
    ("add  jar 's3://bucket/x.jar'", "ADD JAR"),
    ("REMOVE JAR '/tmp/x.jar'", "REMOVE JAR"),
    ("LOAD MODULE hive WITH ('hive-version' = '3.1.2')", "LOAD MODULE"),
    ("UNLOAD MODULE core", "UNLOAD MODULE"),
    ("CREATE FUNCTION f AS 'F' USING JAR '/tmp/x.jar'", "USING JAR"),
    ("CREATE TEMPORARY SYSTEM FUNCTION f AS 'F' LANGUAGE JAVA USING JAR 'x.jar'", "USING JAR"),
    ("ADD /* hidden */ JAR '/tmp/x.jar'", "ADD JAR"),
    ("SELECT 'x", "unterminated"),
]


@pytest.mark.parametrize(("sql", "message"), WRITE_REJECTED)
def test_allow_write_still_rejects(sql: str, message: str) -> None:
    with pytest.raises(SqlGuardError, match=_escape(message)):
        check_statement(sql, allow_write=True)


def test_trailing_semicolon_and_comments_are_removed() -> None:
    checked = check_statement("  SELECT 1 ;  -- done\n")
    assert checked.sql == "SELECT 1"
    assert checked.kind == "SELECT"


def test_inner_comments_are_kept() -> None:
    checked = check_statement("SELECT /*+ OPTIONS('a'='b') */ x FROM t;")
    assert checked.sql == "SELECT /*+ OPTIONS('a'='b') */ x FROM t"


def test_kind_for_parenthesized_query() -> None:
    assert check_statement("(SELECT 1)").kind == "SELECT"
    assert check_statement("desc t").kind == "DESC"


def test_tokenize_kinds() -> None:
    tokens = tokenize("SELECT `a``b`, 'it''s', \"q\", 1.5 FROM t; -- x")
    kinds = [t.kind for t in tokens]
    assert kinds == [
        Kind.WORD,
        Kind.QUOTED_IDENT,
        Kind.PUNCT,
        Kind.STRING,
        Kind.PUNCT,
        Kind.QUOTED_IDENT,
        Kind.PUNCT,
        Kind.NUMBER,
        Kind.WORD,
        Kind.WORD,
        Kind.SEMICOLON,
    ]
    assert tokens[1].text == "`a``b`"
    assert tokens[3].text == "'it''s'"


def test_split_keeps_statement_set_together() -> None:
    tokens = tokenize("EXECUTE STATEMENT SET BEGIN INSERT INTO a SELECT 1; END; SELECT 1")
    assert len(split_statements(tokens)) == 2


def test_quote_identifier() -> None:
    assert quote_identifier("orders") == "`orders`"
    assert quote_identifier("we`ird") == "`we``ird`"
    with pytest.raises(SqlGuardError):
        quote_identifier("")


def test_quoted_identifier_cannot_escape() -> None:
    # A quoted name built by quote_identifier is a single token.
    name = quote_identifier("x`; DROP TABLE t; --")
    check_statement(f"DESCRIBE {name}")
