#!/usr/bin/env python3
"""Imports the vendored differential SQL corpus into tidb-ab file workloads (#1006).

    python3 tools/ab/workloads/imported/import_corpus.py [--corpus DIR] [--out DIR]
        [--excluded FILE] [--check]

Reads tools/ab/corpus/ngaut-difftests/ (statement files only; see its NOTICE.md) and writes, next
to this script, three workloads in tidb-ab's file format (tools/ab/README.md, "Workloads"):

- expr.sql: every line of expr/*.txt is a scalar expression, compared as `SELECT <expr>`;
- query.sql: the table-less SELECTs of query/*.txt and query_statements.txt, plus the statements
  of the parser-only inputs (parser/*.txt, statements.txt, real_statements.txt) that can run on
  an empty database: read-only, no table and no column reference;
- table.sql: every table/*.txt script in order, each in a fresh database: DDL, DML and session
  SETs in `-- ab:setup` sections (they run on A; SET also on B), reads in `-- ab:test` sections.

Every statement keeps its corpus file as its summary group (`-- ab:template <dir>/<name>`), so a
mismatch points back to the file it came from. Statements that cannot be compared are dropped,
and the reason counts are printed at the end:

- statements tidb-ab never sends to B (writes outside a table script, EXPLAIN / DESC / TRACE,
  locking reads), transaction control (setup runs on A in autocommit, so B can read what it
  wrote), global settings, a change of the current database, server or session state (PREPARE,
  LOCK TABLES, users, ADMIN, ...), session-local (TEMPORARY) tables;
- nondeterministic statements (time, random, session counters, SHOW WARNINGS and the like),
  unless the table script fixed the clock (`SET timestamp`) or the random seeds first;
- parser-only inputs that cannot run on an empty database (a table or a column reference);
- several statements on one line, unterminated quotes, `?` markers, duplicates within a workload;
- the statements listed in excluded.tsv (found by a live run: features outside Go TiDB v8.5.8,
  errors on A for reasons of the environment, nondeterminism the rules above miss, statements
  on which Go TiDB v8.5.8 panics and closes the connection).

The output is a function of the corpus, excluded.tsv and this script: re-running it rewrites the
same files. --check compares instead of writing (exit 1 when a file would change). Stdlib only.
"""

import argparse
import os
import re
import sys
from collections import Counter, OrderedDict

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(HERE))))
CORPUS = os.path.join(ROOT, "tools", "ab", "corpus", "ngaut-difftests")
EXCLUDED = os.path.join(HERE, "excluded.tsv")
WORKLOADS = ("expr", "query", "table")
SCRIPT = "tools/ab/workloads/imported/import_corpus.py"
CORPUS_REL = "tools/ab/corpus/ngaut-difftests"

# Drop reasons (printed with their counts).
R_WRITE = "not read-only (no setup outside a table script)"
R_TXN = "transaction control"
R_GLOBAL = "global or persisted setting"
R_USE_DB = "changes the current database"
R_LOCKING = "locking or file-writing read"
R_NOT_SENT = "not sent to B by tidb-ab (EXPLAIN, DESC, TRACE)"
R_STATE = "server or session state (PREPARE, LOCK TABLES, KILL, users, ADMIN, ...)"
R_TEMP = "session-local table (TEMPORARY)"
R_CHARSET = "connection character set (not reset between scripts)"
R_NONDET = "nondeterministic (time, random, session counters, server-specific)"
R_TABLES = "parser-only input: refers to tables the corpus does not create"
R_COLUMNS = "parser-only input: refers to columns or names without a table"
R_MULTI = "several statements on one line"
R_UNTERMINATED = "unterminated quote or comment"
R_PARAM = "parameter marker without a value"
R_DUPLICATE = "duplicate of an earlier statement in the same workload"
R_EXCLUDED = "excluded.tsv: {}"

TXN_WORDS = {"BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "START", "XA"}
STATE_WORDS = {
    "PREPARE", "EXECUTE", "DEALLOCATE", "LOCK", "UNLOCK", "KILL", "SHUTDOWN", "RESTART", "FLUSH",
    "ADMIN", "SPLIT", "LOAD", "IMPORT", "BATCH", "CALL", "DO", "FLASHBACK", "RECOVER", "OPTIMIZE",
    "BACKUP", "RESTORE", "GRANT", "REVOKE", "HELP", "CANCEL", "PAUSE", "RESUME", "QUERY", "PLAN",
    "BINLOG", "CHECKSUM", "REPAIR", "INSTALL", "UNINSTALL", "CALIBRATE",
}
NOT_SENT_WORDS = {"EXPLAIN", "DESC", "DESCRIBE", "TRACE"}
WRITE_WORDS = {"INSERT", "REPLACE", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP", "TRUNCATE", "RENAME",
               "ANALYZE"}
READ_WORDS = {"SELECT", "TABLE", "VALUES", "WITH"}
# Objects of CREATE / ALTER / DROP that are not table data of one script.
STATE_OBJECTS = {"USER", "ROLE", "RESOURCE", "PLACEMENT", "BINDING", "GLOBAL", "SESSION", "STATISTICS",
                 "INSTANCE"}
DB_OBJECTS = {"DATABASE", "SCHEMA"}

# Functions whose value is not a function of the statement: time, randomness, the session's
# own counters, the server's identity.
NONDET_FUNCS = {
    "SYSDATE", "UUID", "UUID_SHORT", "UUID_V4", "UUID_V7", "CONNECTION_ID", "LAST_INSERT_ID",
    "ROW_COUNT", "FOUND_ROWS", "SLEEP", "BENCHMARK", "TIDB_VERSION", "TIDB_CURRENT_TSO", "GET_LOCK",
    "RELEASE_LOCK", "RELEASE_ALL_LOCKS", "IS_FREE_LOCK", "IS_USED_LOCK", "NEXTVAL", "LASTVAL",
    "SETVAL", "NEXT", "TIDB_IS_DDL_OWNER", "MASTER_POS_WAIT", "RANDOM_BYTES",
    "CURRENT_RESOURCE_GROUP", "VERSION",
}
# The clock: deterministic once the script set `timestamp` on both sessions.
CLOCK_WORDS = {
    "NOW", "CURRENT_TIMESTAMP", "CURRENT_TIME", "CURRENT_DATE", "CURDATE", "CURTIME", "LOCALTIME",
    "LOCALTIMESTAMP", "UTC_TIMESTAMP", "UTC_DATE", "UTC_TIME",
}
# System variables whose value depends on the server, the previous statement or the clock.
NONDET_VARS = {
    "TIMESTAMP", "LAST_INSERT_ID", "IDENTITY", "INSERT_ID", "WARNING_COUNT", "ERROR_COUNT", "PORT",
    "HOSTNAME", "SOCKET", "SERVER_ID", "SERVER_UUID", "PID_FILE", "TIDB_CURRENT_TS",
    "LAST_PLAN_FROM_CACHE", "LAST_PLAN_FROM_BINDING", "TIDB_LAST_QUERY_INFO", "TIDB_LAST_TXN_INFO",
    "TIDB_LAST_DDL_INFO", "TIDB_LAST_PLAN_REPLAYER_TOKEN", "TIDB_CONFIG", "VERSION_COMMENT",
    "TIDB_SERVER_MEMORY_LIMIT", "DATADIR", "BASEDIR", "TMPDIR", "LOG_BIN", "TIDB_GENERAL_LOG",
    "TIDB_CURRENT_TS", "LAST_SQL_USE_ALLOC", "TIDB_LAST_TXN_START_TS", "VERSION",
}
# SHOW statements whose answer depends on the server, the previous statement or timing.
NONDET_SHOW = {
    "WARNINGS", "ERRORS", "PROCESSLIST", "FULL", "STATUS", "GLOBAL", "SESSION", "VARIABLES",
    "STATS_META", "STATS_HISTOGRAMS", "STATS_BUCKETS", "STATS_HEALTHY", "STATS_TOPN", "STATS_LOCKED",
    "STATS_EXTENDED", "ANALYZE", "DDL", "CONFIG", "MASTER", "BINARY", "BINLOG", "BACKUPS", "RESTORES",
    "IMPORT", "IMPORTS", "PLACEMENT", "OPEN", "PROFILES", "PROFILE", "COUNT", "SESSION_STATES",
    "ENGINE", "PUMP", "DRAINER", "TABLE", "REGIONS", "BUILTINS", "PLUGINS", "LOAD",
}
# Session settings that are transaction control.
TXN_VARS = {"AUTOCOMMIT", "TX_READ_ONLY", "TRANSACTION_READ_ONLY", "TX_ISOLATION",
            "TRANSACTION_ISOLATION", "TIDB_TXN_MODE", "TIDB_SNAPSHOT", "TX_ISOLATION_ONE_SHOT"}

# Words that are not names in a statement without a table: keywords, interval units, cast types.
KEYWORDS = set("""
SELECT DISTINCT DISTINCTROW ALL AS FROM DUAL WHERE GROUP BY ORDER HAVING LIMIT OFFSET ASC DESC UNION
EXCEPT INTERSECT WITH RECURSIVE VALUES ROW TABLE AND OR XOR NOT IS NULL TRUE FALSE UNKNOWN LIKE ILIKE
ESCAPE REGEXP RLIKE IN BETWEEN CASE WHEN THEN ELSE END EXISTS ANY SOME DIV MOD INTERVAL BINARY COLLATE
USING CHARSET CHARACTER SET OVER PARTITION ROWS RANGE UNBOUNDED PRECEDING FOLLOWING CURRENT WINDOW
LEADING TRAILING BOTH SEPARATOR MEMBER OF ARRAY SOUNDS ROLLUP DEFAULT HIGH_PRIORITY STRAIGHT_JOIN
SQL_SMALL_RESULT SQL_BIG_RESULT SQL_BUFFER_RESULT SQL_NO_CACHE SQL_CACHE SQL_CALC_FOUND_ROWS
SIGNED UNSIGNED INTEGER INT CHAR NCHAR VARCHAR DATE DATETIME TIME TIMESTAMP DECIMAL DEC NUMERIC DOUBLE
FLOAT REAL JSON YEAR PRECISION BIT BOOL BOOLEAN TINYINT SMALLINT MEDIUMINT BIGINT TEXT BLOB VECTOR
MICROSECOND SECOND MINUTE HOUR DAY WEEK MONTH QUARTER SECOND_MICROSECOND MINUTE_MICROSECOND
MINUTE_SECOND HOUR_MICROSECOND HOUR_SECOND HOUR_MINUTE DAY_MICROSECOND DAY_SECOND DAY_MINUTE DAY_HOUR
YEAR_MONTH SQL_TSI_SECOND SQL_TSI_MINUTE SQL_TSI_HOUR SQL_TSI_DAY SQL_TSI_WEEK SQL_TSI_MONTH
SQL_TSI_QUARTER SQL_TSI_YEAR NULLS FIRST LAST RESPECT IGNORE FOR NATURAL LANGUAGE MODE QUERY EXPANSION
UTF8 UTF8MB4 LATIN1 ASCII GBK GB18030 UTF16 UTF32 UCS2 NO_WRITE_TO_BINLOG TIES ONLY FETCH NEXT
""".split())


class Tok:
    """One token of a statement: a word (upper-cased in `up`), a punctuation character, a quoted
    run (`kind` "quote", with the quote character in `text[0]`), or a comment ("comment")."""

    __slots__ = ("kind", "text", "up", "group")

    def __init__(self, kind, text, group):
        self.kind, self.text, self.group = kind, text, group
        self.up = text.upper() if kind == "word" else text

    def __repr__(self):
        return f"Tok({self.kind}, {self.text!r})"


def is_word_byte(c):
    return c.isalnum() or c in "_@$" or ord(c) >= 0x80


def tokenize(sql):
    """Tokens of `sql` as tidb-ab's lexer sees them (tools/ab/src/sql.rs: quotes with backslash
    escapes and doubled quotes, `#` and `-- ` line comments, block comments), each with the id of
    the parenthesis group it is in (0: top level). Raises ValueError on an unterminated quote or
    block comment. Returns (tokens, ends_in_line_comment)."""
    toks, i, n = [], 0, len(sql)
    stack, next_group = [0], 1
    line_comment_at_end = False
    while i < n:
        c = sql[i]
        line_comment_at_end = False
        if c in "'\"`":
            j = i + 1
            while True:
                if j >= n:
                    raise ValueError("unterminated quote")
                if sql[j] == "\\" and c != "`":
                    j += 2
                    continue
                if sql[j] == c:
                    if j + 1 < n and sql[j + 1] == c:
                        j += 2
                        continue
                    break
                j += 1
            toks.append(Tok("quote", sql[i:j + 1], stack[-1]))
            i = j + 1
        elif c == "#" or (c == "-" and sql[i + 1:i + 2] == "-" and (i + 2 >= n or sql[i + 2].isspace())):
            j = sql.find("\n", i)
            j = n if j < 0 else j
            toks.append(Tok("comment", sql[i:j], stack[-1]))
            line_comment_at_end = j == n
            i = j
        elif c == "/" and sql[i + 1:i + 2] == "*":
            j = sql.find("*/", i + 2)
            if j < 0:
                raise ValueError("unterminated comment")
            toks.append(Tok("comment", sql[i:j + 2], stack[-1]))
            i = j + 2
        elif c == "(":
            toks.append(Tok("punct", c, stack[-1]))
            stack.append(next_group)
            next_group += 1
            i += 1
        elif c == ")":
            if len(stack) > 1:
                stack.pop()
            toks.append(Tok("punct", c, stack[-1]))
            i += 1
        elif is_word_byte(c):
            j = i
            while j < n and (is_word_byte(sql[j]) or sql[j] == "."):
                j += 1
            toks.append(Tok("word", sql[i:j], stack[-1]))
            i = j
        elif c.isspace():
            i += 1
        else:
            toks.append(Tok("punct", c, stack[-1]))
            i += 1
    return toks, line_comment_at_end


def code(toks):
    """The tokens without comments."""
    return [t for t in toks if t.kind != "comment"]


def words(toks):
    return [t.up for t in toks if t.kind == "word"]


def has_seq(ws, seq):
    return any(ws[i:i + len(seq)] == seq for i in range(len(ws) - len(seq) + 1))


def var_name(word):
    """The system variable a word names (`@@session.x` -> X), or None (a user variable or a plain word)."""
    if not word.startswith("@@"):
        return None
    name = word[2:]
    for scope in ("SESSION.", "LOCAL.", "GLOBAL.", "INSTANCE."):
        if name.startswith(scope):
            return name[len(scope):]
    return name


def is_literal_word(toks, i):
    """A number, a hex / bit / national literal prefix (`x'..'`), or a charset introducer
    (`_utf8mb4'..'`) at token i."""
    w = toks[i].text
    nxt = toks[i + 1] if i + 1 < len(toks) else None
    if w[0].isdigit():
        return True
    if nxt is not None and nxt.kind == "quote" and nxt.text[0] == "'":
        if w.upper() in ("X", "B", "N") or w.startswith("_"):
            return True
    return False


def set_assignments(toks):
    """The targets of a SET statement's assignments, upper-cased: system variables as their
    bare name, user variables with their `@`; [] for SET forms without assignments."""
    t = code(toks)[1:]
    out, cur, depth = [], [], 0
    for x in t + [Tok("punct", ",", 0)]:
        if x.kind == "punct" and x.text == "(":
            depth += 1
        elif x.kind == "punct" and x.text == ")":
            depth -= 1
        if x.kind == "punct" and x.text == "," and depth == 0:
            if cur:
                out.append(cur)
            cur = []
        else:
            cur.append(x)
    targets = []
    for a in out:
        lhs = []
        for x in a:
            if x.kind == "punct" and x.text in ("=", ":"):
                break
            lhs.append(x)
        ws = [x.up for x in lhs if x.kind == "word"]
        if not ws:
            continue
        if ws[0] in ("SESSION", "LOCAL", "GLOBAL", "PERSIST", "PERSIST_ONLY", "INSTANCE") and len(ws) > 1:
            scope, ws = ws[0], ws[1:]
            if scope not in ("SESSION", "LOCAL"):
                targets.append("@@" + scope + "." + ws[0])
                continue
        w = ws[0]
        if w.startswith("@@"):
            name = w[2:]
            if name.startswith(("GLOBAL.", "PERSIST.", "PERSIST_ONLY.", "INSTANCE.")):
                targets.append(w)
                continue
            targets.append(var_name(w))
        else:
            targets.append(w)
    return targets


class Context:
    """What a table script set so far (both sessions): a fixed clock, fixed random seeds, the
    session variables to reset at its end."""

    def __init__(self):
        self.clock = False
        self.seeds = False
        self.reset = OrderedDict()


def nondeterministic(toks, ctx):
    t = code(toks)
    for i, x in enumerate(t):
        if x.kind != "word":
            continue
        call = i + 1 < len(t) and t[i + 1].kind == "punct" and t[i + 1].text == "("
        empty_call = call and i + 2 < len(t) and t[i + 2].kind == "punct" and t[i + 2].text == ")"
        after_dot = i > 0 and t[i - 1].kind == "punct" and t[i - 1].text == "."
        if after_dot:
            continue
        w = x.up
        if w in NONDET_FUNCS and call:
            # LAST_INSERT_ID(expr) returns expr (and sets it on both sides); without an argument
            # it reads what the setup wrote on A only.
            if not (w == "LAST_INSERT_ID" and not empty_call):
                return True
        if w == "RAND" and empty_call and not (ctx and ctx.seeds):
            return True
        if w == "UNIX_TIMESTAMP" and empty_call and not (ctx and ctx.clock):
            return True
        if w in CLOCK_WORDS and (call or w.startswith(("CURRENT_", "LOCAL", "UTC_"))):
            if not (ctx and ctx.clock):
                return True
        v = var_name(w)
        if v and v.split(".")[-1] in NONDET_VARS and not (v == "TIMESTAMP" and ctx and ctx.clock):
            return True
    return False


def table_refs(toks):
    """True when a table-less statement would refer to a table: TABLE t, a FROM clause naming
    anything but DUAL, a derived table or a CTE, or a JOIN."""
    t = code(toks)
    ws = [x.up for x in t if x.kind == "word"]
    if ws and ws[0] == "TABLE":
        return True
    ctes = set()
    if ws and ws[0] == "WITH":
        # WITH [RECURSIVE] name [(cols)] AS (...), name ...: names are the words before AS at the top
        # level, after WITH / RECURSIVE or a top-level comma.
        expect = True
        for k, x in enumerate(t[1:], 1):
            if x.group != 0:
                continue
            if x.kind == "word" and x.up == "RECURSIVE":
                continue
            if expect and x.kind == "word":
                ctes.add(x.up)
                expect = False
            elif x.kind == "punct" and x.text == ",":
                expect = True
            elif x.kind == "word" and x.up in READ_WORDS - {"WITH"}:
                break
    # Groups that hold a SELECT before the FROM: a FROM there is a clause, not EXTRACT(.. FROM ..).
    select_groups = set()
    for i, x in enumerate(t):
        if x.kind == "word" and x.up == "SELECT":
            select_groups.add(x.group)
        if x.kind == "word" and x.up in ("FROM", "JOIN") and x.group in select_groups:
            nxt = t[i + 1] if i + 1 < len(t) else None
            if nxt is None:
                return True
            if nxt.kind == "punct" and nxt.text == "(":
                continue
            if nxt.kind == "word" and (nxt.up == "DUAL" or nxt.up in ctes):
                continue
            return True
    return False


def column_refs(toks):
    """True when a table-less statement names something that is not a keyword, a function, a
    literal, an alias it defines, a CTE or a window it defines: a column or table name that
    cannot resolve on an empty database. Conservative: an unknown keyword counts as a name."""
    t = code(toks)
    defined = set()
    for i, x in enumerate(t):
        if x.kind == "word" and i > 0 and t[i - 1].kind == "word" and t[i - 1].up in ("AS", "WINDOW", "OVER"):
            defined.add(x.up)
        if x.kind == "word" and t[0].up == "WITH" and x.group == 0 and i + 1 < len(t) and t[i + 1].up == "AS":
            defined.add(x.up)
    for i, x in enumerate(t):
        if x.kind != "word":
            continue
        w = x.up
        prev = t[i - 1].up if i > 0 and t[i - 1].kind == "word" else None
        if prev in ("COLLATE", "USING", "CHARSET", "SET", "AS"):
            continue
        if w.startswith("@") or is_literal_word(t, i) or w in KEYWORDS or w in defined:
            continue
        if i + 1 < len(t) and t[i + 1].kind == "punct" and t[i + 1].text == "(":
            continue  # a function call
        return True
    return False


def classify(toks, table_script, ctx, parser_only=False):
    """(section, reason): section "setup" / "test" for a statement that stays, else the drop reason.
    `table_script`: the statement comes from a table/*.txt script (writes become setup);
    `parser_only`: from a parser-only input, where a SHOW that names anything names a table."""
    t = code(toks)
    ws = words(t)
    if not ws:
        return None, R_UNTERMINATED
    first = ws[0]
    second = ws[1] if len(ws) > 1 else ""
    if first in READ_WORDS:
        for bad in (["FOR", "UPDATE"], ["FOR", "SHARE"], ["LOCK", "IN", "SHARE", "MODE"],
                    ["INTO", "OUTFILE"], ["INTO", "DUMPFILE"]):
            if has_seq(ws, bad):
                return None, R_LOCKING
        if first == "WITH" and any(x.kind == "word" and x.group == 0 and x.up in ("UPDATE", "DELETE", "INSERT")
                                   for x in t):
            return (("setup", None) if table_script else (None, R_WRITE))
        if "INTO" in ws and first == "SELECT":
            # SELECT ... INTO @var writes a session variable on both sides; keep as setup in a script.
            return (("setup", None) if table_script else (None, R_WRITE))
        if nondeterministic(toks, ctx):
            return None, R_NONDET
        return "test", None
    if first == "SHOW":
        if second in NONDET_SHOW and not (second == "FULL" and ws[2:3] != ["PROCESSLIST"]):
            return None, R_NONDET
        if parser_only and len(ws) > 2:
            return None, R_TABLES
        return "test", None
    if first in TXN_WORDS:
        return None, R_TXN
    if first == "USE":
        return None, R_USE_DB
    if first in NOT_SENT_WORDS:
        return None, R_NOT_SENT
    if first == "SET":
        if second in ("NAMES", "CHARSET") or ws[1:3] == ["CHARACTER", "SET"]:
            return None, R_CHARSET
        if second in ("PASSWORD", "ROLE", "DEFAULT", "RESOURCE", "CONFIG", "BINDING"):
            return None, R_STATE
        if second == "TRANSACTION" or ws[1:3] in (["SESSION", "TRANSACTION"], ["LOCAL", "TRANSACTION"]):
            return None, R_TXN
        if second == "GLOBAL" and ws[2:3] == ["TRANSACTION"]:
            return None, R_GLOBAL
        targets = set_assignments(toks)
        if any(x.startswith("@@") or x in ("GLOBAL", "PERSIST", "PERSIST_ONLY", "INSTANCE") for x in targets) \
                or second in ("GLOBAL", "PERSIST", "PERSIST_ONLY", "INSTANCE"):
            return None, R_GLOBAL
        if any(x in TXN_VARS for x in targets):
            return None, R_TXN
        if not table_script:
            return None, R_WRITE
        return "setup", None
    if first in WRITE_WORDS:
        if not table_script:
            return None, R_WRITE
        if first in ("CREATE", "ALTER", "DROP"):
            obj = [w for w in ws[1:4] if w not in ("OR", "REPLACE", "IF", "NOT", "EXISTS", "DEFINER",
                                                    "ALGORITHM", "SQL", "SECURITY")]
            if second in ("TEMPORARY", "GLOBAL", "LOCAL") and "TABLE" in ws[1:4] or "TEMPORARY" in ws[1:3]:
                return None, R_TEMP
            if obj and obj[0] in DB_OBJECTS:
                return None, R_USE_DB
            if obj and obj[0] in STATE_OBJECTS:
                return None, R_STATE
            if has_seq(ws, ["TIFLASH", "REPLICA"]):
                return None, R_STATE
        if first == "ANALYZE" and second != "TABLE":
            return None, R_STATE
        return "setup", None
    if first in STATE_WORDS:
        return None, R_STATE
    return None, (R_STATE if table_script else R_WRITE)


def read_lines(path):
    """(line number, statement text) of one corpus file: one statement per line, `#` lines are
    comments, a trailing `;` is dropped."""
    out = []
    with open(path, encoding="utf-8") as f:
        for n, line in enumerate(f, 1):
            s = line.strip()
            if not s or s.startswith("#"):
                continue
            while s.endswith(";"):
                s = s[:-1].rstrip()
            if s:
                out.append((n, s))
    return out


def load_excluded(path):
    """{(source, statement): category} from excluded.tsv (`category<TAB>source<TAB>statement`,
    `#` comments); source `*` matches every file."""
    out = OrderedDict()
    if not path or not os.path.exists(path):
        return out
    with open(path, encoding="utf-8") as f:
        for n, line in enumerate(f, 1):
            line = line.rstrip("\n")
            if not line.strip() or line.startswith("#"):
                continue
            cells = line.split("\t", 2)
            if len(cells) != 3 or not all(c.strip() for c in cells):
                raise SystemExit(f"{path}:{n}: expected category<TAB>source<TAB>statement")
            out[(cells[1].strip(), cells[2].strip())] = cells[0].strip()
    return out


def source_commit(corpus):
    """The source commit SHA recorded in the corpus's NOTICE.md."""
    with open(os.path.join(corpus, "NOTICE.md"), encoding="utf-8") as f:
        m = re.search(r"commit `([0-9a-f]{40})`", f.read())
    if not m:
        raise SystemExit(f"{corpus}/NOTICE.md: no source commit (commit `<40 hex digits>`)")
    return m.group(1)


def db_name(stem):
    name = "ab_imported_" + re.sub(r"[^a-z0-9_]", "_", stem.lower())
    return name[:64]


def emit(stmt, toks_end_in_comment):
    """A statement with its terminator (on its own line after a trailing line comment)."""
    return stmt + ("\n;" if toks_end_in_comment else ";")


class Importer:
    def __init__(self, corpus, excluded):
        self.corpus = corpus
        self.excluded = excluded
        self.used_excluded = set()
        self.dropped = {w: Counter() for w in WORKLOADS}
        self.kept = Counter()

    def drop(self, workload, reason):
        self.dropped[workload][reason] += 1

    def excluded_category(self, rel, stmt):
        for key in ((rel, stmt), ("*", stmt)):
            if key in self.excluded:
                self.used_excluded.add(key)
                return self.excluded[key]
        return None

    def files(self, sub):
        d = os.path.join(self.corpus, sub)
        return sorted(f for f in os.listdir(d) if f.endswith(".txt") and "golden" not in f)

    def query_like(self, workload, rel, template, lines, seen, out, parser_only, expr=False):
        block = []
        for _, raw in lines:
            stmt = f"SELECT {raw}" if expr else raw
            cat = self.excluded_category(rel, raw)
            if cat:
                self.drop(workload, R_EXCLUDED.format(cat))
                continue
            try:
                toks, end_comment = tokenize(stmt)
            except ValueError:
                self.drop(workload, R_UNTERMINATED)
                continue
            if any(x.kind == "punct" and x.text == ";" for x in toks):
                self.drop(workload, R_MULTI)
                continue
            section, reason = classify(toks, False, None, parser_only)
            if section is None:
                self.drop(workload, reason)
                continue
            if table_refs(toks):
                self.drop(workload, R_TABLES)
                continue
            if any(x.kind == "punct" and x.text == "?" for x in code(toks)):
                self.drop(workload, R_PARAM)
                continue
            if parser_only and words(code(toks))[0] != "SHOW" and column_refs(toks):
                self.drop(workload, R_COLUMNS)
                continue
            if stmt in seen:
                self.drop(workload, R_DUPLICATE)
                continue
            seen.add(stmt)
            block.append(emit(stmt, end_comment))
        if block:
            out.append("")
            out.append(f"# {rel}")
            out.append(f"-- ab:template {template}")
            out.extend(block)
            self.kept[workload] += len(block)

    def expr(self):
        out, seen = [], set()
        for f in self.files("expr"):
            rel = f"expr/{f}"
            self.query_like("expr", rel, f"expr/{f[:-4]}", read_lines(os.path.join(self.corpus, rel)), seen,
                            out, parser_only=False, expr=True)
        return out

    def query(self):
        out, seen = [], set()
        sources = [(f"query/{f}", False) for f in self.files("query")]
        sources.append(("query_statements.txt", False))
        sources += [(f"parser/{f}", True) for f in self.files("parser")]
        sources += [("statements.txt", True), ("real_statements.txt", True)]
        for rel, parser_only in sources:
            path = os.path.join(self.corpus, rel)
            if not os.path.exists(path):
                raise SystemExit(f"{path}: missing from the corpus")
            self.query_like("query", rel, rel[:-4], read_lines(path), seen, out, parser_only)
        return out

    def table(self):
        out = []
        for f in self.files("table"):
            rel = f"table/{f}"
            stem = f[:-4]
            db = db_name(stem)
            ctx = Context()
            body, section, n_test = [], None, 0

            def put(sec, text):
                nonlocal section
                if sec != section:
                    body.append(f"-- ab:{sec}")
                    section = sec
                body.append(text)

            for _, stmt in read_lines(os.path.join(self.corpus, rel)):
                cat = self.excluded_category(rel, stmt)
                if cat:
                    self.drop("table", R_EXCLUDED.format(cat))
                    continue
                try:
                    toks, end_comment = tokenize(stmt)
                except ValueError:
                    self.drop("table", R_UNTERMINATED)
                    continue
                if any(x.kind == "punct" and x.text == ";" for x in toks):
                    self.drop("table", R_MULTI)
                    continue
                sec, reason = classify(toks, True, ctx)
                if sec is None:
                    self.drop("table", reason)
                    continue
                if words(code(toks))[0] == "SET":
                    for v in set_assignments(toks):
                        if v.startswith("@"):
                            continue
                        ctx.reset[v] = True
                        if v == "TIMESTAMP":
                            ctx.clock = True
                        if v in ("RAND_SEED1", "RAND_SEED2"):
                            ctx.seeds = True
                if sec == "test":
                    n_test += 1
                put(sec, emit(stmt, end_comment))
            if not n_test:
                # Nothing to compare: the script is left out whole (its setup would only cost time).
                self.drop("table", "table script without a read left to compare (whole script)")
                continue
            out.append("")
            out.append(f"# {rel}")
            out.append(f"-- ab:template table/{stem}")
            out.append("-- ab:setup")
            out.append(f"DROP DATABASE IF EXISTS {db};")
            out.append(f"CREATE DATABASE {db};")
            out.append(f"USE {db};")
            if body and body[0] == "-- ab:setup":
                body = body[1:]
            out.extend(body)
            if ctx.reset:
                if section_of(out) != "setup":
                    out.append("-- ab:setup")
                for v in ctx.reset:
                    out.append(f"SET SESSION {v.lower()} = DEFAULT;")
            self.kept["table"] += n_test
        return out


def section_of(lines):
    for line in reversed(lines):
        if line in ("-- ab:setup", "-- ab:test"):
            return line[6:]
    return "test"


DESCRIPTIONS = {
    "expr": [
        "Scalar expressions of expr/*.txt, each compared as `SELECT <expr>` (no table).",
    ],
    "query": [
        "Table-less SELECTs of query/*.txt and query_statements.txt, then the statements of the",
        "parser-only inputs (parser/*.txt, statements.txt, real_statements.txt) that run on an empty",
        "database (read-only, no table or column reference).",
    ],
    "table": [
        "The scripts of table/*.txt in order, each in a fresh database: DDL, DML and session SETs",
        "in setup sections (A only; SET also on B), reads in test sections (compared). Session",
        "variables a script set are reset at its end.",
    ],
}


def render(workload, commit, body):
    head = [
        f"# Generated by {SCRIPT} from {CORPUS_REL} (#1006); do not edit:",
        "# change the importer or excluded.tsv and run it again.",
        f"# Source: ngaut/tidb, branch hparser-integration, commit {commit}, rust/difftests/corpus/.",
        "# The statements are derived from that corpus, licensed under the Apache License 2.0",
        f"# (see {CORPUS_REL}/NOTICE.md).",
    ]
    head += ["# " + line for line in DESCRIPTIONS[workload]]
    if workload == "table":
        lines = head + body
    else:
        lines = head + ["-- ab:test"] + body
    return "\n".join(lines) + "\n"


def generate(corpus, excluded):
    """({workload: file text}, importer) for the corpus at `corpus`."""
    commit = source_commit(corpus)
    imp = Importer(corpus, excluded)
    texts = {
        "expr": render("expr", commit, imp.expr()),
        "query": render("query", commit, imp.query()),
        "table": render("table", commit, imp.table()),
    }
    return texts, imp


def report(imp, out=None):
    out = out or sys.stdout
    for w in WORKLOADS:
        total = sum(imp.dropped[w].values())
        print(f"{w}.sql: {imp.kept[w]} statements compared, {total} dropped", file=out)
        for reason, n in sorted(imp.dropped[w].items(), key=lambda kv: (-kv[1], kv[0])):
            print(f"  {n:6d}  {reason}", file=out)
    unused = [k for k in imp.excluded if k not in imp.used_excluded]
    for src, stmt in unused:
        print(f"warning: excluded.tsv entry not found in the corpus: {src}\t{stmt}", file=out)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--corpus", default=CORPUS, help="the vendored corpus directory")
    ap.add_argument("--out", default=HERE, help="where to write expr.sql, query.sql, table.sql")
    ap.add_argument("--excluded", default=EXCLUDED, help="statements to drop (category, source, statement)")
    ap.add_argument("--check", action="store_true", help="compare with the files in --out, write nothing")
    args = ap.parse_args(argv)
    texts, imp = generate(args.corpus, load_excluded(args.excluded))
    report(imp)
    stale = []
    for w, text in texts.items():
        path = os.path.join(args.out, f"{w}.sql")
        if args.check:
            try:
                with open(path, encoding="utf-8") as f:
                    if f.read() != text:
                        stale.append(path)
            except FileNotFoundError:
                stale.append(path)
        else:
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
    if stale:
        print("out of date (run the importer again): " + ", ".join(stale), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
