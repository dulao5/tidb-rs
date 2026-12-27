#!/usr/bin/env python3
"""Random read-only queries for tidb-ab (README.md).

    gen.py setup                          # database randq: four small tables and a view
    gen.py queries <seed> <count> [--vars]

The same seed gives the same statements.
"""

import argparse
import os
import random

COLS = {  # name -> (family, DDL)
    "id": ("int", "int not null"),
    "ti": ("int", "tinyint"),
    "i": ("int", "int"),
    "bu": ("int", "bigint unsigned"),
    "b": ("int", "bigint"),
    "de": ("dec", "decimal(12,4)"),
    "dl": ("dec", "decimal(40,20)"),
    "f": ("real", "float"),
    "d": ("real", "double"),
    "vc": ("str", "varchar(40)"),
    "vci": ("str", "varchar(40) collate utf8mb4_general_ci"),
    "vu": ("str", "varchar(40) collate utf8mb4_unicode_ci"),
    "ch": ("str", "char(12)"),
    "vb": ("bin", "varbinary(20)"),
    "tx": ("str", "text"),
    "dt": ("dtime", "datetime"),
    "dt6": ("dtime", "datetime(6)"),
    "da": ("date", "date"),
    "ts": ("dtime", "timestamp null"),
    "tm": ("dur", "time(3)"),
    "y": ("int", "year"),
    "js": ("json", "json"),
    "en": ("str", "enum('a','B','c','')"),
    "se": ("str", "set('x','y','z')"),
    "bt": ("int", "bit(10)"),
}
NAMES = [c for c in COLS if c != "id"]
TABLES = {
    "t0": "primary key(id), key(i), key(vc), key ide(de,i), key(dt)",
    "t1": "primary key(id) nonclustered, key(vci), unique key ub(b,id), key(da,ti), key pre(vu(3)), key(tm)",
    "t2": "primary key(vc,id) clustered, key(bu), key(d), key(en,se)",
    "t3": "primary key(id), key(i,ti), key ex((lower(vci))), key(ts), key(y)",
}
PART = {
    "t3": " partition by range(id) (partition p0 values less than (20), partition p1 values less than (45), partition p2 values less than maxvalue)"
}

STR = [
    "",
    " ",
    "a",
    "A",
    "a ",
    "abc",
    "ABC",
    "Abc",
    "b",
    "ß",
    "ss",
    "é",
    "e",
    "中文",
    "日本語",
    "😀",
    "1",
    "1.5",
    "-3",
    "1e3",
    "12abc",
    " 7",
    "0x1F",
    "%",
    "_",
    "a_b",
    "a%b",
    "\\",
    "2024-02-29",
    "2023-02-29",
    "2024-01-01 10:11:12",
    "12:34:56",
    "null",
    "[1,2]",
    '{"a":1}',
    "x,y",
    "Straße",
    "aaaaaaaaaaaa",
]
INT = [
    0,
    1,
    -1,
    2,
    3,
    5,
    7,
    10,
    12,
    100,
    127,
    -128,
    255,
    1000,
    20240229,
    2147483647,
    -2147483648,
    9223372036854775807,
    -9223372036854775808,
    18446744073709551615,
]
DEC = [
    "0.0",
    "0.1",
    "-0.5",
    "1.5",
    "2.5",
    "-2.5",
    "0.0001",
    "99999999.9999",
    "1.0000",
    "123456.789",
    "-7.77",
    "3.14159265358979",
    "12345678901234567890.12345",
]
REAL = ["0e0", "1e0", "-1.5e0", "2.5e0", "1e10", "1e-5", "3.3e0", "1e100", "-7e3", "0.1e0"]
DATE = [
    "2024-02-29",
    "1999-12-31",
    "2000-01-01",
    "2024-01-31",
    "1970-01-01",
    "9999-12-31",
    "1000-01-01",
    "2023-03-26",
]
TIME = ["00:00:00", "23:59:59", "12:34:56", "08:00:00.5", "01:02:03.123456", "10:59:59.999999"]
DUR = ["00:00:00", "-00:00:01", "12:34:56.789", "838:59:59", "-838:59:59", "25:00:00", "10:11:12"]
LIKE = ["a%", "%b%", "_", "A%", "%", "a\\_%", "ß%"]
JSON = [
    '{"a": 1, "b": [1, 2.5, "x"]}',
    "[1, 2, 3]",
    '"str"',
    "1",
    "1.5",
    "null",
    "true",
    "{}",
    "[]",
    '{"a": {"b": null}}',
    '[[1],{"k":"v"}]',
    '"1"',
    "18446744073709551615",
]


def q(s):
    """A string literal."""
    return "'" + s.replace("\\", "\\\\").replace("'", "''") + "'"


def value(r, c):
    """A random literal for column `c` of a table row."""
    fam = COLS[c][0]
    if c != "id" and r.random() < 0.15:
        return "null"
    if c == "ti":
        return str(r.choice([0, 1, -1, 2, 3, 5, 127, -128]))
    if c == "i":
        return str(r.choice([0, 1, -1, 2, 3, 5, 7, 10, 100, 2147483647, -2147483648]))
    if c == "b":
        return str(r.choice([0, 1, -1, 2, 3, 5, 7, 10, 9223372036854775807, -9223372036854775808]))
    if c == "bu":
        return str(r.choice([0, 1, 2, 3, 5, 7, 9223372036854775808, 18446744073709551615]))
    if c == "y":
        return str(r.choice([1999, 2000, 2024, 1901, 2155, 0]))
    if c == "bt":
        return str(r.choice([0, 1, 2, 97, 1023]))
    if c == "de":
        return r.choice([x for x in DEC if len(x) < 14])
    if c == "dl":
        return r.choice(DEC[:-1])
    if c == "f":
        return r.choice([x for x in REAL if "100" not in x])
    if c == "d":
        return r.choice(REAL)
    if c == "en":
        return q(r.choice(["a", "B", "c", ""]))
    if c == "se":
        return q(r.choice(["", "x", "x,y", "z", "x,y,z"]))
    if c == "vb":
        return r.choice(["''", "'a'", "'A'", "x'00ff'", "'a\\0'", "'abc'"])
    if c == "js":
        return q(r.choice(JSON))
    if fam == "str":
        return q(r.choice([s for s in STR if len(s) <= 12]))
    if c == "da":
        return q(r.choice(DATE))
    if c == "tm":
        return q(r.choice(DUR))
    if c == "ts":
        return q(
            r.choice(["2024-02-29", "1999-12-31", "2000-01-01", "2024-01-31", "2023-03-26"])
            + " "
            + r.choice(TIME)
        )
    return q(r.choice(DATE[:5] + DATE[6:]) + " " + r.choice(TIME))


def setup():
    """Print the statements that create database randq; the data is the same every time."""
    r = random.Random(7)
    print("drop database if exists randq; create database randq; use randq;")
    print("set time_zone='+00:00';")
    for t, keys in TABLES.items():
        cols = ", ".join(
            f"{c} {'varchar(40) not null' if (t=='t2' and c=='vc') else COLS[c][1]}" for c in COLS
        )
        print(f"create table {t} ({cols}, {keys}){PART.get(t,'')};")
        rows = []
        for i in range(1, {"t0": 70, "t1": 50, "t2": 60, "t3": 80}[t] + 1):
            v = [str(i)]
            for c in NAMES:
                x = value(r, c)
                while t == "t2" and c == "vc" and x == "null":
                    x = value(r, c)
                v.append(x)
            rows.append("(" + ",".join(v) + ")")
        print(f"insert into {t} values\n" + ",\n".join(rows) + ";")
    print("create view v0 as select id, i, vci, de, dt from t0 where i is not null;")
    print("analyze table t0,t1,t2,t3 all columns;")


def load_functions():
    """functions.txt as {result family: [(template, argument families)]}."""
    functions = {}
    with open(
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "functions.txt"), encoding="utf-8"
    ) as f:
        for line in f:
            if line.startswith("#"):
                continue
            family, _, rest = line.rstrip("\n").partition("|")
            template, _, args = rest.rpartition("|")
            functions.setdefault(family, []).append((template, args.split()))
    return functions


FUN = load_functions()

VARS = {
    "tidb_enable_vectorized_expression": ["off"],
    "tidb_max_chunk_size": [32, 64],
    "tidb_init_chunk_size": [1, 32],
    "tidb_enable_parallel_apply": ["on"],
    "tidb_opt_agg_push_down": ["on"],
    "tidb_opt_distinct_agg_push_down": ["on"],
    "tidb_enable_index_merge": ["off"],
    "tidb_enable_outer_join_reorder": ["off"],
    "tidb_hash_join_version": ["'legacy'", "'optimized'"],
    "tidb_opt_insubq_to_join_and_agg": ["off"],
    "tidb_enable_inl_join_inner_multi_pattern": ["on"],
    "tidb_opt_derive_topn": ["on"],
    "tidb_enable_null_aware_anti_join": ["off"],
    "tidb_opt_projection_push_down": ["on", "off"],
    "tidb_hashagg_final_concurrency": [1],
    "tidb_hashagg_partial_concurrency": [1],
    "tidb_opt_fix_control": ["'44855:on'", "'52869:on'", "'44262:on'"],
    "tidb_cost_model_version": [1],
    "tidb_window_concurrency": [1],
    "tidb_enable_pipelined_window_function": ["off"],
    "sql_mode": ["''", "'ANSI_QUOTES,PIPES_AS_CONCAT'", "'NO_UNSIGNED_SUBTRACTION'"],
    "tidb_isolation_read_engines": ["'tikv,tidb'"],
    "div_precision_increment": [0, 10],
    "tidb_enable_strict_double_type_check": ["off"],
    "tidb_opt_enable_late_materialization": ["off"],
    "tidb_executor_concurrency": [1, 2],
}


class Generator:
    """One seeded stream of statements."""

    def __init__(self, seed):
        self.r = random.Random(seed)
        self.n = 0

    def lit(self, f):
        """A literal of family `f`."""
        r = self.r
        if r.random() < 0.06:
            return "null"
        if f == "sint":
            return str(r.choice([0, 1, -1, 2, 3, 4, 5, 8, 10]))
        if f == "int":
            return str(r.choice(INT))
        if f == "bool":
            return r.choice(["0", "1", "true", "false"])
        if f == "dec":
            return r.choice(DEC)
        if f == "real":
            return r.choice(REAL)
        if f == "str":
            return q(r.choice(STR))
        if f == "bin":
            return r.choice(["x'00ff'", "'a'", "b'1100001'", "0x4142"])
        if f == "date":
            return f"date '{r.choice(DATE)}'"
        if f == "dtime":
            return f"timestamp '{r.choice(DATE)} {r.choice(TIME)}'"
        if f == "dur":
            return f"cast('{r.choice(DUR)}' as time(3))"
        if f == "json":
            return f"cast({q(r.choice(JSON))} as json)"

    def fam(self, f):
        """The family of `f`: any, num and time stand for a random one."""
        r = self.r
        if f == "any":
            return r.choice(
                ["int", "int", "dec", "real", "str", "str", "dtime", "date", "dur", "json", "bin"]
            )
        if f == "num":
            return r.choice(["int", "int", "dec", "real"])
        if f == "time":
            return r.choice(["dtime", "dtime", "date"])
        return f

    def expr(self, f, d, sc):
        """An expression of family `f` with at most `d` levels of functions over the columns `sc`."""
        r = self.r
        f = self.fam(f)
        if d <= 0 or r.random() < 0.25 or f == "sint":
            c = [x for x in sc if x[1] == ("int" if f in ("sint", "bool") else f)]
            if f == "sint":
                c = [x for x in c if x[0].split(".")[-1] in ("ti",)]
            if c and r.random() < 0.8:
                return r.choice(c)[0]
            return self.lit(f)
        pool = FUN.get(f, []) + FUN["same"] * (f != "bool")
        if f in ("int", "dec", "real"):
            pool = pool + FUN["num"]
        tpl, args = r.choice(pool)
        return tpl.format(
            *[
                self.expr(
                    f if a in ("same",) or (a == "num" and tpl in [x[0] for x in FUN["num"]]) else a,
                    d - 1,
                    sc,
                )
                for a in args
            ]
        )

    def pred(self, sc, d=2):
        """A condition; half of them have a form that an index can serve."""
        r = self.r
        x = r.random()
        if x < 0.45:  # index-friendly
            c, f = r.choice(sc)
            if f == "json":
                return self.expr("bool", d, sc)
            op = r.choice(["=", "<", ">", "<=", ">=", "!=", "<=>", "in", "between", "null", "like"])
            lf = f if r.random() < 0.75 else "any"

            def L():
                return self.lit(self.fam(lf))

            if op == "in":
                return f"{c} in ({L()}, {L()}, {L()})"
            if op == "between":
                return f"{c} between {L()} and {L()}"
            if op == "null":
                return f"{c} is {r.choice(['','not '])}null"
            if op == "like":
                return f"{c} like {q(r.choice(LIKE))}"
            return f"{c} {op} {L()}"
        if x < 0.6:
            return f"({self.pred(sc,d-1)} {r.choice(['and','or'])} {self.pred(sc,d-1)})"
        return self.expr("bool", d, sc)

    def scope(self, t, a):
        """The columns of table `t` with alias `a`: [(name, family)]."""
        return [(f"{a}.{c}", COLS[c][0]) for c in COLS]

    def subq(self, sc):
        """A condition with a subquery, correlated in half of the cases."""
        r = self.r
        self.n += 1
        a = f"s{self.n}"
        t = r.choice(list(TABLES))
        inner = self.scope(t, a)
        c, f = r.choice([x for x in sc if x[1] not in ("json",)])
        ic = r.choice([x for x in inner if x[1] == f] or inner)[0]
        corr = ""
        if r.random() < 0.5:
            oc, of = r.choice([x for x in sc if x[1] in ("int", "str", "dec")])
            corr = f" and {r.choice([x for x in inner if x[1]==of])[0]} {r.choice(['=','=','<','<=>'])} {oc}"
        w = f"where {self.pred(inner,1)}{corr}"
        k = r.randrange(6)
        if k == 0:
            return f"{c} in (select {ic} from {t} {a} {w})"
        if k == 1:
            return f"{c} not in (select {ic} from {t} {a} {w})"
        if k == 2:
            return f"exists (select 1 from {t} {a} {w})"
        if k == 3:
            return f"not exists (select 1 from {t} {a} {w})"
        if k == 4:
            return f"{c} {r.choice(['=','<','>'])} (select {r.choice(['max','min','count'])}({ic}) from {t} {a} {w})"
        return f"{c} {r.choice(['=','<','>=','!='])} {r.choice(['any','all'])} (select {ic} from {t} {a} {w})"

    def source(self):
        """One to three joined tables: (FROM text, columns, aliases)."""
        r = self.r
        n = r.choice([1, 1, 1, 2, 2, 3])
        sc = []
        out = ""
        al = []
        for k in range(n):
            t = r.choice(list(TABLES))
            a = f"a{k}"
            new = self.scope(t, a)
            al.append(a)
            if k == 0:
                out = f"{t} {a}"
            else:
                j = r.choice(["join", "join", "left join", "right join"])
                f = r.choice(["int", "int", "str", "dec", "dtime", "date", "dur", "bin", "real"])
                on = f"{r.choice([x for x in sc if x[1]==f])[0]} {r.choice(['=']*6+['<=>','<'])} {r.choice([x for x in new if x[1]==f])[0]}"
                if r.random() < 0.4:
                    on += f" and {self.pred(new if r.random()<.5 else sc+new,1)}"
                out += f" {j} {t} {a} on {on}"
            sc = sc + new
        return out, sc, al

    def hint(self, al):
        """An optimizer hint, or nothing."""
        r = self.r
        if r.random() < 0.5:
            return ""
        h = [r.choice(["hash_agg()", "stream_agg()", "agg_to_cop()"])]
        if len(al) > 1:
            h = [
                r.choice(
                    [
                        "hash_join",
                        "merge_join",
                        "inl_join",
                        "inl_hash_join",
                        "hash_join_build",
                        "no_hash_join",
                        "inl_merge_join",
                        "leading",
                    ]
                )
                + f"({', '.join(al) if r.random()<.3 else r.choice(al)})"
            ] + h * (r.random() < 0.5)
        elif r.random() < 0.4:
            h = [f"use_index_merge({al[0]})"]
        return "/*+ " + " ".join(h) + " */ "

    def agg(self, sc, d):
        """An aggregate function call."""
        r = self.r
        k = r.randrange(12)
        dist = "distinct " if r.random() < 0.25 else ""
        if k < 2:
            return f"count({dist}{self.expr('any',d,sc)})"
        if k == 2:
            return "count(*)"
        if k < 5:
            return f"sum({dist}{self.expr(r.choice(['int','dec']),d,sc)})"
        if k == 5:
            return f"avg({dist}{self.expr(r.choice(['int','dec']),d,sc)})"
        if k < 8:
            return f"max({self.expr('any',d,sc)})"
        if k < 10:
            return f"min({self.expr('any',d,sc)})"
        if k == 10:
            return f"{r.choice(['bit_and','bit_or','bit_xor'])}({self.expr('int',d,sc)})"
        e = self.expr("str", d, sc)
        return f"group_concat({dist}hex({e}) order by hex({e}))"

    def query(self):
        """One statement: plain, aggregate, window, set operation or CTE."""
        r = self.r
        k = r.random()
        src, sc, al = self.source()
        h = self.hint(al)
        w = []
        if r.random() < 0.8:
            w.append(self.pred(sc))
        if r.random() < 0.25:
            w.append(self.subq(sc))
        wh = " where " + " and ".join(w) if w else ""
        d = r.choice([1, 2, 2, 3])
        if k < 0.45:
            es = [self.expr("any", d, sc) for _ in range(r.randint(1, 4))]
            sel = ", ".join(f"{e} c{i}" for i, e in enumerate(es))
            dis = r.choice([""] * 5 + ["distinct "])
            z = f"select {h}{dis}{sel} from {src}{wh}"
            if r.random() < 0.4:
                z += " order by " + ", ".join(f"{i+1}{r.choice([' desc',''])}" for i in range(len(es)))
                if r.random() < 0.6:
                    z += f" limit {r.choice([0,1,3,10,50])}" + r.choice(["", " offset 2"])
            return z
        if k < 0.75:
            g = [self.expr("any", r.choice([0, 0, 1]), sc) for _ in range(r.choice([0, 1, 1, 2]))]
            ag = [self.agg(sc, r.choice([0, 1, 2])) for _ in range(r.randint(1, 3))]
            sel = ", ".join(f"{e} c{i}" for i, e in enumerate(g + ag))
            z = f"select {h}{sel} from {src}{wh}"
            if g:
                z += " group by " + ", ".join(g) + (" with rollup" if r.random() < 0.1 else "")
            if r.random() < 0.2:
                z += f" having {ag[0]} {r.choice(['>','<','!=','is not null and 1 !='])} {self.lit('sint')}"
            return z
        if k < 0.87:
            t = r.choice(list(TABLES))
            sc = self.scope(t, "a0")
            p = self.expr("any", r.choice([0, 1]), sc)
            o = f"{r.choice(sc[1:])[0]}{r.choice([' desc',''])}, a0.id"
            e = self.expr(r.choice(["int", "dec", "str", "dtime"]), 1, sc)
            fr = r.choice(
                [""] * 2
                + [
                    "rows between 2 preceding and 1 following",
                    "rows unbounded preceding",
                    "rows between current row and unbounded following",
                ]
            )
            fn = r.choice(
                [
                    "row_number()",
                    "rank()",
                    "dense_rank()",
                    "ntile(3)",
                    "cume_dist()",
                    "percent_rank()",
                    f"lag({e},1)",
                    f"lead({e},2,null)",
                ]
                if not fr
                else [
                    f"first_value({e})",
                    f"last_value({e})",
                    f"nth_value({e},2)",
                    f"count({e})",
                    f"max({e})",
                    f"min({e})",
                    f"sum({self.expr('dec',1,sc)})",
                    f"avg({self.expr('int',1,sc)})",
                ]
            )
            return f"select a0.id, {fn} over (partition by {p} order by {o} {fr}) w from {t} a0 where {self.pred(sc)}"
        if k < 0.95:
            fs = [self.fam("any") for _ in range(r.randint(1, 3))]

            def part():
                src, sc, al = self.source()
                return (
                    "select "
                    + ", ".join(
                        f'{self.expr(f if r.random()<.8 else "any",1,sc)} c{i}' for i, f in enumerate(fs)
                    )
                    + f" from {src} where {self.pred(sc,1)}"
                )

            z = part() + f" {r.choice(['union','union all','union','except','intersect'])} " + part()
            if r.random() < 0.5:
                z = f"select count(*), max(c0), min(c0) from ({z}) u"
            return z
        t = r.choice(list(TABLES))
        sc = self.scope(t, "x")
        return f"with c as (select x.id, x.i, x.vc, {self.expr('any',2,sc)} e from {t} x where {self.pred(sc)}) select a.id, b.e, a.e from c a {r.choice(['join','left join'])} c b on a.{r.choice(['i','vc'])} = b.{r.choice(['i','vc'])} where a.id < 30"


def session(seed, variables):
    """The SET statements of a run; with `variables`, a random subset of VARS too."""
    yield "set time_zone='+00:00'; set group_concat_max_len=4194304; set max_error_count=65535;"
    if variables:
        r = random.Random(seed)
        for name, values in VARS.items():
            if r.random() < 0.35:
                yield f"set {name}={r.choice(values)};"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("setup", help="the statements that create and fill database randq")
    run = sub.add_parser("queries", help="random queries, one per line")
    run.add_argument("seed", type=int)
    run.add_argument("count", type=int)
    run.add_argument("--vars", action="store_true", help="also set random session variables")
    args = p.parse_args()
    if args.command == "setup":
        setup()
        return
    for line in session(args.seed, args.vars):
        print(line)
    generator = Generator(args.seed)
    for _ in range(args.count):
        print(generator.query() + ";")


if __name__ == "__main__":
    main()
