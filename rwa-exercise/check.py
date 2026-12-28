#!/usr/bin/env python3
"""HKMA 2025 BCR Credit RWA benchmark grading script (check.py).

Usage:
    python check.py --in DIR --golden DIR --out DIR [--phase 2] [--json FILE] [--project DIR]
"""

from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass, field
from decimal import Decimal
import json
import math
import os
from pathlib import Path
import random
import shlex
import subprocess
import sys
import tempfile
import time
from typing import Any

import duckdb

AS_OF_DATE = "2025-12-31"

INT_TYPES = {
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
}

# Output table specifications from RULES.md §8
# Column kind:
#   "str"       : VARCHAR
#   "int"       : integer type
#   "ead"       : decimal/double/int -> cast to DECIMAL(38,6), exact equality
#   "ratio"     : decimal/double/int -> cast to DOUBLE, tol max(1e-8, 1e-8 * |g|)
#   "alloc_amt" : decimal/double/int -> cast to DOUBLE, tol 1e-4
#   "row_rwa"   : decimal/double/int -> cast to DOUBLE, tol max(1e-4, 1e-8 * |g|)
#   "rpt_rwa"   : decimal/double/int -> cast to DOUBLE, tol max(1e-2, 1e-9 * |g|)
OUTPUT_SPECS: dict[str, dict[str, Any]] = {
    "out_facility": {
        "pk": ["facility_id"],
        "single_row": False,
        "cols": {
            "facility_id": "str",
            "book": "str",
            "asset_class": "str",
            "pd_eff": "ratio",
            "ead": "ead",
            "lgd_star": "ratio",
            "irb_rwa": "row_rwa",
            "el": "row_rwa",
            "ltv": "ratio",
            "stc_rw": "ratio",
            "stc_rwa": "row_rwa",
        },
    },
    "out_portion": {
        "pk": ["facility_id", "portion_id"],
        "single_row": False,
        "cols": {
            "facility_id": "str",
            "portion_id": "str",
            "asset_class": "str",
            "pd_band": "str",
            "pd": "ratio",
            "lgd": "ratio",
            "ead": "ead",
            "irb_rwa": "row_rwa",
            "el": "row_rwa",
        },
    },
    "out_alloc": {
        "pk": ["coll_id", "facility_id", "pledge_rank"],
        "single_row": False,
        "cols": {
            "coll_id": "str",
            "facility_id": "str",
            "pledge_rank": "int",
            "f_mm": "ratio",
            "h_fx": "ratio",
            "m": "ratio",
            "e_s": "alloc_amt",
            "consumed": "alloc_amt",
        },
    },
    "out_guar": {
        "pk": ["guar_id"],
        "single_row": False,
        "cols": {
            "guar_id": "str",
            "facility_id": "str",
            "guarantor_id": "str",
            "f_mm": "ratio",
            "h_fx": "ratio",
            "m": "ratio",
            "covered": "alloc_amt",
        },
    },
    "rpt_mabs3_iiic_summary": {
        "pk": ["asset_class", "pd_band"],
        "single_row": False,
        "cols": {
            "asset_class": "str",
            "pd_band": "str",
            "ead": "ead",
            "avg_pd": "ratio",
            "avg_lgd": "ratio",
            "el": "rpt_rwa",
            "irb_rwa": "rpt_rwa",
        },
    },
    "rpt_output_floor_check": {
        "pk": [],
        "single_row": True,
        "cols": {
            "irb_rwa": "rpt_rwa",
            "stc_rwa": "rpt_rwa",
            "floor_rwa": "rpt_rwa",
            "floor_addon": "rpt_rwa",
            "final_rwa": "rpt_rwa",
        },
    },
    "rpt_el_ep_reconcile": {
        "pk": [],
        "single_row": True,
        "cols": {
            "total_el": "rpt_rwa",
            "total_ep": "rpt_rwa",
            "shortfall": "rpt_rwa",
            "excess": "rpt_rwa",
        },
    },
    "rpt_stc_summary": {
        "pk": ["asset_class", "risk_weight"],
        "single_row": False,
        "cols": {
            "asset_class": "str",
            "risk_weight": "ratio",
            "ead": "ead",
            "stc_rwa": "rpt_rwa",
        },
    },
}

INPUT_TABLES = [
    "dim_obligor",
    "fact_facility",
    "dim_collateral",
    "map_fac_coll",
    "fact_guarantee",
    "dim_property",
    "fact_retail_mortgage",
    "ref_fx_rates",
    "ref_stc_rw",
]

TRACE_EXPECTED_COLS = [
    "facility_id",
    "portion_id",
    "portion_ead",
    "coll_id",
    "e_s",
    "f_mm",
]


@dataclass
class Example:
    pk: str
    col: str
    got: str
    expected: str

    def to_dict(self) -> dict[str, str]:
        return {
            "pk": self.pk,
            "col": self.col,
            "got": self.got,
            "expected": self.expected,
        }


@dataclass
class CheckResult:
    name: str
    passed: bool
    mismatches: int
    elapsed_sec: float = 0.0
    examples: list[Example] = field(default_factory=list)
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "status": "PASS" if self.passed else "FAIL",
            "mismatches": self.mismatches,
            "elapsed_sec": round(self.elapsed_sec, 6),
            "error": self.error,
            "examples": [e.to_dict() for e in self.examples[:3]],
        }


@dataclass
class TableInfo:
    name: str
    view_name: str
    readable: bool = False
    error: str | None = None
    cols: dict[str, str] = field(default_factory=dict)
    missing_cols: list[str] = field(default_factory=list)
    bad_type_cols: list[tuple[str, str, str]] = field(default_factory=list)
    row_count: int = 0
    null_pk_count: int = 0
    dup_pk_count: int = 0
    dup_pk_examples: list[str] = field(default_factory=list)

    def has_valid_cols(self, col_names: list[str]) -> tuple[bool, str | None]:
        if not self.readable:
            return False, self.error or f"unreadable table {self.name}"
        missing = [c for c in col_names if c in self.missing_cols]
        if missing:
            return False, f"missing column(s) in {self.name}: {', '.join(missing)}"
        bad = [t for t in self.bad_type_cols if t[0] in col_names]
        if bad:
            desc = ", ".join(f"{c} (got {got}, expected {exp})" for c, got, exp in bad)
            return False, f"wrong type in {self.name}: {desc}"
        return True, None


def sql_quote(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def fmt_val(v: Any) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, Decimal):
        return format(v, "f")
    if isinstance(v, float):
        if math.isnan(v):
            return "NaN"
        if math.isinf(v):
            return "Inf" if v > 0 else "-Inf"
        return repr(v)
    return str(v)


def is_type_allowed(duckdb_type: str, kind: str) -> bool:
    t = duckdb_type.upper().strip()
    if kind == "str":
        return t == "VARCHAR"
    if kind == "int":
        return t in INT_TYPES
    if kind in ("ead", "ratio", "alloc_amt", "row_rwa", "rpt_rwa"):
        return t == "DOUBLE" or t.startswith("DECIMAL(") or t in INT_TYPES
    return False


def expected_type_label(kind: str) -> str:
    if kind == "str":
        return "VARCHAR"
    if kind == "int":
        return "INTEGER"
    return "DECIMAL/DOUBLE"


def resolve_parquet_files(base_dir: Path, table_name: str) -> tuple[list[str] | None, str | None]:
    p = base_dir / f"{table_name}.parquet"
    if p.is_file():
        return [str(p)], None
    if p.is_dir():
        files = sorted(
            str(f)
            for f in p.iterdir()
            if f.is_file() and f.name.endswith(".parquet")
        )
        if not files:
            return None, f"directory {p.name} contains no *.parquet files"
        return files, None
    return None, f"missing {p.name}"


def read_parquet_sql(files: list[str]) -> str:
    items = ", ".join(sql_quote(f) for f in files)
    return f"read_parquet([{items}])"


def pk_norm_expr(table_name: str, col: str, alias: str | None = None) -> str:
    ref = f"{alias}.{col}" if alias else col
    if table_name == "rpt_stc_summary" and col == "risk_weight":
        # Normalize risk_weight (decimal vs double like 0.44999999999999996 vs 0.45)
        return (
            f"CASE WHEN TRY_CAST({ref} AS DOUBLE) IS NOT NULL "
            f"AND isfinite(TRY_CAST({ref} AS DOUBLE)) "
            f"THEN CAST(ROUND(TRY_CAST({ref} AS DOUBLE), 6) AS DECIMAL(18,6)) "
            f"ELSE NULL END"
        )
    return ref


def register_and_inspect_output(
    con: duckdb.DuckDBPyConnection,
    base_dir: Path,
    prefix: str,
    table_name: str,
    check_pk: bool = True,
) -> TableInfo:
    view_name = f"{prefix}_{table_name}"
    info = TableInfo(name=table_name, view_name=view_name)
    files, err = resolve_parquet_files(base_dir, table_name)
    if err is not None or not files:
        info.error = err or f"missing {table_name}.parquet"
        return info

    try:
        con.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS SELECT * FROM {read_parquet_sql(files)}")
        desc = con.execute(f"DESCRIBE SELECT * FROM {view_name}").fetchall()
        info.cols = {row[0]: str(row[1]) for row in desc}
        info.readable = True
    except Exception as exc:
        info.error = f"failed to read {table_name}.parquet: {exc}"
        return info

    spec = OUTPUT_SPECS[table_name]
    for col_name, kind in spec["cols"].items():
        if col_name not in info.cols:
            info.missing_cols.append(col_name)
        else:
            actual_type = info.cols[col_name]
            if not is_type_allowed(actual_type, kind):
                info.bad_type_cols.append((col_name, actual_type, expected_type_label(kind)))

    if not check_pk:
        return info

    pk_cols: list[str] = spec["pk"]
    pk_ok, _ = info.has_valid_cols(pk_cols)
    try:
        if spec["single_row"]:
            row = con.execute(f"SELECT COUNT(*) FROM {view_name}").fetchone()
            info.row_count = int(row[0]) if row else 0
        elif pk_ok and len(pk_cols) == 1:
            pk = pk_cols[0]
            expr = pk_norm_expr(table_name, pk)
            row = con.execute(
                f"""
                SELECT
                    COUNT(*) AS total_rows,
                    COALESCE(SUM(CASE WHEN {expr} IS NULL THEN 1 ELSE 0 END), 0) AS null_rows,
                    COUNT(DISTINCT {expr}) AS distinct_non_null
                FROM {view_name}
                """
            ).fetchone()
            total_rows, null_rows, distinct_nn = int(row[0]), int(row[1]), int(row[2])
            info.row_count = total_rows
            info.null_pk_count = null_rows
            info.dup_pk_count = (total_rows - null_rows) - distinct_nn
            if info.dup_pk_count > 0:
                dups = con.execute(
                    f"""
                    SELECT {expr} AS k, COUNT(*) AS c
                    FROM {view_name}
                    WHERE {expr} IS NOT NULL
                    GROUP BY 1
                    HAVING COUNT(*) > 1
                    LIMIT 3
                    """
                ).fetchall()
                info.dup_pk_examples = [f"{fmt_val(r[0])} (x{r[1]})" for r in dups]
        elif pk_ok and len(pk_cols) > 1:
            exprs = [pk_norm_expr(table_name, c) for c in pk_cols]
            select_keys = ", ".join(f"{e} AS __k{i}" for i, e in enumerate(exprs))
            group_pos = ", ".join(str(i + 1) for i in range(len(exprs)))
            null_cond = " OR ".join(f"({e} IS NULL)" for e in exprs)
            row = con.execute(
                f"""
                SELECT
                    COALESCE(SUM(cnt), 0) AS total_rows,
                    COALESCE(SUM(CASE WHEN has_null THEN cnt ELSE 0 END), 0) AS null_rows,
                    COALESCE(SUM(CASE WHEN NOT has_null AND cnt > 1 THEN cnt - 1 ELSE 0 END), 0) AS dup_rows
                FROM (
                    SELECT
                        {select_keys},
                        ({null_cond}) AS has_null,
                        COUNT(*) AS cnt
                    FROM {view_name}
                    GROUP BY {group_pos}, {len(exprs) + 1}
                ) t
                """
            ).fetchone()
            info.row_count = int(row[0])
            info.null_pk_count = int(row[1])
            info.dup_pk_count = int(row[2])
            if info.dup_pk_count > 0:
                non_null_where = " AND ".join(f"({e} IS NOT NULL)" for e in exprs)
                dups = con.execute(
                    f"""
                    SELECT {select_keys}, COUNT(*) AS cnt
                    FROM {view_name}
                    WHERE {non_null_where}
                    GROUP BY {group_pos}
                    HAVING COUNT(*) > 1
                    LIMIT 3
                    """
                ).fetchall()
                for r in dups:
                    kv = ",".join(fmt_val(x) for x in r[:-1])
                    info.dup_pk_examples.append(f"({kv}) (x{r[-1]})")
    except Exception as exc:
        info.error = f"failed PK inspection on {table_name}: {exc}"

    return info


def register_inputs(con: duckdb.DuckDBPyConnection, in_dir: Path) -> dict[str, tuple[bool, str | None]]:
    status: dict[str, tuple[bool, str | None]] = {}
    for tbl in INPUT_TABLES:
        files, err = resolve_parquet_files(in_dir, tbl)
        if err is not None or not files:
            status[tbl] = (False, err or f"missing {tbl}.parquet")
            continue
        try:
            con.execute(f"CREATE OR REPLACE TEMP VIEW in_{tbl} AS SELECT * FROM {read_parquet_sql(files)}")
            status[tbl] = (True, None)
        except Exception as exc:
            status[tbl] = (False, f"failed to read {tbl}.parquet: {exc}")
    return status


def col_mismatch_expr(col: str, kind: str, g_alias: str = "g", o_alias: str = "o") -> str:
    gc = f"{g_alias}.{col}"
    oc = f"{o_alias}.{col}"
    if kind == "str":
        return f"({gc} IS DISTINCT FROM {oc})"
    if kind == "int":
        return f"(TRY_CAST({gc} AS HUGEINT) IS DISTINCT FROM TRY_CAST({oc} AS HUGEINT))"
    if kind == "ead":
        return (
            f"(TRY_CAST({gc} AS DECIMAL(38,6)) IS DISTINCT FROM TRY_CAST({oc} AS DECIMAL(38,6)) "
            f"OR ({oc} IS NOT NULL AND TRY_CAST({oc} AS DECIMAL(38,6)) IS NULL))"
        )
    if kind == "alloc_amt":
        tol_expr = f"ABS(CAST({oc} AS DOUBLE) - CAST({gc} AS DOUBLE)) <= 1e-4"
    elif kind == "row_rwa":
        tol_expr = (
            f"ABS(CAST({oc} AS DOUBLE) - CAST({gc} AS DOUBLE)) "
            f"<= GREATEST(1e-4, 1e-8 * ABS(CAST({gc} AS DOUBLE)))"
        )
    elif kind == "rpt_rwa":
        tol_expr = (
            f"ABS(CAST({oc} AS DOUBLE) - CAST({gc} AS DOUBLE)) "
            f"<= GREATEST(1e-2, 1e-9 * ABS(CAST({gc} AS DOUBLE)))"
        )
    elif kind == "ratio":
        tol_expr = (
            f"ABS(CAST({oc} AS DOUBLE) - CAST({gc} AS DOUBLE)) "
            f"<= GREATEST(1e-8, 1e-8 * ABS(CAST({gc} AS DOUBLE)))"
        )
    else:
        raise ValueError(f"Unknown column kind: {kind}")

    return (
        f"(({gc} IS NULL) != ({oc} IS NULL) "
        f"OR ({gc} IS NOT NULL AND {oc} IS NOT NULL AND NOT ("
        f"isfinite(CAST({gc} AS DOUBLE)) AND isfinite(CAST({oc} AS DOUBLE)) AND {tol_expr})))"
    )


def build_join_sources(
    table_name: str,
    g_info: TableInfo,
    o_info: TableInfo,
    where_clause: str | None = None,
) -> tuple[str, str, str]:
    """Return (cte_sql, from_join_sql, pk_missing_expr) handling duplicates/null PKs safely."""
    pk_cols: list[str] = OUTPUT_SPECS[table_name]["pk"]
    need_rn = (
        g_info.dup_pk_count > 0
        or o_info.dup_pk_count > 0
        or g_info.null_pk_count > 0
        or o_info.null_pk_count > 0
    )
    where_sql = f" WHERE {where_clause}" if where_clause else ""

    if not need_rn:
        if where_clause:
            cte = (
                f"WITH __g AS (SELECT * FROM {g_info.view_name}{where_sql}), "
                f"__o AS (SELECT * FROM {o_info.view_name}{where_sql})"
            )
            g_src, o_src = "__g", "__o"
        else:
            cte = ""
            g_src, o_src = g_info.view_name, o_info.view_name
        on_parts = [
            f"{pk_norm_expr(table_name, c, 'g')} = {pk_norm_expr(table_name, c, 'o')}"
            for c in pk_cols
        ]
        from_join = f"FROM {g_src} g FULL OUTER JOIN {o_src} o ON " + " AND ".join(on_parts)
        pk_missing = f"(g.{pk_cols[0]} IS NULL OR o.{pk_cols[0]} IS NULL)"
        return cte, from_join, pk_missing

    part_exprs = ", ".join(pk_norm_expr(table_name, c) for c in pk_cols)
    cte = (
        f"WITH __g AS ("
        f"SELECT *, 1 AS __present, ROW_NUMBER() OVER (PARTITION BY {part_exprs}) AS __rn "
        f"FROM {g_info.view_name}{where_sql}), "
        f"__o AS ("
        f"SELECT *, 1 AS __present, ROW_NUMBER() OVER (PARTITION BY {part_exprs}) AS __rn "
        f"FROM {o_info.view_name}{where_sql})"
    )
    on_parts = [
        f"({pk_norm_expr(table_name, c, 'g')} IS NOT DISTINCT FROM {pk_norm_expr(table_name, c, 'o')})"
        for c in pk_cols
    ] + ["g.__rn = o.__rn"]
    from_join = "FROM __g g FULL OUTER JOIN __o o ON " + " AND ".join(on_parts)
    pk_missing = "(g.__present IS NULL OR o.__present IS NULL)"
    return cte, from_join, pk_missing


def fetch_keyed_examples(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    g_info: TableInfo,
    o_info: TableInfo,
    check_cols: list[str],
    where_clause: str | None = None,
    limit: int = 3,
) -> list[Example]:
    spec = OUTPUT_SPECS[table_name]
    pk_cols: list[str] = spec["pk"]
    col_kinds: dict[str, str] = spec["cols"]
    cte, from_join, pk_missing = build_join_sources(table_name, g_info, o_info, where_clause)

    need_rn = "__present" in pk_missing
    g_exists_expr = "g.__present IS NOT NULL" if need_rn else f"g.{pk_cols[0]} IS NOT NULL"
    o_exists_expr = "o.__present IS NOT NULL" if need_rn else f"o.{pk_cols[0]} IS NOT NULL"

    col_flags = [col_mismatch_expr(c, col_kinds[c]) for c in check_cols]
    any_mismatch = " OR ".join([pk_missing] + col_flags)

    select_parts: list[str] = [
        f"({g_exists_expr}) AS __g_has",
        f"({o_exists_expr}) AS __o_has",
    ]
    for i, pk in enumerate(pk_cols):
        select_parts.append(f"COALESCE(CAST(g.{pk} AS VARCHAR), CAST(o.{pk} AS VARCHAR)) AS __pk{i}")
    for c, flg in zip(check_cols, col_flags):
        kind = col_kinds[c]
        if kind == "ead":
            g_disp = f"COALESCE(CAST(TRY_CAST(g.{c} AS DECIMAL(38,6)) AS VARCHAR), CAST(g.{c} AS VARCHAR))"
            o_disp = f"COALESCE(CAST(TRY_CAST(o.{c} AS DECIMAL(38,6)) AS VARCHAR), CAST(o.{c} AS VARCHAR))"
        else:
            g_disp = f"g.{c}"
            o_disp = f"o.{c}"
        select_parts.append(f"({flg}) AS __bad_{c}")
        select_parts.append(f"{o_disp} AS __o_{c}")
        select_parts.append(f"{g_disp} AS __g_{c}")

    sql = f"{cte} SELECT {', '.join(select_parts)} {from_join} WHERE {any_mismatch} LIMIT {limit}"
    rows = con.execute(sql).fetchall()
    examples: list[Example] = []
    n_pk = len(pk_cols)
    for r in rows:
        g_has, o_has = bool(r[0]), bool(r[1])
        pk_vals = [fmt_val(r[2 + i]) for i in range(n_pk)]
        pk_str = pk_vals[0] if n_pk == 1 else "(" + ", ".join(pk_vals) + ")"
        if g_has and not o_has:
            examples.append(Example(pk=pk_str, col="<row>", got="MISSING", expected="PRESENT"))
            continue
        if o_has and not g_has:
            examples.append(Example(pk=pk_str, col="<row>", got="EXTRA", expected="ABSENT"))
            continue
        base = 2 + n_pk
        for idx, c in enumerate(check_cols):
            bad = bool(r[base + idx * 3])
            o_val = r[base + idx * 3 + 1]
            g_val = r[base + idx * 3 + 2]
            if bad:
                examples.append(
                    Example(pk=pk_str, col=c, got=fmt_val(o_val), expected=fmt_val(g_val))
                )
                break
    return examples


def run_keyed_table_check(
    con: duckdb.DuckDBPyConnection,
    check_name: str,
    table_name: str,
    g_info: TableInfo,
    o_info: TableInfo,
    check_cols: list[str],
    where_clause: str | None = None,
) -> CheckResult:
    t0 = time.perf_counter()
    pk_cols: list[str] = OUTPUT_SPECS[table_name]["pk"]
    col_kinds: dict[str, str] = OUTPUT_SPECS[table_name]["cols"]
    needed = list(dict.fromkeys(pk_cols + check_cols))

    g_ok, g_err = g_info.has_valid_cols(needed)
    if not g_ok:
        return CheckResult(
            name=check_name,
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=f"golden error: {g_err}",
            examples=[Example(pk=table_name, col="<golden>", got="ERROR", expected=g_err or "")],
        )

    o_ok, o_err = o_info.has_valid_cols(needed)
    if not o_ok:
        return CheckResult(
            name=check_name,
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=o_err,
            examples=[Example(pk=table_name, col="<schema>", got=o_err or "INVALID", expected="VALID")],
        )

    try:
        cte, from_join, pk_missing = build_join_sources(table_name, g_info, o_info, where_clause)
        conds = [pk_missing] + [col_mismatch_expr(c, col_kinds[c]) for c in check_cols]
        mismatch_sql = " OR ".join(conds)
        cnt = int(
            con.execute(
                f"{cte} SELECT COALESCE(SUM(CASE WHEN {mismatch_sql} THEN 1 ELSE 0 END), 0) {from_join}"
            ).fetchone()[0]
        )
        examples: list[Example] = []
        if cnt > 0:
            examples = fetch_keyed_examples(con, table_name, g_info, o_info, check_cols, where_clause)
        return CheckResult(
            name=check_name,
            passed=(cnt == 0),
            mismatches=cnt,
            elapsed_sec=time.perf_counter() - t0,
            examples=examples,
        )
    except Exception as exc:
        return CheckResult(
            name=check_name,
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=str(exc),
            examples=[Example(pk=table_name, col="<error>", got=str(exc), expected="OK")],
        )


def run_facility_checks(
    con: duckdb.DuckDBPyConnection,
    g_info: TableInfo,
    o_info: TableInfo,
) -> list[CheckResult]:
    """Run all 5 facility_* checks in a single FULL OUTER JOIN when schemas are complete."""
    groups: list[tuple[str, list[str]]] = [
        ("facility_ead", ["ead"]),
        ("facility_class", ["book", "asset_class", "pd_eff"]),
        ("facility_lgd", ["lgd_star"]),
        ("facility_irb", ["irb_rwa", "el"]),
        ("facility_stc", ["ltv", "stc_rw", "stc_rwa"]),
    ]
    all_cols = list(OUTPUT_SPECS["out_facility"]["cols"].keys())
    g_ok, _ = g_info.has_valid_cols(all_cols)
    o_ok, _ = o_info.has_valid_cols(all_cols)

    if not (g_ok and o_ok):
        return [
            run_keyed_table_check(con, cname, "out_facility", g_info, o_info, cols)
            for cname, cols in groups
        ]

    t0 = time.perf_counter()
    col_kinds = OUTPUT_SPECS["out_facility"]["cols"]
    try:
        cte, from_join, pk_missing = build_join_sources("out_facility", g_info, o_info)
        sum_exprs = []
        for cname, cols in groups:
            cond = " OR ".join([pk_missing] + [col_mismatch_expr(c, col_kinds[c]) for c in cols])
            sum_exprs.append(f"COALESCE(SUM(CASE WHEN {cond} THEN 1 ELSE 0 END), 0) AS cnt_{cname}")
        counts = con.execute(f"{cte} SELECT {', '.join(sum_exprs)} {from_join}").fetchone()
        join_elapsed = time.perf_counter() - t0

        results: list[CheckResult] = []
        for idx, (cname, cols) in enumerate(groups):
            t_ex = time.perf_counter()
            cnt = int(counts[idx])
            examples: list[Example] = []
            if cnt > 0:
                examples = fetch_keyed_examples(con, "out_facility", g_info, o_info, cols)
            ex_elapsed = time.perf_counter() - t_ex
            results.append(
                CheckResult(
                    name=cname,
                    passed=(cnt == 0),
                    mismatches=cnt,
                    elapsed_sec=(join_elapsed / len(groups)) + ex_elapsed,
                    examples=examples,
                )
            )
        return results
    except Exception as exc:
        elapsed = time.perf_counter() - t0
        return [
            CheckResult(
                name=cname,
                passed=False,
                mismatches=1,
                elapsed_sec=elapsed / len(groups),
                error=str(exc),
                examples=[Example(pk="out_facility", col="<error>", got=str(exc), expected="OK")],
            )
            for cname, _ in groups
        ]


def run_single_row_report_check(
    con: duckdb.DuckDBPyConnection,
    check_name: str,
    table_name: str,
    g_info: TableInfo,
    o_info: TableInfo,
) -> CheckResult:
    t0 = time.perf_counter()
    cols = list(OUTPUT_SPECS[table_name]["cols"].keys())
    g_ok, g_err = g_info.has_valid_cols(cols)
    if not g_ok:
        return CheckResult(
            name=check_name,
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=f"golden error: {g_err}",
            examples=[Example(pk=table_name, col="<golden>", got="ERROR", expected=g_err or "")],
        )
    o_ok, o_err = o_info.has_valid_cols(cols)
    if not o_ok:
        return CheckResult(
            name=check_name,
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=o_err,
            examples=[Example(pk=table_name, col="<schema>", got=o_err or "INVALID", expected="VALID")],
        )

    try:
        col_sql = ", ".join(f"CAST({c} AS DOUBLE)" for c in cols)
        g_rows = con.execute(f"SELECT {col_sql} FROM {g_info.view_name} LIMIT 5").fetchall()
        o_rows = con.execute(f"SELECT {col_sql} FROM {o_info.view_name} LIMIT 5").fetchall()
        g_cnt = int(con.execute(f"SELECT COUNT(*) FROM {g_info.view_name}").fetchone()[0])
        o_cnt = int(con.execute(f"SELECT COUNT(*) FROM {o_info.view_name}").fetchone()[0])

        if g_cnt != 1:
            return CheckResult(
                name=check_name,
                passed=False,
                mismatches=1,
                elapsed_sec=time.perf_counter() - t0,
                error=f"golden {table_name} has {g_cnt} rows (expected 1)",
                examples=[Example(pk=table_name, col="row_count", got=str(g_cnt), expected="1")],
            )
        if o_cnt != 1:
            return CheckResult(
                name=check_name,
                passed=False,
                mismatches=abs(o_cnt - 1),
                elapsed_sec=time.perf_counter() - t0,
                examples=[Example(pk=table_name, col="row_count", got=str(o_cnt), expected="1")],
            )

        g_row, o_row = g_rows[0], o_rows[0]
        mismatches = 0
        examples: list[Example] = []
        for idx, c in enumerate(cols):
            gv, ov = g_row[idx], o_row[idx]
            ok = False
            if gv is None and ov is None:
                ok = True
            elif gv is not None and ov is not None:
                gf, of = float(gv), float(ov)
                if math.isfinite(gf) and math.isfinite(of):
                    ok = abs(of - gf) <= max(1e-2, 1e-9 * abs(gf))
            if not ok:
                mismatches += 1
                if len(examples) < 3:
                    examples.append(
                        Example(pk=table_name, col=c, got=fmt_val(ov), expected=fmt_val(gv))
                    )
        return CheckResult(
            name=check_name,
            passed=(mismatches == 0),
            mismatches=mismatches,
            elapsed_sec=time.perf_counter() - t0,
            examples=examples,
        )
    except Exception as exc:
        return CheckResult(
            name=check_name,
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=str(exc),
            examples=[Example(pk=table_name, col="<error>", got=str(exc), expected="OK")],
        )


def run_schema_check(out_infos: dict[str, TableInfo], elapsed_sec: float) -> CheckResult:
    issues = 0
    examples: list[Example] = []

    def add_ex(pk: str, col: str, got: str, expected: str) -> None:
        nonlocal issues
        issues += 1
        if len(examples) < 3:
            examples.append(Example(pk=pk, col=col, got=got, expected=expected))

    for tbl, spec in OUTPUT_SPECS.items():
        info = out_infos[tbl]
        if not info.readable:
            add_ex(tbl, "<file>", info.error or "MISSING", f"{tbl}.parquet")
            continue
        for c in info.missing_cols:
            add_ex(tbl, c, "MISSING_COL", expected_type_label(spec["cols"][c]))
        for c, got_t, exp_t in info.bad_type_cols:
            add_ex(tbl, c, got_t, exp_t)
        if spec["single_row"]:
            if info.row_count != 1:
                add_ex(tbl, "row_count", str(info.row_count), "1")
        else:
            if info.null_pk_count > 0:
                add_ex(tbl, "pk", f"{info.null_pk_count} NULL PK rows", "0 NULL PK rows")
            if info.dup_pk_count > 0:
                sample = "; ".join(info.dup_pk_examples[:2]) if info.dup_pk_examples else ""
                got_s = f"{info.dup_pk_count} duplicate rows" + (f" [{sample}]" if sample else "")
                add_ex(tbl, "pk", got_s, "0 duplicates")
        if info.error and info.readable:
            add_ex(tbl, "<pk_check>", info.error, "OK")

    return CheckResult(
        name="schema",
        passed=(issues == 0),
        mismatches=issues,
        elapsed_sec=elapsed_sec,
        examples=examples,
    )


def run_ead_conservation_check(
    con: duckdb.DuckDBPyConnection,
    in_status: dict[str, tuple[bool, str | None]],
    out_infos: dict[str, TableInfo],
) -> CheckResult:
    """Check sum(EAD) across out_facility, out_portion, report_iiic, report_stc == recomputed input EAD."""
    t0 = time.perf_counter()
    for req_in in ("fact_facility", "fact_retail_mortgage", "ref_fx_rates"):
        ok, err = in_status[req_in]
        if not ok:
            return CheckResult(
                name="ead_conservation",
                passed=False,
                mismatches=1,
                elapsed_sec=time.perf_counter() - t0,
                error=f"input error: {err}",
                examples=[Example(pk=req_in, col="<input>", got=err or "MISSING", expected="VALID")],
            )

    try:
        # RULES.md §2:
        #   1) Each amount converted separately: round_half_up(amt * fx_rate, 2)
        #   2) EAD = drawn_hkd + accrued_hkd + round_half_up(undrawn_hkd * CCF, 2)
        # DuckDB ROUND(DECIMAL, 2) uses round half away from zero (round_half_up for >= 0).
        row = con.execute(
            f"""
            WITH fx AS (
                SELECT currency, CAST(to_hkd_rate AS DECIMAL(18,8)) AS rate
                FROM in_ref_fx_rates
                WHERE CAST(as_of_date AS DATE) = DATE '{AS_OF_DATE}'
            ),
            corp AS (
                SELECT
                    CAST(ROUND(CAST(f.drawn_bal AS DECIMAL(28,2)) * fx.rate, 2) AS DECIMAL(24,2))
                    + CAST(ROUND(CAST(f.accrued_int AS DECIMAL(28,2)) * fx.rate, 2) AS DECIMAL(24,2))
                    + CAST(
                        ROUND(
                            CAST(ROUND(CAST(f.undrawn_limit AS DECIMAL(28,2)) * fx.rate, 2) AS DECIMAL(24,2))
                            * CASE f.obs_type
                                WHEN 'UCC' THEN CAST(0.10 AS DECIMAL(4,2))
                                WHEN 'IRREVOCABLE' THEN CAST(0.40 AS DECIMAL(4,2))
                                WHEN 'DIRECT_SUB' THEN CAST(1.00 AS DECIMAL(4,2))
                                ELSE NULL
                              END,
                            2
                        ) AS DECIMAL(24,2)
                    ) AS ead
                FROM in_fact_facility f
                LEFT JOIN fx ON f.currency = fx.currency
            ),
            retail AS (
                SELECT
                    CAST(ROUND(CAST(r.drawn_bal AS DECIMAL(28,2)) * fx.rate, 2) AS DECIMAL(24,2))
                    + CAST(ROUND(CAST(r.accrued_int AS DECIMAL(28,2)) * fx.rate, 2) AS DECIMAL(24,2))
                    + CAST(
                        ROUND(
                            CAST(ROUND(CAST(r.undrawn_limit AS DECIMAL(28,2)) * fx.rate, 2) AS DECIMAL(24,2))
                            * CAST(r.ccf AS DECIMAL(9,6)),
                            2
                        ) AS DECIMAL(24,2)
                    ) AS ead
                FROM in_fact_retail_mortgage r
                LEFT JOIN fx ON r.loan_currency = fx.currency
            ),
            all_in AS (
                SELECT ead FROM corp
                UNION ALL
                SELECT ead FROM retail
            )
            SELECT
                CAST(COALESCE(SUM(CAST(ead AS DECIMAL(38,2))), 0) AS DECIMAL(38,6)) AS total_ead,
                COALESCE(SUM(CASE WHEN ead IS NULL THEN 1 ELSE 0 END), 0) AS null_cnt
            FROM all_in
            """
        ).fetchone()
        input_ead: Decimal = row[0]
        input_nulls = int(row[1])
        if input_nulls > 0:
            return CheckResult(
                name="ead_conservation",
                passed=False,
                mismatches=input_nulls,
                elapsed_sec=time.perf_counter() - t0,
                error=f"{input_nulls} input rows had NULL recomputed EAD (missing FX rate or unknown obs_type)",
                examples=[Example(pk="input", col="ead", got=f"{input_nulls} NULLs", expected="0 NULLs")],
            )

        targets = [
            "out_facility",
            "out_portion",
            "rpt_mabs3_iiic_summary",
            "rpt_stc_summary",
        ]
        mismatches = 0
        examples: list[Example] = []

        for tbl in targets:
            info = out_infos[tbl]
            ok, err = info.has_valid_cols(["ead"])
            if not ok:
                mismatches += 1
                if len(examples) < 3:
                    examples.append(
                        Example(pk=tbl, col="ead", got=err or "INVALID", expected=fmt_val(input_ead))
                    )
                continue
            r = con.execute(
                f"""
                SELECT
                    COALESCE(SUM(TRY_CAST(ead AS DECIMAL(38,6))), CAST(0 AS DECIMAL(38,6))) AS s,
                    COALESCE(SUM(CASE WHEN TRY_CAST(ead AS DECIMAL(38,6)) IS NULL THEN 1 ELSE 0 END), 0) AS bad
                FROM {info.view_name}
                """
            ).fetchone()
            out_ead: Decimal = r[0]
            bad_cnt = int(r[1])
            if bad_cnt > 0 or out_ead != input_ead:
                mismatches += 1
                if len(examples) < 3:
                    got_s = fmt_val(out_ead) + (f" ({bad_cnt} invalid)" if bad_cnt > 0 else "")
                    examples.append(
                        Example(pk=tbl, col="sum(ead)", got=got_s, expected=fmt_val(input_ead))
                    )

        return CheckResult(
            name="ead_conservation",
            passed=(mismatches == 0),
            mismatches=mismatches,
            elapsed_sec=time.perf_counter() - t0,
            examples=examples,
        )
    except Exception as exc:
        return CheckResult(
            name="ead_conservation",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=str(exc),
            examples=[Example(pk="ead_conservation", col="<error>", got=str(exc), expected="OK")],
        )


def run_collateral_conservation_check(
    con: duckdb.DuckDBPyConnection,
    in_status: dict[str, tuple[bool, str | None]],
    out_infos: dict[str, TableInfo],
    phase: int,
) -> CheckResult:
    """Check:
    1) Per collateral: sum(e_s / m) <= V_init + 1e-6 (V_init recomputed from input)
    2) Per facility:   sum(e_s) + sum(covered) <= EAD (recomputed from input)
    """
    t0 = time.perf_counter()
    for req_in in ("dim_collateral", "fact_facility", "ref_fx_rates"):
        ok, err = in_status[req_in]
        if not ok:
            return CheckResult(
                name="collateral_conservation",
                passed=False,
                mismatches=1,
                elapsed_sec=time.perf_counter() - t0,
                error=f"input error: {err}",
                examples=[Example(pk=req_in, col="<input>", got=err or "MISSING", expected="VALID")],
            )

    alloc_ok, alloc_err = out_infos["out_alloc"].has_valid_cols(["coll_id", "facility_id", "m", "e_s"])
    if not alloc_ok:
        return CheckResult(
            name="collateral_conservation",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=alloc_err,
            examples=[Example(pk="out_alloc", col="<schema>", got=alloc_err or "INVALID", expected="VALID")],
        )
    guar_ok, guar_err = out_infos["out_guar"].has_valid_cols(["facility_id", "covered"])
    if not guar_ok:
        return CheckResult(
            name="collateral_conservation",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=guar_err,
            examples=[Example(pk="out_guar", col="<schema>", got=guar_err or "INVALID", expected="VALID")],
        )

    other_phys_factor = "CAST(0.60 AS DECIMAL(4,2))" if phase == 2 else "CAST(0.00 AS DECIMAL(4,2))"

    try:
        # Part A: per-collateral V_init conservation
        coll_cte = f"""
        WITH fx AS (
            SELECT currency, CAST(to_hkd_rate AS DECIMAL(18,8)) AS rate
            FROM in_ref_fx_rates
            WHERE CAST(as_of_date AS DATE) = DATE '{AS_OF_DATE}'
        ),
        coll_v AS (
            SELECT
                c.coll_id,
                CAST(
                    ROUND(
                        CAST(ROUND(CAST(c.market_value AS DECIMAL(28,2)) * fx.rate, 2) AS DECIMAL(24,2))
                        * CASE c.coll_type
                            WHEN 'CASH' THEN CAST(1.00 AS DECIMAL(4,2))
                            WHEN 'FIN_EQUITY' THEN CAST(1.00 AS DECIMAL(4,2))
                            WHEN 'RRE' THEN CAST(0.60 AS DECIMAL(4,2))
                            WHEN 'CRE' THEN CAST(0.60 AS DECIMAL(4,2))
                            WHEN 'OTHER_PHYSICAL' THEN {other_phys_factor}
                            ELSE CAST(0.00 AS DECIMAL(4,2))
                          END,
                        2
                    ) AS DOUBLE
                ) AS v_init
            FROM in_dim_collateral c
            LEFT JOIN fx ON c.currency = fx.currency
        ),
        alloc_by_coll AS (
            SELECT
                coll_id,
                SUM(
                    CASE
                        WHEN e_s IS NULL OR m IS NULL
                            OR NOT isfinite(CAST(e_s AS DOUBLE))
                            OR NOT isfinite(CAST(m AS DOUBLE))
                            OR CAST(e_s AS DOUBLE) < -1e-12
                            OR CAST(m AS DOUBLE) < 0.0
                            OR (CAST(e_s AS DOUBLE) > 0.0 AND CAST(m AS DOUBLE) = 0.0)
                        THEN 1 ELSE 0
                    END
                ) AS bad_rows,
                SUM(
                    CASE
                        WHEN m IS NOT NULL AND e_s IS NOT NULL
                            AND isfinite(CAST(e_s AS DOUBLE)) AND isfinite(CAST(m AS DOUBLE))
                            AND CAST(m AS DOUBLE) > 0.0
                        THEN CAST(e_s AS DOUBLE) / CAST(m AS DOUBLE)
                        ELSE 0.0
                    END
                ) AS used_v
            FROM {out_infos['out_alloc'].view_name}
            GROUP BY coll_id
        ),
        coll_viol AS (
            SELECT a.coll_id, a.bad_rows, a.used_v, c.v_init
            FROM alloc_by_coll a
            LEFT JOIN coll_v c ON a.coll_id = c.coll_id
            WHERE a.bad_rows > 0
                OR c.v_init IS NULL
                OR NOT isfinite(a.used_v)
                OR a.used_v > c.v_init + 1e-6
        )
        """
        coll_cnt = int(con.execute(f"{coll_cte} SELECT COUNT(*) FROM coll_viol").fetchone()[0])
        examples: list[Example] = []
        if coll_cnt > 0:
            for r in con.execute(f"{coll_cte} SELECT coll_id, bad_rows, used_v, v_init FROM coll_viol LIMIT 3").fetchall():
                cid, bad_r, used_v, v_init = r
                got_s = fmt_val(used_v) + (f" ({bad_r} invalid rows)" if bad_r else "")
                exp_s = f"<= {fmt_val(v_init)} + 1e-6" if v_init is not None else "valid coll_id"
                examples.append(Example(pk=fmt_val(cid), col="sum(e_s/m)", got=got_s, expected=exp_s))

        # Part B: per-facility sum(e_s) + sum(covered) <= EAD
        fac_cte = f"""
        WITH fx AS (
            SELECT currency, CAST(to_hkd_rate AS DECIMAL(18,8)) AS rate
            FROM in_ref_fx_rates
            WHERE CAST(as_of_date AS DATE) = DATE '{AS_OF_DATE}'
        ),
        fac_ead AS (
            SELECT
                f.facility_id,
                CAST(
                    CAST(ROUND(CAST(f.drawn_bal AS DECIMAL(28,2)) * fx.rate, 2) AS DECIMAL(24,2))
                    + CAST(ROUND(CAST(f.accrued_int AS DECIMAL(28,2)) * fx.rate, 2) AS DECIMAL(24,2))
                    + CAST(
                        ROUND(
                            CAST(ROUND(CAST(f.undrawn_limit AS DECIMAL(28,2)) * fx.rate, 2) AS DECIMAL(24,2))
                            * CASE f.obs_type
                                WHEN 'UCC' THEN CAST(0.10 AS DECIMAL(4,2))
                                WHEN 'IRREVOCABLE' THEN CAST(0.40 AS DECIMAL(4,2))
                                WHEN 'DIRECT_SUB' THEN CAST(1.00 AS DECIMAL(4,2))
                                ELSE NULL
                              END,
                            2
                        ) AS DECIMAL(24,2)
                    )
                    AS DOUBLE
                ) AS ead
            FROM in_fact_facility f
            LEFT JOIN fx ON f.currency = fx.currency
        ),
        alloc_by_fac AS (
            SELECT
                facility_id,
                SUM(
                    CASE
                        WHEN e_s IS NULL OR NOT isfinite(CAST(e_s AS DOUBLE)) OR CAST(e_s AS DOUBLE) < -1e-12
                        THEN 1 ELSE 0
                    END
                ) AS bad_rows,
                SUM(
                    CASE WHEN e_s IS NOT NULL AND isfinite(CAST(e_s AS DOUBLE)) THEN CAST(e_s AS DOUBLE) ELSE 0.0 END
                ) AS sum_es
            FROM {out_infos['out_alloc'].view_name}
            GROUP BY facility_id
        ),
        guar_by_fac AS (
            SELECT
                facility_id,
                SUM(
                    CASE
                        WHEN covered IS NULL OR NOT isfinite(CAST(covered AS DOUBLE)) OR CAST(covered AS DOUBLE) < -1e-12
                        THEN 1 ELSE 0
                    END
                ) AS bad_rows,
                SUM(
                    CASE WHEN covered IS NOT NULL AND isfinite(CAST(covered AS DOUBLE)) THEN CAST(covered AS DOUBLE) ELSE 0.0 END
                ) AS sum_cov
            FROM {out_infos['out_guar'].view_name}
            WHERE covered IS NULL OR NOT isfinite(CAST(covered AS DOUBLE)) OR CAST(covered AS DOUBLE) != 0.0
            GROUP BY facility_id
        ),
        crm_by_fac AS (
            SELECT
                COALESCE(a.facility_id, g.facility_id) AS facility_id,
                COALESCE(a.bad_rows, 0) + COALESCE(g.bad_rows, 0) AS bad_rows,
                COALESCE(a.sum_es, 0.0) + COALESCE(g.sum_cov, 0.0) AS total_crm
            FROM alloc_by_fac a
            FULL OUTER JOIN guar_by_fac g ON a.facility_id = g.facility_id
        ),
        fac_viol AS (
            SELECT c.facility_id, c.bad_rows, c.total_crm, f.ead
            FROM crm_by_fac c
            LEFT JOIN fac_ead f ON c.facility_id = f.facility_id
            WHERE c.bad_rows > 0
                OR f.ead IS NULL
                OR NOT isfinite(c.total_crm)
                OR c.total_crm > f.ead + 1e-6
        )
        """
        fac_cnt = int(con.execute(f"{fac_cte} SELECT COUNT(*) FROM fac_viol").fetchone()[0])
        if fac_cnt > 0 and len(examples) < 3:
            rem = 3 - len(examples)
            for r in con.execute(
                f"{fac_cte} SELECT facility_id, bad_rows, total_crm, ead FROM fac_viol LIMIT {rem}"
            ).fetchall():
                fid, bad_r, total_crm, ead = r
                got_s = fmt_val(total_crm) + (f" ({bad_r} invalid rows)" if bad_r else "")
                exp_s = f"<= {fmt_val(ead)}" if ead is not None else "valid corporate facility_id"
                examples.append(Example(pk=fmt_val(fid), col="sum(e_s)+sum(covered)", got=got_s, expected=exp_s))

        total_viol = coll_cnt + fac_cnt
        return CheckResult(
            name="collateral_conservation",
            passed=(total_viol == 0),
            mismatches=total_viol,
            elapsed_sec=time.perf_counter() - t0,
            examples=examples,
        )
    except Exception as exc:
        return CheckResult(
            name="collateral_conservation",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=str(exc),
            examples=[Example(pk="collateral_conservation", col="<error>", got=str(exc), expected="OK")],
        )


def approx_eq(got: Any, expected: float, abs_tol: float, rel_tol: float = 0.0) -> bool:
    if got is None:
        return False
    val = float(got)
    if not math.isfinite(val):
        return False
    return abs(val - expected) <= max(abs_tol, rel_tol * abs(expected))


def run_trap2_entangled(
    con: duckdb.DuckDBPyConnection,
    in_status: dict[str, tuple[bool, str | None]],
    g_infos: dict[str, TableInfo],
    o_infos: dict[str, TableInfo],
) -> CheckResult:
    """Trap 2: Entangled collateral pool (150 TF2_ loans x 60 TC2_ collaterals).
    Allocations must match golden answer, and all TF2_ facilities must be present.
    """
    t0 = time.perf_counter()
    where_alloc = "LEFT(facility_id, 4) = 'TF2_' OR LEFT(coll_id, 4) = 'TC2_'"
    res = run_keyed_table_check(
        con,
        "trap2_entangled",
        "out_alloc",
        g_infos["out_alloc"],
        o_infos["out_alloc"],
        ["f_mm", "h_fx", "m", "e_s", "consumed"],
        where_clause=where_alloc,
    )

    # Also verify all TF2_ loans from input are present in out_facility
    in_ok, _ = in_status["fact_facility"]
    fac_ok, fac_err = o_infos["out_facility"].has_valid_cols(["facility_id"])
    if in_ok and fac_ok:
        try:
            miss_rows = con.execute(
                f"""
                SELECT i.facility_id
                FROM in_fact_facility i
                LEFT JOIN {o_infos['out_facility'].view_name} o ON i.facility_id = o.facility_id
                WHERE LEFT(i.facility_id, 4) = 'TF2_' AND o.facility_id IS NULL
                """
            ).fetchall()
            if miss_rows:
                res.mismatches += len(miss_rows)
                res.passed = False
                for r in miss_rows:
                    if len(res.examples) < 3:
                        res.examples.append(
                            Example(pk=fmt_val(r[0]), col="out_facility", got="MISSING", expected="PRESENT")
                        )
        except Exception as exc:
            res.mismatches += 1
            res.passed = False
            if len(res.examples) < 3:
                res.examples.append(Example(pk="TF2_", col="<error>", got=str(exc), expected="OK"))
    elif not fac_ok:
        res.mismatches += 1
        res.passed = False
        if len(res.examples) < 3:
            res.examples.append(
                Example(pk="out_facility", col="<schema>", got=fac_err or "INVALID", expected="VALID")
            )

    res.elapsed_sec = time.perf_counter() - t0
    return res


def run_trap3_fx(con: duckdb.DuckDBPyConnection, out_infos: dict[str, TableInfo]) -> CheckResult:
    """Trap 3: Cross-currency mismatch (TC3 -> TF3).

    Hand calculation per RULES.md §2, §5 and QUESTION.md §3.2:
    - TC3 is USD 1,000,000 cash/financial collateral (H_c = 0%), FX rate = 7.78 HKD/USD:
        V_init = round_half_up(1,000,000 * 7.78, 2) * (1 - 0) = 7,780,000.00 HKD
    - TF3 is HKD loan, currency(TC3) != currency(TF3) => H_fx = 0.08
    - No maturity mismatch => f_mm = 1.0
    - Composite multiplier: m = (1 - H_fx) * f_mm = (1 - 0.08) * 1.0 = 0.92
    - Allocated effective coverage (EAD_rem >= cap):
        e_s = floor_6dp(7,780,000.00 * 0.92) = 7,157,600.00 HKD
    """
    t0 = time.perf_counter()
    info = out_infos["out_alloc"]
    ok, err = info.has_valid_cols(["coll_id", "facility_id", "h_fx", "e_s"])
    if not ok:
        return CheckResult(
            name="trap3_fx",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=err,
            examples=[Example(pk="out_alloc", col="<schema>", got=err or "INVALID", expected="VALID")],
        )

    try:
        rows = con.execute(
            f"""
            SELECT CAST(h_fx AS DOUBLE), CAST(e_s AS DOUBLE)
            FROM {info.view_name}
            WHERE coll_id = 'TC3' AND facility_id = 'TF3'
            """
        ).fetchall()
        mismatches = 0
        examples: list[Example] = []
        if len(rows) != 1:
            mismatches += 1
            examples.append(
                Example(pk="(TC3, TF3)", col="row_count", got=str(len(rows)), expected="1")
            )
        else:
            h_fx, e_s = rows[0]
            if not approx_eq(h_fx, 0.08, 1e-8, 1e-8):
                mismatches += 1
                examples.append(Example(pk="(TC3, TF3)", col="h_fx", got=fmt_val(h_fx), expected="0.08"))
            if not approx_eq(e_s, 7157600.00, 1e-4):
                mismatches += 1
                examples.append(Example(pk="(TC3, TF3)", col="e_s", got=fmt_val(e_s), expected="7157600.00"))
        return CheckResult(
            name="trap3_fx",
            passed=(mismatches == 0),
            mismatches=mismatches,
            elapsed_sec=time.perf_counter() - t0,
            examples=examples,
        )
    except Exception as exc:
        return CheckResult(
            name="trap3_fx",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=str(exc),
            examples=[Example(pk="(TC3, TF3)", col="<error>", got=str(exc), expected="OK")],
        )


def run_trap4_lien(con: duckdb.DuckDBPyConnection, out_infos: dict[str, TableInfo]) -> CheckResult:
    """Trap 4: Multi-lien cumulative LTV (TM4_1 first lien + TM4_2 second lien).

    Hand calculation per RULES.md §2, §7 and QUESTION.md §2.2(4), §4.3(2):
    - Shared property valuation = 10,000,000.00 HKD (regulatory RRE, non-IPRE, HKD/HKD).
    - TM4_1 (lien_rank = 1): drawn = 4,500,000, accrued = 0, undrawn = 0.
        LTV = 4,500,000 / 10,000,000 = 0.45 (<= 50%) => stc_rw = 0.20 (20%).
    - TM4_2 (lien_rank = 2): drawn = 1,000,000, accrued = 0, undrawn = 3,500,000, CCF = 0.10.
        LTV numerator includes lien_rank <= 2 with 100% undrawn:
            (4,500,000 + 1,000,000 + 3,500,000) / 10,000,000 = 9,000,000 / 10,000,000 = 0.90
        80% < LTV <= 90% (non-IPRE) => stc_rw = 0.40 (40%).
        EAD = drawn + accrued + round_half_up(undrawn * CCF, 2)
            = 1,000,000 + 0 + 3,500,000 * 0.10 = 1,350,000.00 HKD.
    """
    t0 = time.perf_counter()
    info = out_infos["out_facility"]
    ok, err = info.has_valid_cols(["facility_id", "ltv", "stc_rw", "ead"])
    if not ok:
        return CheckResult(
            name="trap4_lien",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=err,
            examples=[Example(pk="out_facility", col="<schema>", got=err or "INVALID", expected="VALID")],
        )

    try:
        rows = con.execute(
            f"""
            SELECT facility_id, CAST(ltv AS DOUBLE), CAST(stc_rw AS DOUBLE), TRY_CAST(ead AS DECIMAL(38,6))
            FROM {info.view_name}
            WHERE facility_id IN ('TM4_1', 'TM4_2')
            """
        ).fetchall()
        by_id: dict[str, list[tuple[Any, ...]]] = {"TM4_1": [], "TM4_2": []}
        for r in rows:
            by_id[str(r[0])].append(r)

        mismatches = 0
        examples: list[Example] = []

        def fail(pk: str, col: str, got: Any, exp: str) -> None:
            nonlocal mismatches
            mismatches += 1
            if len(examples) < 3:
                examples.append(Example(pk=pk, col=col, got=fmt_val(got), expected=exp))

        if len(by_id["TM4_1"]) != 1:
            fail("TM4_1", "row_count", len(by_id["TM4_1"]), "1")
        else:
            _, ltv1, rw1, _ = by_id["TM4_1"][0]
            if not approx_eq(ltv1, 0.45, 1e-8, 1e-8):
                fail("TM4_1", "ltv", ltv1, "0.45")
            if not approx_eq(rw1, 0.20, 1e-8, 1e-8):
                fail("TM4_1", "stc_rw", rw1, "0.20")

        if len(by_id["TM4_2"]) != 1:
            fail("TM4_2", "row_count", len(by_id["TM4_2"]), "1")
        else:
            _, ltv2, rw2, ead2 = by_id["TM4_2"][0]
            if not approx_eq(ltv2, 0.90, 1e-8, 1e-8):
                fail("TM4_2", "ltv", ltv2, "0.90")
            if not approx_eq(rw2, 0.40, 1e-8, 1e-8):
                fail("TM4_2", "stc_rw", rw2, "0.40")
            if ead2 is None or ead2 != Decimal("1350000.000000"):
                fail("TM4_2", "ead", ead2, "1350000.000000")

        return CheckResult(
            name="trap4_lien",
            passed=(mismatches == 0),
            mismatches=mismatches,
            elapsed_sec=time.perf_counter() - t0,
            examples=examples,
        )
    except Exception as exc:
        return CheckResult(
            name="trap4_lien",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=str(exc),
            examples=[Example(pk="TM4", col="<error>", got=str(exc), expected="OK")],
        )


def run_trap5_cap(con: duckdb.DuckDBPyConnection, out_infos: dict[str, TableInfo]) -> CheckResult:
    """Trap 5: High-LTV unhedged FX IPRE mortgage capped at 150% (TM5).

    Hand calculation per RULES.md §7 and QUESTION.md §2.2(5), §4.3(2):
    - TM5: regulatory RRE, is_ipre = true, loan_currency = JPY != income_currency = HKD,
      is_fx_hedged = false, LTV = 1.05 (> 100%).
    - IPRE table risk weight for LTV > 100% is 105% (1.05).
    - Unhedged FX currency mismatch multiplier 1.5x:
        1.05 * 1.5 = 1.575 (157.5%)
    - Capped at 150% (1.50):
        stc_rw = min(1.50, 1.575) = 1.50
    """
    t0 = time.perf_counter()
    info = out_infos["out_facility"]
    ok, err = info.has_valid_cols(["facility_id", "ltv", "stc_rw"])
    if not ok:
        return CheckResult(
            name="trap5_cap",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=err,
            examples=[Example(pk="out_facility", col="<schema>", got=err or "INVALID", expected="VALID")],
        )

    try:
        rows = con.execute(
            f"""
            SELECT CAST(ltv AS DOUBLE), CAST(stc_rw AS DOUBLE)
            FROM {info.view_name}
            WHERE facility_id = 'TM5'
            """
        ).fetchall()
        mismatches = 0
        examples: list[Example] = []
        if len(rows) != 1:
            mismatches += 1
            examples.append(Example(pk="TM5", col="row_count", got=str(len(rows)), expected="1"))
        else:
            ltv, rw = rows[0]
            if not approx_eq(ltv, 1.05, 1e-8, 1e-8):
                mismatches += 1
                examples.append(Example(pk="TM5", col="ltv", got=fmt_val(ltv), expected="1.05"))
            if not approx_eq(rw, 1.50, 1e-8, 1e-8):
                mismatches += 1
                examples.append(Example(pk="TM5", col="stc_rw", got=fmt_val(rw), expected="1.50"))
        return CheckResult(
            name="trap5_cap",
            passed=(mismatches == 0),
            mismatches=mismatches,
            elapsed_sec=time.perf_counter() - t0,
            examples=examples,
        )
    except Exception as exc:
        return CheckResult(
            name="trap5_cap",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=str(exc),
            examples=[Example(pk="TM5", col="<error>", got=str(exc), expected="OK")],
        )


def run_trap6_call(con: duckdb.DuckDBPyConnection, out_infos: dict[str, TableInfo]) -> CheckResult:
    """Trap 6: Hidden seller call option veto (TG6).

    Hand calculation per RULES.md §4 and QUESTION.md §2.2(6), §3.1:
    - TG6 has nominal maturity_date ~4 years out, but seller_call_date is 80 days from as_of_date.
    - Effective protection maturity = min(maturity_date, seller_call_date).
    - t_raw = 80 / 365 = 0.219178... years <= 0.25 years, and t_raw < T_raw.
    - Maturity mismatch veto triggers: f_mm = 0, m = (1 - H_fx) * 0 = 0, covered = 0.
    """
    t0 = time.perf_counter()
    info = out_infos["out_guar"]
    ok, err = info.has_valid_cols(["guar_id", "f_mm", "covered"])
    if not ok:
        return CheckResult(
            name="trap6_call",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=err,
            examples=[Example(pk="out_guar", col="<schema>", got=err or "INVALID", expected="VALID")],
        )

    try:
        rows = con.execute(
            f"""
            SELECT CAST(f_mm AS DOUBLE), CAST(covered AS DOUBLE)
            FROM {info.view_name}
            WHERE guar_id = 'TG6'
            """
        ).fetchall()
        mismatches = 0
        examples: list[Example] = []
        if len(rows) != 1:
            mismatches += 1
            examples.append(Example(pk="TG6", col="row_count", got=str(len(rows)), expected="1"))
        else:
            f_mm, covered = rows[0]
            if not approx_eq(f_mm, 0.0, 1e-8):
                mismatches += 1
                examples.append(Example(pk="TG6", col="f_mm", got=fmt_val(f_mm), expected="0.0"))
            if not approx_eq(covered, 0.0, 1e-4):
                mismatches += 1
                examples.append(Example(pk="TG6", col="covered", got=fmt_val(covered), expected="0.0"))
        return CheckResult(
            name="trap6_call",
            passed=(mismatches == 0),
            mismatches=mismatches,
            elapsed_sec=time.perf_counter() - t0,
            examples=examples,
        )
    except Exception as exc:
        return CheckResult(
            name="trap6_call",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=str(exc),
            examples=[Example(pk="TG6", col="<error>", got=str(exc), expected="OK")],
        )


def run_trap7_orig(
    con: duckdb.DuckDBPyConnection,
    out_infos: dict[str, TableInfo],
    phase: int,
) -> CheckResult:
    """Trap 7: Original maturity < 1 year under maturity mismatch (TC7 -> TF7).

    Hand calculation per RULES.md §2.5, §3, §4, §10 and QUESTION.md §2.2(7), §3.1:
    - TC7 (deposit collateral) has t_orig = 10 months < 1.0 year, t_raw = 8 months (> 0.25y),
      while TF7 has T_raw = 2.0 years.
    - Since t_raw < T_raw and t_orig < 1.0 => veto: f_mm = 0 => m = 0 => E_S = 0.
    - Per RULES.md §2.5 ("E_S = 0 的配對不輸出"), TC7 must have 0 rows in out_alloc.
    - TF7 (SENIOR NON_FIN_CORP, no collateral allocated) has E_U = EAD, so lgd_star = LGD_U:
        Phase 1: lgd_star = 0.40
        Phase 2: lgd_star = 0.42 (RULES.md §10)
    """
    t0 = time.perf_counter()
    alloc_ok, alloc_err = out_infos["out_alloc"].has_valid_cols(["coll_id"])
    fac_ok, fac_err = out_infos["out_facility"].has_valid_cols(["facility_id", "lgd_star"])
    if not alloc_ok or not fac_ok:
        err = alloc_err or fac_err
        tbl = "out_alloc" if not alloc_ok else "out_facility"
        return CheckResult(
            name="trap7_orig",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=err,
            examples=[Example(pk=tbl, col="<schema>", got=err or "INVALID", expected="VALID")],
        )

    expected_lgd = 0.42 if phase == 2 else 0.40
    try:
        mismatches = 0
        examples: list[Example] = []

        tc7_cnt = int(
            con.execute(
                f"SELECT COUNT(*) FROM {out_infos['out_alloc'].view_name} WHERE coll_id = 'TC7'"
            ).fetchone()[0]
        )
        if tc7_cnt != 0:
            mismatches += tc7_cnt
            examples.append(Example(pk="TC7", col="out_alloc.row_count", got=str(tc7_cnt), expected="0"))

        tf7_rows = con.execute(
            f"SELECT CAST(lgd_star AS DOUBLE) FROM {out_infos['out_facility'].view_name} WHERE facility_id = 'TF7'"
        ).fetchall()
        if len(tf7_rows) != 1:
            mismatches += 1
            examples.append(Example(pk="TF7", col="row_count", got=str(len(tf7_rows)), expected="1"))
        else:
            lgd_star = tf7_rows[0][0]
            if not approx_eq(lgd_star, expected_lgd, 1e-8, 1e-8):
                mismatches += 1
                examples.append(
                    Example(pk="TF7", col="lgd_star", got=fmt_val(lgd_star), expected=f"{expected_lgd:.2f}")
                )

        return CheckResult(
            name="trap7_orig",
            passed=(mismatches == 0),
            mismatches=mismatches,
            elapsed_sec=time.perf_counter() - t0,
            examples=examples,
        )
    except Exception as exc:
        return CheckResult(
            name="trap7_orig",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=str(exc),
            examples=[Example(pk="TC7/TF7", col="<error>", got=str(exc), expected="OK")],
        )


def run_trap8_dirty(
    con: duckdb.DuckDBPyConnection,
    out_infos: dict[str, TableInfo],
    phase: int,
) -> CheckResult:
    """Trap 8: Boundary & dirty data cases (TF8A, TF8B, TF8C, TF8D, TG8E).

    Hand calculation per RULES.md §3, §6, §10 and QUESTION.md §2.2(8):
    - TF8A: non-sovereign with pd_raw = 0.0001 (< 0.05% floor) =>
        pd_eff = max(0.0001, 0.0005) = 0.0005.
    - TF8B: is_default = true (with stale pd_raw < 1), SENIOR NON_FIN_CORP, unsecured EAD = 10,000,000 =>
        asset_class = 'DEFAULTED', pd_eff = 1.0, K = 0 => irb_rwa = 0.0,
        EL = LGD_U * EAD:
            Phase 1: 0.40 * 10,000,000 = 4,000,000.00
            Phase 2: 0.42 * 10,000,000 = 4,200,000.00
    - TF8C, TF8D: annual_sales_hkd is NULL or <= 0 =>
        not in (0, 500,000,000], so asset_class = 'LARGE_CORP'.
    - TG8E: guarantor FIRB risk weight >= borrower FIRB risk weight (worse rating) =>
        negative substitution rejected => covered = 0.0.
    """
    t0 = time.perf_counter()
    fac_ok, fac_err = out_infos["out_facility"].has_valid_cols(
        ["facility_id", "asset_class", "pd_eff", "irb_rwa", "el"]
    )
    guar_ok, guar_err = out_infos["out_guar"].has_valid_cols(["guar_id", "covered"])
    if not fac_ok or not guar_ok:
        err = fac_err or guar_err
        tbl = "out_facility" if not fac_ok else "out_guar"
        return CheckResult(
            name="trap8_dirty",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=err,
            examples=[Example(pk=tbl, col="<schema>", got=err or "INVALID", expected="VALID")],
        )

    expected_el = 4200000.0 if phase == 2 else 4000000.0
    try:
        fac_rows = con.execute(
            f"""
            SELECT facility_id, asset_class, CAST(pd_eff AS DOUBLE), CAST(irb_rwa AS DOUBLE), CAST(el AS DOUBLE)
            FROM {out_infos['out_facility'].view_name}
            WHERE facility_id IN ('TF8A', 'TF8B', 'TF8C', 'TF8D')
            """
        ).fetchall()
        by_id: dict[str, list[tuple[Any, ...]]] = {k: [] for k in ("TF8A", "TF8B", "TF8C", "TF8D")}
        for r in fac_rows:
            by_id[str(r[0])].append(r)

        guar_rows = con.execute(
            f"SELECT CAST(covered AS DOUBLE) FROM {out_infos['out_guar'].view_name} WHERE guar_id = 'TG8E'"
        ).fetchall()

        mismatches = 0
        examples: list[Example] = []

        def fail(pk: str, col: str, got: Any, exp: str) -> None:
            nonlocal mismatches
            mismatches += 1
            if len(examples) < 3:
                examples.append(Example(pk=pk, col=col, got=fmt_val(got), expected=exp))

        # TF8A
        if len(by_id["TF8A"]) != 1:
            fail("TF8A", "row_count", len(by_id["TF8A"]), "1")
        else:
            _, _, pd_eff, _, _ = by_id["TF8A"][0]
            if not approx_eq(pd_eff, 0.0005, 1e-8, 1e-8):
                fail("TF8A", "pd_eff", pd_eff, "0.0005")

        # TF8B
        if len(by_id["TF8B"]) != 1:
            fail("TF8B", "row_count", len(by_id["TF8B"]), "1")
        else:
            _, ac, pd_eff, irb_rwa, el = by_id["TF8B"][0]
            if ac != "DEFAULTED":
                fail("TF8B", "asset_class", ac, "DEFAULTED")
            if not approx_eq(pd_eff, 1.0, 1e-8, 1e-8):
                fail("TF8B", "pd_eff", pd_eff, "1.0")
            if not approx_eq(irb_rwa, 0.0, 1e-4):
                fail("TF8B", "irb_rwa", irb_rwa, "0.0")
            if not approx_eq(el, expected_el, 1e-4, 1e-8):
                fail("TF8B", "el", el, f"{expected_el:.2f}")

        # TF8C & TF8D
        for fid in ("TF8C", "TF8D"):
            if len(by_id[fid]) != 1:
                fail(fid, "row_count", len(by_id[fid]), "1")
            else:
                ac = by_id[fid][0][1]
                if ac != "LARGE_CORP":
                    fail(fid, "asset_class", ac, "LARGE_CORP")

        # TG8E
        if len(guar_rows) != 1:
            fail("TG8E", "row_count", len(guar_rows), "1")
        else:
            covered = guar_rows[0][0]
            if not approx_eq(covered, 0.0, 1e-4):
                fail("TG8E", "covered", covered, "0.0")

        return CheckResult(
            name="trap8_dirty",
            passed=(mismatches == 0),
            mismatches=mismatches,
            elapsed_sec=time.perf_counter() - t0,
            examples=examples,
        )
    except Exception as exc:
        return CheckResult(
            name="trap8_dirty",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=str(exc),
            examples=[Example(pk="TF8/TG8E", col="<error>", got=str(exc), expected="OK")],
        )


def run_trap1_skew(
    con: duckdb.DuckDBPyConnection,
    in_status: dict[str, tuple[bool, str | None]],
    g_infos: dict[str, TableInfo],
    o_infos: dict[str, TableInfo],
) -> CheckResult:
    """Trap 1: Top 0.1% mega-groups — all facilities present in output and EAD matches golden."""
    t0 = time.perf_counter()
    for req_in in ("dim_obligor", "fact_facility"):
        ok, err = in_status[req_in]
        if not ok:
            return CheckResult(
                name="trap1_skew",
                passed=False,
                mismatches=1,
                elapsed_sec=time.perf_counter() - t0,
                error=f"input error: {err}",
                examples=[Example(pk=req_in, col="<input>", got=err or "MISSING", expected="VALID")],
            )

    g_ok, g_err = g_infos["out_facility"].has_valid_cols(["facility_id", "ead"])
    if not g_ok:
        return CheckResult(
            name="trap1_skew",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=f"golden error: {g_err}",
            examples=[Example(pk="out_facility", col="<golden>", got=g_err or "INVALID", expected="VALID")],
        )
    o_ok, o_err = o_infos["out_facility"].has_valid_cols(["facility_id", "ead"])
    if not o_ok:
        return CheckResult(
            name="trap1_skew",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=o_err,
            examples=[Example(pk="out_facility", col="<schema>", got=o_err or "INVALID", expected="VALID")],
        )

    try:
        skew_cte = f"""
        WITH total_grps AS (
            SELECT GREATEST(1, CAST(CEIL(COUNT(DISTINCT group_id) * 0.001) AS BIGINT)) AS k
            FROM in_dim_obligor
        ),
        fac_groups AS (
            SELECT f.facility_id, o.group_id
            FROM in_fact_facility f
            JOIN in_dim_obligor o ON f.obligor_id = o.obligor_id
        ),
        ranked_grps AS (
            SELECT
                group_id,
                ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC, group_id ASC) AS rn
            FROM fac_groups
            GROUP BY group_id
        ),
        top_grps AS (
            SELECT r.group_id
            FROM ranked_grps r, total_grps t
            WHERE r.rn <= t.k
        ),
        skew_facs AS (
            SELECT fg.facility_id
            FROM fac_groups fg
            JOIN top_grps tg ON fg.group_id = tg.group_id
        ),
        g_sub AS (
            SELECT g.facility_id, TRY_CAST(g.ead AS DECIMAL(38,6)) AS g_ead
            FROM {g_infos['out_facility'].view_name} g
            JOIN skew_facs s ON g.facility_id = s.facility_id
        ),
        o_sub AS (
            SELECT
                o.facility_id,
                TRY_CAST(o.ead AS DECIMAL(38,6)) AS o_ead,
                COUNT(*) OVER (PARTITION BY o.facility_id) AS o_cnt
            FROM {o_infos['out_facility'].view_name} o
            JOIN skew_facs s ON o.facility_id = s.facility_id
        ),
        o_dedup AS (
            SELECT facility_id, MIN(o_ead) AS o_ead, MAX(o_ead) AS o_ead_max, MAX(o_cnt) AS o_cnt
            FROM o_sub
            GROUP BY facility_id
        ),
        diff AS (
            SELECT
                s.facility_id,
                g.g_ead,
                o.o_ead,
                o.o_ead_max,
                o.o_cnt
            FROM skew_facs s
            LEFT JOIN g_sub g ON s.facility_id = g.facility_id
            LEFT JOIN o_dedup o ON s.facility_id = o.facility_id
            WHERE o.facility_id IS NULL
                OR g.facility_id IS NULL
                OR o.o_cnt > 1
                OR o.o_ead IS NULL
                OR o.o_ead IS DISTINCT FROM g.g_ead
                OR o.o_ead_max IS DISTINCT FROM g.g_ead
        )
        """
        skew_total = int(con.execute(f"{skew_cte} SELECT COUNT(*) FROM skew_facs").fetchone()[0])
        if skew_total == 0:
            return CheckResult(
                name="trap1_skew",
                passed=False,
                mismatches=1,
                elapsed_sec=time.perf_counter() - t0,
                error="no corporate facilities found in top 0.1% groups",
                examples=[Example(pk="top_0.1%", col="row_count", got="0", expected=">0")],
            )

        bad_cnt = int(con.execute(f"{skew_cte} SELECT COUNT(*) FROM diff").fetchone()[0])
        examples: list[Example] = []
        if bad_cnt > 0:
            for r in con.execute(
                f"{skew_cte} SELECT facility_id, g_ead, o_ead, o_cnt FROM diff LIMIT 3"
            ).fetchall():
                fid, g_ead, o_ead, o_cnt = r
                if o_cnt is None:
                    examples.append(
                        Example(pk=fmt_val(fid), col="ead", got="MISSING", expected=fmt_val(g_ead))
                    )
                elif o_cnt > 1:
                    examples.append(
                        Example(pk=fmt_val(fid), col="row_count", got=str(o_cnt), expected="1")
                    )
                else:
                    examples.append(
                        Example(pk=fmt_val(fid), col="ead", got=fmt_val(o_ead), expected=fmt_val(g_ead))
                    )

        return CheckResult(
            name="trap1_skew",
            passed=(bad_cnt == 0),
            mismatches=bad_cnt,
            elapsed_sec=time.perf_counter() - t0,
            examples=examples,
        )
    except Exception as exc:
        return CheckResult(
            name="trap1_skew",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=str(exc),
            examples=[Example(pk="trap1_skew", col="<error>", got=str(exc), expected="OK")],
        )


def run_trace_check(
    con: duckdb.DuckDBPyConnection,
    project_dir: Path,
    in_dir: Path,
    out_dir: Path,
    g_infos: dict[str, TableInfo],
) -> CheckResult:
    """Check 9: Audit trace command from <project>/commands.json on 3 fixed-seed non-empty cells."""
    t0 = time.perf_counter()
    cmd_file = project_dir / "commands.json"
    if not cmd_file.is_file():
        return CheckResult(
            name="trace",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=f"missing {cmd_file}",
            examples=[Example(pk="commands.json", col="trace", got="MISSING", expected="JSON with trace")],
        )

    try:
        cmd_cfg = json.loads(cmd_file.read_text(encoding="utf-8"))
        trace_tpl = cmd_cfg.get("trace")
        if not trace_tpl:
            raise ValueError("'trace' key is missing or empty in commands.json")
    except Exception as exc:
        return CheckResult(
            name="trace",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=f"invalid commands.json: {exc}",
            examples=[Example(pk="commands.json", col="trace", got=str(exc), expected="valid command")],
        )

    for tbl, req_cols in [
        ("rpt_mabs3_iiic_summary", ["asset_class", "pd_band", "ead"]),
        ("out_portion", ["facility_id", "portion_id", "asset_class", "pd_band", "ead"]),
        ("out_alloc", ["coll_id", "facility_id", "e_s", "f_mm"]),
    ]:
        ok, err = g_infos[tbl].has_valid_cols(req_cols)
        if not ok:
            return CheckResult(
                name="trace",
                passed=False,
                mismatches=1,
                elapsed_sec=time.perf_counter() - t0,
                error=f"golden error: {err}",
                examples=[Example(pk=tbl, col="<golden>", got=err or "INVALID", expected="VALID")],
            )

    try:
        cells = con.execute(
            f"""
            SELECT asset_class, pd_band, TRY_CAST(ead AS DECIMAL(38,6)) AS cell_ead
            FROM {g_infos['rpt_mabs3_iiic_summary'].view_name}
            WHERE TRY_CAST(ead AS DECIMAL(38,6)) > 0
            ORDER BY asset_class ASC, pd_band ASC
            """
        ).fetchall()
    except Exception as exc:
        return CheckResult(
            name="trace",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error=f"failed to query golden report_iiic: {exc}",
            examples=[Example(pk="rpt_mabs3_iiic_summary", col="<golden>", got=str(exc), expected="OK")],
        )

    if not cells:
        return CheckResult(
            name="trace",
            passed=False,
            mismatches=1,
            elapsed_sec=time.perf_counter() - t0,
            error="no non-empty cells in golden rpt_mabs3_iiic_summary",
            examples=[Example(pk="rpt_mabs3_iiic_summary", col="cells", got="0", expected=">=1")],
        )

    rng = random.Random(42)
    sampled = rng.sample(cells, min(3, len(cells)))

    in_abs = str(in_dir.resolve())
    out_abs = str(out_dir.resolve())
    proj_abs = str(project_dir.resolve())

    total_mismatches = 0
    examples: list[Example] = []

    def add_ex(pk: str, col: str, got: str, exp: str) -> None:
        if len(examples) < 3:
            examples.append(Example(pk=pk, col=col, got=got, expected=exp))

    for asset_class, pd_band, cell_ead in sampled:
        cell_tag = f"{asset_class}|{pd_band}"
        tmp_path: str | None = None
        try:
            with tempfile.NamedTemporaryFile(mode="wb", suffix=".csv", delete=False) as tmp_f:
                tmp_path = tmp_f.name

            if isinstance(trace_tpl, list):
                cmd_list = [
                    str(part)
                    .replace("{in}", in_abs)
                    .replace("{out}", out_abs)
                    .replace("{asset_class}", str(asset_class))
                    .replace("{pd_band}", str(pd_band))
                    for part in trace_tpl
                ]
                with open(tmp_path, "wb") as out_f:
                    proc = subprocess.run(
                        cmd_list,
                        shell=False,
                        cwd=proj_abs,
                        stdout=out_f,
                        stderr=subprocess.PIPE,
                        timeout=300,
                    )
            else:
                cmd_str = (
                    str(trace_tpl)
                    .replace("{in}", shlex.quote(in_abs))
                    .replace("{out}", shlex.quote(out_abs))
                    .replace("{asset_class}", shlex.quote(str(asset_class)))
                    .replace("{pd_band}", shlex.quote(str(pd_band)))
                )
                with open(tmp_path, "wb") as out_f:
                    proc = subprocess.run(
                        cmd_str,
                        shell=True,
                        cwd=proj_abs,
                        stdout=out_f,
                        stderr=subprocess.PIPE,
                        timeout=300,
                    )

            if proc.returncode != 0:
                stderr_txt = proc.stderr.decode("utf-8", errors="replace").strip().splitlines()
                tail = stderr_txt[-1] if stderr_txt else f"exit code {proc.returncode}"
                total_mismatches += 1
                add_ex(cell_tag, "exit_code", f"{proc.returncode} ({tail[:120]})", "0")
                continue

            # Validate CSV header
            with open(tmp_path, "r", encoding="utf-8-sig", newline="") as f:
                reader = csv.reader(f)
                header = next(reader, None)

            if not header:
                total_mismatches += 1
                add_ex(cell_tag, "header", "EMPTY", ",".join(TRACE_EXPECTED_COLS))
                continue

            header_clean = [h.strip() for h in header]
            if len(header_clean) != len(TRACE_EXPECTED_COLS) or set(header_clean) != set(TRACE_EXPECTED_COLS):
                total_mismatches += 1
                add_ex(cell_tag, "header", ",".join(header_clean), ",".join(TRACE_EXPECTED_COLS))
                continue

            col_spec = ", ".join(f"{sql_quote(c)}: 'VARCHAR'" for c in header_clean)
            con.execute(
                f"""
                CREATE OR REPLACE TEMP VIEW __trace_raw AS
                SELECT * FROM read_csv(
                    {sql_quote(tmp_path)},
                    delim=',',
                    header=true,
                    quote='"',
                    escape='"',
                    auto_detect=false,
                    columns={{{col_spec}}}
                )
                """
            )
            con.execute(
                """
                CREATE OR REPLACE TEMP VIEW __trace_act AS
                SELECT
                    NULLIF(facility_id, '') AS facility_id,
                    NULLIF(portion_id, '') AS portion_id,
                    NULLIF(portion_ead, '') AS portion_ead_raw,
                    TRY_CAST(NULLIF(portion_ead, '') AS DECIMAL(38,6)) AS portion_ead,
                    NULLIF(coll_id, '') AS coll_id,
                    NULLIF(e_s, '') AS e_s_raw,
                    TRY_CAST(NULLIF(e_s, '') AS DOUBLE) AS e_s,
                    NULLIF(f_mm, '') AS f_mm_raw,
                    TRY_CAST(NULLIF(f_mm, '') AS DOUBLE) AS f_mm
                FROM __trace_raw
                """
            )

            # 1. Check deduplicated portion_ead sum equals cell_ead and consistency within (facility_id, portion_id)
            sum_row = con.execute(
                """
                WITH per_port AS (
                    SELECT
                        facility_id,
                        portion_id,
                        COUNT(DISTINCT portion_ead) AS n_ead,
                        SUM(CASE WHEN portion_ead IS NULL THEN 1 ELSE 0 END) AS n_bad_ead,
                        MIN(portion_ead) AS p_ead
                    FROM __trace_act
                    GROUP BY facility_id, portion_id
                )
                SELECT
                    COALESCE(SUM(CASE WHEN facility_id IS NULL OR portion_id IS NULL OR n_bad_ead > 0 OR n_ead != 1 THEN 1 ELSE 0 END), 0) AS bad_ports,
                    COALESCE(SUM(p_ead), CAST(0 AS DECIMAL(38,6))) AS sum_ead
                FROM per_port
                """
            ).fetchone()
            bad_ports, sum_ead = int(sum_row[0]), sum_row[1]
            if bad_ports > 0:
                total_mismatches += bad_ports
                add_ex(cell_tag, "portion_ead", f"{bad_ports} inconsistent/null portions", "consistent DECIMAL")
            if sum_ead != cell_ead:
                total_mismatches += 1
                add_ex(cell_tag, "sum(dedup portion_ead)", fmt_val(sum_ead), fmt_val(cell_ead))

            # 2. Full row-level verification against golden (facility_id, portion_id, portion_ead, coll_id, e_s, f_mm)
            ac_q = sql_quote(str(asset_class))
            pb_q = sql_quote(str(pd_band))
            con.execute(
                f"""
                CREATE OR REPLACE TEMP VIEW __trace_exp AS
                SELECT
                    p.facility_id,
                    p.portion_id,
                    TRY_CAST(p.ead AS DECIMAL(38,6)) AS portion_ead,
                    CASE WHEN p.portion_id = 'OWN' THEN a.coll_id ELSE NULL END AS coll_id,
                    CASE WHEN p.portion_id = 'OWN' THEN CAST(a.e_s AS DOUBLE) ELSE NULL END AS e_s,
                    CASE WHEN p.portion_id = 'OWN' THEN CAST(a.f_mm AS DOUBLE) ELSE NULL END AS f_mm
                FROM {g_infos['out_portion'].view_name} p
                LEFT JOIN {g_infos['out_alloc'].view_name} a
                    ON p.portion_id = 'OWN' AND p.facility_id = a.facility_id
                WHERE p.asset_class = {ac_q} AND p.pd_band = {pb_q}
                """
            )

            m_ead = "(g.portion_ead IS DISTINCT FROM o.portion_ead OR (o.portion_ead_raw IS NOT NULL AND o.portion_ead IS NULL))"
            m_es = (
                "((g.e_s IS NULL) != (o.e_s_raw IS NULL) "
                "OR (g.e_s IS NOT NULL AND (o.e_s IS NULL OR NOT isfinite(o.e_s) "
                "OR NOT isfinite(g.e_s) OR ABS(o.e_s - g.e_s) > 1e-4)))"
            )
            m_fmm = (
                "((g.f_mm IS NULL) != (o.f_mm_raw IS NULL) "
                "OR (g.f_mm IS NOT NULL AND (o.f_mm IS NULL OR NOT isfinite(o.f_mm) "
                "OR NOT isfinite(g.f_mm) OR ABS(o.f_mm - g.f_mm) > GREATEST(1e-8, 1e-8 * ABS(g.f_mm)))))"
            )

            join_cte = """
            WITH g_rn AS (
                SELECT
                    *,
                    1 AS __present,
                    ROW_NUMBER() OVER (
                        PARTITION BY facility_id, portion_id, coll_id
                        ORDER BY e_s, f_mm
                    ) AS __rn
                FROM __trace_exp
            ),
            o_rn AS (
                SELECT
                    *,
                    1 AS __present,
                    ROW_NUMBER() OVER (
                        PARTITION BY facility_id, portion_id, coll_id
                        ORDER BY e_s, f_mm
                    ) AS __rn
                FROM __trace_act
            )
            """
            join_from = """
            FROM g_rn g
            FULL OUTER JOIN o_rn o
                ON (g.facility_id IS NOT DISTINCT FROM o.facility_id)
                AND (g.portion_id IS NOT DISTINCT FROM o.portion_id)
                AND (g.coll_id IS NOT DISTINCT FROM o.coll_id)
                AND g.__rn = o.__rn
            """
            any_diff = f"(g.__present IS NULL OR o.__present IS NULL OR {m_ead} OR {m_es} OR {m_fmm})"
            row_diff_cnt = int(
                con.execute(
                    f"{join_cte} SELECT COALESCE(SUM(CASE WHEN {any_diff} THEN 1 ELSE 0 END), 0) {join_from}"
                ).fetchone()[0]
            )
            if row_diff_cnt > 0:
                total_mismatches += row_diff_cnt
                if len(examples) < 3:
                    rem = 3 - len(examples)
                    diff_rows = con.execute(
                        f"""
                        {join_cte}
                        SELECT
                            g.__present IS NOT NULL,
                            o.__present IS NOT NULL,
                            COALESCE(g.facility_id, o.facility_id),
                            COALESCE(g.portion_id, o.portion_id),
                            COALESCE(g.coll_id, o.coll_id),
                            ({m_ead}), o.portion_ead_raw, g.portion_ead,
                            ({m_es}), o.e_s_raw, g.e_s,
                            ({m_fmm}), o.f_mm_raw, g.f_mm
                        {join_from}
                        WHERE {any_diff}
                        LIMIT {rem}
                        """
                    ).fetchall()
                    for dr in diff_rows:
                        g_has, o_has, fid, pid, cid = dr[0], dr[1], dr[2], dr[3], dr[4]
                        pk_s = f"{cell_tag}:({fmt_val(fid)},{fmt_val(pid)},{fmt_val(cid)})"
                        if g_has and not o_has:
                            add_ex(pk_s, "<row>", "MISSING", "PRESENT")
                        elif o_has and not g_has:
                            add_ex(pk_s, "<row>", "EXTRA", "ABSENT")
                        elif dr[5]:
                            add_ex(pk_s, "portion_ead", fmt_val(dr[6]), fmt_val(dr[7]))
                        elif dr[8]:
                            add_ex(pk_s, "e_s", fmt_val(dr[9]), fmt_val(dr[10]))
                        elif dr[11]:
                            add_ex(pk_s, "f_mm", fmt_val(dr[12]), fmt_val(dr[13]))
        except subprocess.TimeoutExpired:
            total_mismatches += 1
            add_ex(cell_tag, "timeout", ">300s", "<=300s")
        except Exception as exc:
            total_mismatches += 1
            add_ex(cell_tag, "<error>", str(exc), "OK")
        finally:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

    return CheckResult(
        name="trace",
        passed=(total_mismatches == 0),
        mismatches=total_mismatches,
        elapsed_sec=time.perf_counter() - t0,
        examples=examples,
    )


def print_result(res: CheckResult) -> None:
    status = "PASS" if res.passed else "FAIL"
    print(f"{status} {res.name} {res.mismatches}")
    if not res.passed:
        if res.examples:
            for ex in res.examples[:3]:
                print(f"  pk={ex.pk} col={ex.col} got={ex.got} expected={ex.expected}")
        elif res.error:
            print(f"  error={res.error}")


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Grade HKMA 2025 BCR Credit RWA outputs.")
    parser.add_argument("--in", dest="in_dir", required=True, help="Input parquet directory")
    parser.add_argument("--golden", dest="golden_dir", required=True, help="Golden answer directory")
    parser.add_argument("--out", dest="out_dir", required=True, help="Output directory of the program")
    parser.add_argument("--phase", type=int, default=1, choices=[1, 2], help="Regulatory phase (1 or 2)")
    parser.add_argument("--json", dest="json_path", default=None, help="Optional JSON report output file")
    parser.add_argument("--project", dest="project_dir", default=None, help="Optional project directory for trace check")
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    t_start = time.perf_counter()

    in_dir = Path(args.in_dir)
    golden_dir = Path(args.golden_dir)
    out_dir = Path(args.out_dir)
    phase: int = args.phase

    con = duckdb.connect(":memory:")

    # Register inputs, golden outputs, and the program's outputs
    in_status = register_inputs(con, in_dir)

    g_infos: dict[str, TableInfo] = {}
    for tbl in OUTPUT_SPECS:
        g_infos[tbl] = register_and_inspect_output(con, golden_dir, "g", tbl, check_pk=False)

    t_schema = time.perf_counter()
    o_infos: dict[str, TableInfo] = {}
    for tbl in OUTPUT_SPECS:
        o_infos[tbl] = register_and_inspect_output(con, out_dir, "o", tbl, check_pk=True)
    schema_elapsed = time.perf_counter() - t_schema

    results: list[CheckResult] = []

    # 1. Schema
    results.append(run_schema_check(o_infos, schema_elapsed))

    # 2. Facility checks (combined single FULL OUTER JOIN when complete)
    results.extend(run_facility_checks(con, g_infos["out_facility"], o_infos["out_facility"]))

    # 3. Portion
    results.append(
        run_keyed_table_check(
            con,
            "portion",
            "out_portion",
            g_infos["out_portion"],
            o_infos["out_portion"],
            ["asset_class", "pd_band", "pd", "lgd", "ead", "irb_rwa", "el"],
        )
    )

    # 4. Alloc & Guar
    results.append(
        run_keyed_table_check(
            con,
            "alloc",
            "out_alloc",
            g_infos["out_alloc"],
            o_infos["out_alloc"],
            ["f_mm", "h_fx", "m", "e_s", "consumed"],
        )
    )
    results.append(
        run_keyed_table_check(
            con,
            "guar",
            "out_guar",
            g_infos["out_guar"],
            o_infos["out_guar"],
            ["facility_id", "guarantor_id", "f_mm", "h_fx", "m", "covered"],
        )
    )

    # 5. Reports
    results.append(
        run_keyed_table_check(
            con,
            "report_iiic",
            "rpt_mabs3_iiic_summary",
            g_infos["rpt_mabs3_iiic_summary"],
            o_infos["rpt_mabs3_iiic_summary"],
            ["ead", "avg_pd", "avg_lgd", "el", "irb_rwa"],
        )
    )
    results.append(
        run_single_row_report_check(
            con,
            "report_floor",
            "rpt_output_floor_check",
            g_infos["rpt_output_floor_check"],
            o_infos["rpt_output_floor_check"],
        )
    )
    results.append(
        run_single_row_report_check(
            con,
            "report_elep",
            "rpt_el_ep_reconcile",
            g_infos["rpt_el_ep_reconcile"],
            o_infos["rpt_el_ep_reconcile"],
        )
    )
    results.append(
        run_keyed_table_check(
            con,
            "report_stc",
            "rpt_stc_summary",
            g_infos["rpt_stc_summary"],
            o_infos["rpt_stc_summary"],
            ["risk_weight", "ead", "stc_rwa"],
        )
    )

    # 6. EAD conservation
    results.append(run_ead_conservation_check(con, in_status, o_infos))

    # 7. Collateral conservation
    results.append(run_collateral_conservation_check(con, in_status, o_infos, phase))

    # 8. Traps
    results.append(run_trap2_entangled(con, in_status, g_infos, o_infos))
    results.append(run_trap3_fx(con, o_infos))
    results.append(run_trap4_lien(con, o_infos))
    results.append(run_trap5_cap(con, o_infos))
    results.append(run_trap6_call(con, o_infos))
    results.append(run_trap7_orig(con, o_infos, phase))
    results.append(run_trap8_dirty(con, o_infos, phase))
    results.append(run_trap1_skew(con, in_status, g_infos, o_infos))

    # 9. Trace (only when --project is provided)
    if args.project_dir:
        results.append(run_trace_check(con, Path(args.project_dir), in_dir, out_dir, g_infos))

    total_elapsed = time.perf_counter() - t_start

    for res in results:
        print_result(res)

    passed = sum(1 for r in results if r.passed)
    total = len(results)
    print(f"SCORE {passed}/{total}")

    if args.json_path:
        payload = {
            "phase": phase,
            "passed": passed,
            "total": total,
            "all_passed": (passed == total),
            "elapsed_sec": round(total_elapsed, 6),
            "checks": [r.to_dict() for r in results],
        }
        out_json = Path(args.json_path)
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
            encoding="utf-8",
        )

    con.close()
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
