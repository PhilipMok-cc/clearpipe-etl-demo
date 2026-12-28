#!/usr/bin/env python3
"""Synthetic HKMA 2025 BCR Credit RWA benchmark data generator.

Generates 9 deterministic Parquet tables (zstd, ~1M rows per row group)
and manifest.json for S (100k), M (10M), and L (100M) facility scales.
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import math
from collections import deque
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

# ---------------------------------------------------------------------------
# Constants & Reference Definitions
# ---------------------------------------------------------------------------

AS_OF_DATE = datetime.date(2025, 12, 31)
EPOCH_DATE = datetime.date(1970, 1, 1)
AS_OF_DAYS = (AS_OF_DATE - EPOCH_DATE).days  # 20453
ROW_GROUP_SIZE = 1_000_000

CURRENCIES = ("HKD", "USD", "CNY", "EUR", "JPY", "GBP")
CURR_PROBS = np.array([0.60, 0.20, 0.10, 0.04, 0.04, 0.02], dtype=np.float64)
CURR_CDF = np.cumsum(CURR_PROBS)
CURR_CDF[-1] = 1.0

FX_RATES_STR = {
    "HKD": "1.00000000",
    "USD": "7.78000000",
    "CNY": "1.11000000",
    "EUR": "9.13000000",
    "JPY": "0.04970000",
    "GBP": "10.46000000",
}
FX_RATES_FLOAT = np.array([float(FX_RATES_STR[c]) for c in CURRENCIES], dtype=np.float64)
FX_RATES_E8 = np.array(
    [int(Decimal(FX_RATES_STR[c]) * Decimal("100000000")) for c in CURRENCIES],
    dtype=np.int64,
)
FX_RATES_DEC = {c: Decimal(FX_RATES_STR[c]) for c in CURRENCIES}
# Minimum drawn_bal in currency cents so round_half_up(drawn * rate, 2) >= 10,000.00 HKD
MIN_DRAWN_CCY_CENTS = np.array(
    [int(math.ceil(10_000.0 / float(FX_RATES_STR[c]) * 100.0)) for c in CURRENCIES],
    dtype=np.int64,
)

OBLIGOR_TYPES = ("SOV", "BANK", "FIN_CORP", "NON_FIN_CORP")
OB_TYPE_CDF = np.array([0.02, 0.08, 0.16, 1.00], dtype=np.float64)

OBS_TYPES = ("UCC", "IRREVOCABLE", "DIRECT_SUB")
OBS_TYPE_CDF = np.array([0.30, 0.85, 1.00], dtype=np.float64)
OBS_CCF_FLOAT = np.array([0.10, 0.40, 1.00], dtype=np.float64)
OBS_CCF_DEC = {"UCC": Decimal("0.10"), "IRREVOCABLE": Decimal("0.40"), "DIRECT_SUB": Decimal("1.00")}

SENIORITIES = ("SENIOR", "SUB")

COLL_TYPES_ALL = ("CASH", "FIN_EQUITY", "RRE", "CRE", "OTHER_PHYSICAL")
COLL_TYPE_CDF_P1 = np.array([0.30, 0.45, 0.70, 1.00], dtype=np.float64)

LOCATION_CODES = ("HK", "NON_HK")

INTERNAL_GRADES = ("G01", "G02", "G03", "G04", "G05", "G06", "G07", "G08", "G09", "G10", "D")

EXT_RATINGS = (
    "AAA", "AA+", "AA", "AA-",
    "A+", "A", "A-",
    "BBB+", "BBB", "BBB-",
    "BB+", "BB", "BB-",
    "B+", "B", "B-",
    "CCC", "NR",
)
# Vocabulary with trailing None for nullable ext_rating indexing (index 18 -> null)
EXT_RATINGS_WITH_NULL = (*EXT_RATINGS, None)

STC_CLASSES = ("SOV", "BANK", "CORP", "SME")
STC_RW_E4: dict[str, tuple[int, ...]] = {
    "SOV": (
        0, 0, 0, 0,
        2000, 2000, 2000,
        5000, 5000, 5000,
        10000, 10000, 10000,
        10000, 10000, 10000,
        15000, 10000,
    ),
    "BANK": (
        2000, 2000, 2000, 2000,
        3000, 3000, 3000,
        5000, 5000, 5000,
        10000, 10000, 10000,
        10000, 10000, 10000,
        15000, 7500,
    ),
    "CORP": (
        2000, 2000, 2000, 2000,
        5000, 5000, 5000,
        7500, 7500, 7500,
        10000, 10000, 10000,
        15000, 15000, 15000,
        15000, 10000,
    ),
    "SME": (
        2000, 2000, 2000, 2000,
        5000, 5000, 5000,
        7500, 7500, 7500,
        10000, 10000, 10000,
        15000, 15000, 15000,
        15000, 8500,
    ),
}

# Pre-built Arrow vocabularies for fast pc.take
PA_CURRENCIES = pa.array(CURRENCIES, type=pa.string())
PA_OBLIGOR_TYPES = pa.array(OBLIGOR_TYPES, type=pa.string())
PA_OBS_TYPES = pa.array(OBS_TYPES, type=pa.string())
PA_SENIORITIES = pa.array(SENIORITIES, type=pa.string())
PA_COLL_TYPES = pa.array(COLL_TYPES_ALL, type=pa.string())
PA_LOCATION_CODES = pa.array(LOCATION_CODES, type=pa.string())
PA_INTERNAL_GRADES = pa.array(INTERNAL_GRADES, type=pa.string())
PA_EXT_RATINGS_NULL = pa.array(EXT_RATINGS_WITH_NULL, type=pa.string())

# ---------------------------------------------------------------------------
# PyArrow Schemas (strictly matching RULES.md Section 1)
# ---------------------------------------------------------------------------

SCHEMA_DIM_OBLIGOR = pa.schema([
    pa.field("obligor_id", pa.string(), nullable=False),
    pa.field("group_id", pa.string(), nullable=False),
    pa.field("obligor_type", pa.string(), nullable=False),
    pa.field("is_large_fi", pa.bool_(), nullable=False),
    pa.field("annual_sales_hkd", pa.decimal128(18, 2), nullable=True),
    pa.field("internal_grade", pa.string(), nullable=False),
    pa.field("pd_raw", pa.decimal128(9, 6), nullable=False),
    pa.field("ext_rating", pa.string(), nullable=True),
    pa.field("is_default", pa.bool_(), nullable=False),
])

SCHEMA_FACT_FACILITY = pa.schema([
    pa.field("facility_id", pa.string(), nullable=False),
    pa.field("obligor_id", pa.string(), nullable=False),
    pa.field("currency", pa.string(), nullable=False),
    pa.field("drawn_bal", pa.decimal128(18, 2), nullable=False),
    pa.field("accrued_int", pa.decimal128(18, 2), nullable=False),
    pa.field("undrawn_limit", pa.decimal128(18, 2), nullable=False),
    pa.field("obs_type", pa.string(), nullable=False),
    pa.field("seniority", pa.string(), nullable=False),
    pa.field("maturity_date", pa.date32(), nullable=False),
    pa.field("specific_provision", pa.decimal128(18, 2), nullable=False),
    pa.field("general_provision", pa.decimal128(18, 2), nullable=False),
])

SCHEMA_DIM_COLLATERAL = pa.schema([
    pa.field("coll_id", pa.string(), nullable=False),
    pa.field("coll_type", pa.string(), nullable=False),
    pa.field("currency", pa.string(), nullable=False),
    pa.field("market_value", pa.decimal128(18, 2), nullable=False),
    pa.field("issue_date", pa.date32(), nullable=False),
    pa.field("maturity_date", pa.date32(), nullable=True),
    pa.field("seller_call_date", pa.date32(), nullable=True),
])

SCHEMA_MAP_FAC_COLL = pa.schema([
    pa.field("facility_id", pa.string(), nullable=False),
    pa.field("coll_id", pa.string(), nullable=False),
    pa.field("pledge_rank", pa.int32(), nullable=False),
])

SCHEMA_FACT_GUARANTEE = pa.schema([
    pa.field("guar_id", pa.string(), nullable=False),
    pa.field("facility_id", pa.string(), nullable=False),
    pa.field("guarantor_id", pa.string(), nullable=False),
    pa.field("currency", pa.string(), nullable=False),
    pa.field("guar_amount", pa.decimal128(18, 2), nullable=False),
    pa.field("issue_date", pa.date32(), nullable=False),
    pa.field("maturity_date", pa.date32(), nullable=False),
    pa.field("seller_call_date", pa.date32(), nullable=True),
])

SCHEMA_DIM_PROPERTY = pa.schema([
    pa.field("prop_id", pa.string(), nullable=False),
    pa.field("location_code", pa.string(), nullable=False),
    pa.field("origination_val_hkd", pa.decimal128(18, 2), nullable=False),
    pa.field("current_val_hkd", pa.decimal128(18, 2), nullable=False),
    pa.field("reval_trigger", pa.bool_(), nullable=False),
    pa.field("is_completed", pa.bool_(), nullable=False),
    pa.field("is_regulatory_rre", pa.bool_(), nullable=False),
])

SCHEMA_FACT_RETAIL_MORTGAGE = pa.schema([
    pa.field("facility_id", pa.string(), nullable=False),
    pa.field("obligor_id", pa.string(), nullable=False),
    pa.field("prop_id", pa.string(), nullable=False),
    pa.field("lien_rank", pa.int32(), nullable=False),
    pa.field("loan_currency", pa.string(), nullable=False),
    pa.field("income_currency", pa.string(), nullable=False),
    pa.field("is_fx_hedged", pa.bool_(), nullable=False),
    pa.field("is_ipre", pa.bool_(), nullable=False),
    pa.field("drawn_bal", pa.decimal128(18, 2), nullable=False),
    pa.field("accrued_int", pa.decimal128(18, 2), nullable=False),
    pa.field("undrawn_limit", pa.decimal128(18, 2), nullable=False),
    pa.field("ccf", pa.decimal128(9, 6), nullable=False),
    pa.field("pd_raw", pa.decimal128(9, 6), nullable=False),
    pa.field("lgd_raw", pa.decimal128(9, 6), nullable=False),
    pa.field("el_be_rate", pa.decimal128(9, 6), nullable=False),
    pa.field("is_default", pa.bool_(), nullable=False),
    pa.field("specific_provision", pa.decimal128(18, 2), nullable=False),
    pa.field("general_provision", pa.decimal128(18, 2), nullable=False),
])

SCHEMA_REF_FX_RATES = pa.schema([
    pa.field("currency", pa.string(), nullable=False),
    pa.field("to_hkd_rate", pa.decimal128(18, 8), nullable=False),
    pa.field("as_of_date", pa.date32(), nullable=False),
])

SCHEMA_REF_STC_RW = pa.schema([
    pa.field("stc_class", pa.string(), nullable=False),
    pa.field("ext_rating", pa.string(), nullable=False),
    pa.field("risk_weight", pa.decimal128(5, 4), nullable=False),
])


# ---------------------------------------------------------------------------
# Fast Vectorized Arrow / NumPy Utilities
# ---------------------------------------------------------------------------

def date_to_days(d: datetime.date) -> int:
    return (d - EPOCH_DATE).days


def round_half_up_2(val: Decimal) -> Decimal:
    return val.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def int64_to_decimal128(
    vals: np.ndarray,
    precision: int,
    scale: int,
    is_null: np.ndarray | None = None,
) -> pa.Array:
    vals = np.ascontiguousarray(vals, dtype="<i8")
    n = len(vals)
    dtype = pa.decimal128(precision, scale)
    if n == 0:
        return pa.array([], type=dtype)
    buf = np.empty((n, 2), dtype="<i8")
    buf[:, 0] = vals
    buf[:, 1] = vals >> 63
    if is_null is None:
        return pa.Array.from_buffers(dtype, n, [None, pa.py_buffer(buf.ravel())], null_count=0)
    is_null_b = np.asarray(is_null, dtype=np.bool_)
    null_count = int(is_null_b.sum())
    if null_count == 0:
        return pa.Array.from_buffers(dtype, n, [None, pa.py_buffer(buf.ravel())], null_count=0)
    buf[is_null_b] = 0
    bitmap = np.packbits(~is_null_b, bitorder="little")
    return pa.Array.from_buffers(
        dtype,
        n,
        [pa.py_buffer(bitmap), pa.py_buffer(buf.ravel())],
        null_count=null_count,
    )


def days_to_date32(days: np.ndarray, is_null: np.ndarray | None = None) -> pa.Array:
    days_i4 = np.ascontiguousarray(days, dtype="<i4")
    n = len(days_i4)
    if n == 0:
        return pa.array([], type=pa.date32())
    if is_null is None:
        return pa.Array.from_buffers(pa.date32(), n, [None, pa.py_buffer(days_i4)], null_count=0)
    is_null_b = np.asarray(is_null, dtype=np.bool_)
    null_count = int(is_null_b.sum())
    if null_count == 0:
        return pa.Array.from_buffers(pa.date32(), n, [None, pa.py_buffer(days_i4)], null_count=0)
    days_copy = days_i4.copy()
    days_copy[is_null_b] = 0
    bitmap = np.packbits(~is_null_b, bitorder="little")
    return pa.Array.from_buffers(
        pa.date32(),
        n,
        [pa.py_buffer(bitmap), pa.py_buffer(days_copy)],
        null_count=null_count,
    )


def format_ids_arrow(prefix: bytes, ids: np.ndarray, width: int) -> pa.Array:
    ids_i8 = np.asarray(ids, dtype=np.int64)
    n = len(ids_i8)
    if n == 0:
        return pa.array([], type=pa.string())
    p = len(prefix)
    length = p + width
    chars = np.empty((n, length), dtype=np.uint8)
    for j, b in enumerate(prefix):
        chars[:, j] = b
    rem = ids_i8.copy()
    for d in range(width - 1, -1, -1):
        q, r = np.divmod(rem, 10)
        chars[:, p + d] = r.astype(np.uint8) + 48
        rem = q
    offsets = (np.arange(n + 1, dtype="<i4") * np.int32(length))
    return pa.Array.from_buffers(
        pa.string(),
        n,
        [None, pa.py_buffer(offsets), pa.py_buffer(chars.ravel())],
        null_count=0,
    )


def take_strings(vocab: pa.Array, idx: np.ndarray) -> pa.Array:
    return pc.take(vocab, pa.array(np.asarray(idx, dtype=np.int32), type=pa.int32()))


def make_feistel_keys(seed_seq: np.random.SeedSequence) -> tuple[np.uint64, ...]:
    rng = np.random.default_rng(seed_seq)
    raw = rng.integers(0, (1 << 64) - 1, size=4, dtype=np.uint64, endpoint=True)
    return tuple(np.uint64(x) for x in raw)


def feistel_permute(indices: np.ndarray, total: int, keys: tuple[np.uint64, ...]) -> np.ndarray:
    """Bijective pseudorandom permutation on [0, total) using 4-round Feistel + cycle-walking."""
    idx_u64 = np.asarray(indices, dtype=np.uint64)
    n = len(idx_u64)
    if total <= 1 or n == 0:
        return np.zeros(n, dtype=np.int64)
    bits = (total - 1).bit_length()
    half = (bits + 1) // 2
    half_mask = np.uint64((1 << half) - 1)
    shift_half = np.uint64(half)
    c1 = np.uint64(0xBF58476D1CE4E5B9)
    c2 = np.uint64(0x94D049BB133111EB)
    s27 = np.uint64(27)
    s31 = np.uint64(31)
    total_u64 = np.uint64(total)

    def _apply(x: np.ndarray) -> np.ndarray:
        left = (x >> shift_half) & half_mask
        right = x & half_mask
        with np.errstate(over="ignore"):
            for k in keys:
                h = (right ^ k) * c1
                h = (h ^ (h >> s27)) * c2
                f_val = (h >> s31) & half_mask
                left, right = right, left ^ f_val
        return (left << shift_half) | right

    out = _apply(idx_u64)
    mask = out >= total_u64
    while np.any(mask):
        out[mask] = _apply(out[mask])
        mask = out >= total_u64
    return out.astype(np.int64)


def partition_int(total: int, parts: int) -> list[int]:
    base, rem = divmod(total, parts)
    return [base + (1 if i < rem else 0) for i in range(parts)]


def sample_cdf(rng: np.random.Generator, cdf: np.ndarray, n: int) -> np.ndarray:
    u = rng.random(n)
    return np.searchsorted(cdf, u, side="right").clip(0, len(cdf) - 1).astype(np.int32)


def sample_pd_micro(rng: np.random.Generator, n: int) -> np.ndarray:
    """Log-distributed PD in [0.0001, 0.2], skewed low, returned as int64 micro-units."""
    u = rng.beta(1.3, 1.8, size=n)
    log_pd = math.log(0.0001) + u * (math.log(0.2) - math.log(0.0001))
    pd_val = np.exp(log_pd)
    return np.clip(np.round(pd_val * 1_000_000.0).astype(np.int64), 100, 200_000)


def _norm_cdf_vec(x: np.ndarray) -> np.ndarray:
    """Fast vectorized normal CDF (Abramowitz & Stegun 7.1.26, max err < 1.5e-7)."""
    z = x / math.sqrt(2.0)
    sign = np.where(z >= 0.0, 1.0, -1.0)
    az = np.abs(z)
    t = 1.0 / (1.0 + 0.3275911 * az)
    poly = (
        ((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t
        + 0.254829592
    ) * t
    erf_val = sign * (1.0 - poly * np.exp(-az * az))
    return 0.5 * (1.0 + erf_val)


def _norm_ppf_vec(p: np.ndarray) -> np.ndarray:
    """Fast vectorized normal inverse CDF (Acklam's approximation, rel err < 1.2e-9)."""
    p = np.clip(p, 1e-15, 1.0 - 1e-15)
    a = (
        -3.969683028665376e01, 2.209460984245205e02, -2.759285104469687e02,
        1.383577518672690e02, -3.066479806614716e01, 2.506628277459239e00,
    )
    b = (
        -5.447609879822406e01, 1.615858368580409e02, -1.556989798598866e02,
        6.680131188771972e01, -1.328068155288572e01,
    )
    c = (
        -7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e00,
        -2.549732539343734e00, 4.374664141464968e00, 2.938163982698783e00,
    )
    d = (
        7.784695709041462e-03, 3.224671290700398e-01,
        2.445134137142996e00, 3.754408661907416e00,
    )
    p_low = 0.02425
    p_high = 1.0 - p_low
    out = np.empty_like(p, dtype=np.float64)

    m_low = p < p_low
    if np.any(m_low):
        q = np.sqrt(-2.0 * np.log(p[m_low]))
        out[m_low] = (
            (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5])
            / ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0)
        )
    m_mid = (p >= p_low) & (p <= p_high)
    if np.any(m_mid):
        q = p[m_mid] - 0.5
        r = q * q
        out[m_mid] = (
            (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * q
            / (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1.0)
        )
    m_high = p > p_high
    if np.any(m_high):
        q = np.sqrt(-2.0 * np.log(1.0 - p[m_high]))
        out[m_high] = -(
            (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5])
            / ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0)
        )
    return out


def compute_firb_rw_vec(
    ob_type: np.ndarray,
    is_large_fi: np.ndarray,
    sales_cents: np.ndarray,
    sales_null: np.ndarray,
    pd_micro: np.ndarray,
    is_default: np.ndarray,
    is_sub: np.ndarray,
    phase: int,
) -> np.ndarray:
    """Vectorized FIRB unsecured risk weight K*12.5 for manifest guarantor comparison."""
    n = len(ob_type)
    rw = np.zeros(n, dtype=np.float64)
    is_sov = ob_type == 0
    is_nonfin = ob_type == 3
    pd = pd_micro.astype(np.float64) * 1e-6
    pd_eff = np.where(is_sov, pd, np.maximum(pd, 0.0005))
    active = (~is_default) & (pd_eff > 0.0)
    if not np.any(active):
        return rw

    p = pd_eff[active]
    nf_lgd = 0.42 if phase == 2 else 0.40
    lgd = np.where(is_sub[active], 0.75, np.where(is_nonfin[active], nf_lgd, 0.45))

    exp50 = math.expm1(-50.0)
    f_pd = np.expm1(-50.0 * p) / exp50
    r = 0.12 * f_pd + 0.24 * (1.0 - f_pd)

    is_sme = is_nonfin[active] & (~sales_null[active]) & (sales_cents[active] > 0) & (
        sales_cents[active] <= 50_000_000_000
    )
    if np.any(is_sme):
        s_m = np.clip(sales_cents[active][is_sme].astype(np.float64) / 1e8, 50.0, 500.0)
        r[is_sme] -= 0.04 * (1.0 - (s_m - 50.0) / 450.0)

    r = np.where(is_large_fi[active], 1.25 * r, r)
    b = (0.11852 - 0.05478 * np.log(p)) ** 2
    g_999 = 3.090232306167813
    arg = (_norm_ppf_vec(p) + np.sqrt(r) * g_999) / np.sqrt(1.0 - r)
    k = (lgd * _norm_cdf_vec(arg) - p * lgd) / (1.0 - 1.5 * b)
    rw[active] = k * 12.5
    return rw


class RowGroupBufferedWriter:
    """Buffers Arrow tables and writes zstd Parquet row groups of ~1M rows."""

    def __init__(self, path: Path, schema: pa.Schema, row_group_size: int = ROW_GROUP_SIZE):
        self.path = path
        self.schema = schema
        self.row_group_size = row_group_size
        self.writer = pq.ParquetWriter(path, schema, compression="zstd")
        self._buf: list[pa.Table] = []
        self._buf_rows = 0
        self.total_rows = 0

    def write(self, table: pa.Table) -> None:
        if table.num_rows == 0:
            return
        self._buf.append(table)
        self._buf_rows += table.num_rows
        self.total_rows += table.num_rows
        while self._buf_rows >= self.row_group_size:
            combined = pa.concat_tables(self._buf) if len(self._buf) > 1 else self._buf[0]
            chunk = combined.slice(0, self.row_group_size)
            self.writer.write_table(chunk, row_group_size=self.row_group_size)
            rem = combined.slice(self.row_group_size)
            if rem.num_rows > 0:
                self._buf = [rem]
                self._buf_rows = rem.num_rows
            else:
                self._buf = []
                self._buf_rows = 0

    def close(self) -> int:
        if self._buf_rows > 0:
            combined = pa.concat_tables(self._buf) if len(self._buf) > 1 else self._buf[0]
            self.writer.write_table(combined, row_group_size=self.row_group_size)
            self._buf = []
            self._buf_rows = 0
        self.writer.close()
        return self.total_rows


# ---------------------------------------------------------------------------
# Reference Tables
# ---------------------------------------------------------------------------

def write_ref_fx_rates(out_dir: Path) -> int:
    table = pa.Table.from_arrays(
        [
            pa.array(CURRENCIES, type=pa.string()),
            int64_to_decimal128(FX_RATES_E8, 18, 8),
            days_to_date32(np.full(len(CURRENCIES), AS_OF_DAYS, dtype=np.int32)),
        ],
        schema=SCHEMA_REF_FX_RATES,
    )
    pq.write_table(table, out_dir / "ref_fx_rates.parquet", compression="zstd")
    return table.num_rows


def write_ref_stc_rw(out_dir: Path) -> int:
    stc_col: list[str] = []
    rat_col: list[str] = []
    rw_vals: list[int] = []
    for cls in STC_CLASSES:
        for rating, rw_e4 in zip(EXT_RATINGS, STC_RW_E4[cls]):
            stc_col.append(cls)
            rat_col.append(rating)
            rw_vals.append(rw_e4)
    table = pa.Table.from_arrays(
        [
            pa.array(stc_col, type=pa.string()),
            pa.array(rat_col, type=pa.string()),
            int64_to_decimal128(np.array(rw_vals, dtype=np.int64), 5, 4),
        ],
        schema=SCHEMA_REF_STC_RW,
    )
    pq.write_table(table, out_dir / "ref_stc_rw.parquet", compression="zstd")
    return table.num_rows


# ---------------------------------------------------------------------------
# Traps Builder (fixed primary keys, present at every scale)
# ---------------------------------------------------------------------------

def build_traps(
    trap_seed: np.random.SeedSequence,
    phase2_trap_seed: np.random.SeedSequence,
    phase: int,
) -> dict[str, Any]:
    rng = np.random.default_rng(trap_seed)
    rng_p2 = np.random.default_rng(phase2_trap_seed)

    ob_rows: list[tuple[Any, ...]] = []
    fac_rows: list[tuple[Any, ...]] = []
    coll_rows: list[tuple[Any, ...]] = []
    map_rows: list[tuple[str, str, int]] = []
    guar_rows: list[tuple[Any, ...]] = []
    prop_rows: list[tuple[Any, ...]] = []
    ret_rows: list[tuple[Any, ...]] = []

    default_mat = date_to_days(datetime.date(2030, 12, 30))
    sales_2b = 200_000_000_000  # 2,000,000,000.00 HKD in cents
    drawn_10m = 1_000_000_000   # 10,000,000.00 in cents
    pd_001 = 10_000             # 0.010000 in micro-units

    def add_obligor(
        oid: str,
        gid: str,
        otype: str = "NON_FIN_CORP",
        large_fi: bool = False,
        sales_cents: int | None = sales_2b,
        grade: str = "G05",
        pd_micro: int = pd_001,
        rating: str | None = "NR",
        is_def: bool = False,
    ) -> None:
        ob_rows.append((oid, gid, otype, large_fi, sales_cents, grade, pd_micro, rating, is_def))

    def add_facility(
        fid: str,
        oid: str,
        ccy: str = "HKD",
        drawn_c: int = drawn_10m,
        accrued_c: int = 0,
        undrawn_c: int = 0,
        obs: str = "IRREVOCABLE",
        sen: str = "SENIOR",
        mat_days: int = default_mat,
        spec_c: int = 0,
        gen_c: int = 0,
    ) -> None:
        fac_rows.append((fid, oid, ccy, drawn_c, accrued_c, undrawn_c, obs, sen, mat_days, spec_c, gen_c))

    # --- Trap 2: 3 connected components (50 facilities x 20 collaterals each) ---
    trap2_expected_facs: dict[int, set[str]] = {}
    trap2_expected_colls: dict[int, set[str]] = {}
    for k in (1, 2, 3):
        gid = f"TG2_{k}"
        fac_ids_k: list[str] = []
        fac_ead_hkd_dec: list[Decimal] = []
        trap2_expected_facs[k] = set()
        trap2_expected_colls[k] = set()

        for i in range(1, 51):
            fid = f"TF2_{k}_{i:02d}"
            oid = f"TO2_{k}_{i:02d}"
            fac_ids_k.append(fid)
            trap2_expected_facs[k].add(fid)
            add_obligor(oid, gid)

            ccy_idx = int(sample_cdf(rng, CURR_CDF, 1)[0])
            ccy = CURRENCIES[ccy_idx]
            fx_dec = FX_RATES_DEC[ccy]
            fx_flt = FX_RATES_FLOAT[ccy_idx]

            drawn_hkd = float(np.exp(rng.uniform(math.log(1_000_000.0), math.log(50_000_000.0))))
            drawn_c = max(int(MIN_DRAWN_CCY_CENTS[ccy_idx]), int(round(drawn_hkd / fx_flt * 100.0)))
            accrued_c = int(round(drawn_c * float(rng.uniform(0.0, 0.02))))
            has_undrawn = bool(rng.random() < 0.60)
            undrawn_c = int(round(drawn_c * float(rng.uniform(0.10, 0.80)))) if has_undrawn else 0
            obs = OBS_TYPES[int(sample_cdf(rng, OBS_TYPE_CDF, 1)[0])]
            sen = "SUB" if float(rng.random()) < 0.05 else "SENIOR"
            mat_days = AS_OF_DAYS + int(rng.integers(180, 3650))

            add_facility(
                fid, oid, ccy=ccy, drawn_c=drawn_c, accrued_c=accrued_c,
                undrawn_c=undrawn_c, obs=obs, sen=sen, mat_days=mat_days,
            )

            d_hkd = round_half_up_2((Decimal(drawn_c) / Decimal(100)) * fx_dec)
            a_hkd = round_half_up_2((Decimal(accrued_c) / Decimal(100)) * fx_dec)
            u_hkd = round_half_up_2((Decimal(undrawn_c) / Decimal(100)) * fx_dec)
            ead_k = d_hkd + a_hkd + round_half_up_2(u_hkd * OBS_CCF_DEC[obs])
            fac_ead_hkd_dec.append(ead_k)

        total_ead_hkd = sum(fac_ead_hkd_dec, Decimal("0.00"))
        target_total_mv_hkd = total_ead_hkd * Decimal("0.70")

        # Build guaranteed-connected bipartite graph with degree 8..20 per collateral
        coll_fac_sets: list[set[int]] = [set() for _ in range(20)]
        for f_idx in range(50):
            coll_fac_sets[f_idx % 20].add(f_idx)
        for j in range(19):
            coll_fac_sets[j].add(j + 1)

        for j in range(20):
            target_deg = int(rng.integers(8, 21))
            pool = [f_idx for f_idx in range(50) if f_idx not in coll_fac_sets[j]]
            need = target_deg - len(coll_fac_sets[j])
            if need > 0:
                chosen = rng.choice(pool, size=need, replace=False)
                coll_fac_sets[j].update(int(x) for x in chosen)

        # 20 distinct maturity dates spanning 60 days to ~8 years after as_of_date
        distinct_rem_days = rng.choice(np.arange(60, 2920), size=20, replace=False)
        raw_weights = rng.uniform(0.4, 1.6, size=20)
        raw_weights /= raw_weights.sum()

        # Ensure all 4 phase-1 collateral types appear in each component
        base_types = [0, 1, 2, 3] + [int(sample_cdf(rng, COLL_TYPE_CDF_P1, 1)[0]) for _ in range(16)]
        rng.shuffle(base_types)

        for j in range(20):
            cid = f"TC2_{k}_{j + 1:02d}"
            trap2_expected_colls[k].add(cid)
            ctype_idx = base_types[j]
            ctype = COLL_TYPES_ALL[ctype_idx]
            if phase == 2 and ctype == "CRE" and float(rng_p2.random()) < 0.50:
                ctype = "OTHER_PHYSICAL"
            elif ctype == "CRE":
                # Keep rng_p2 aligned regardless of phase
                _ = rng_p2.random()

            ccy_idx = int(sample_cdf(rng, CURR_CDF, 1)[0])
            ccy = CURRENCIES[ccy_idx]
            fx_dec = FX_RATES_DEC[ccy]

            mv_hkd = target_total_mv_hkd * Decimal(str(float(raw_weights[j])))
            mv_ccy = round_half_up_2(mv_hkd / fx_dec)
            mv_cents = max(100, int(mv_ccy * 100))

            rem_d = int(distinct_rem_days[j])
            mat_d = AS_OF_DAYS + rem_d
            if j == 0 and rem_d < 340:
                # Guarantee at least one short original tenor < 1y if rem_d permits
                orig_d = int(rng.integers(rem_d + 1, min(360, max(rem_d + 2, 355))))
                issue_d = mat_d - orig_d
            else:
                issue_d = min(AS_OF_DAYS - 30, mat_d - int(rng.integers(400, 1200)))
            call_d: int | None = None
            if j == 1:
                call_d = AS_OF_DAYS + int(rng.integers(40, min(85, max(41, rem_d))))
                if call_d <= issue_d:
                    call_d = AS_OF_DAYS + 60

            coll_rows.append((cid, ctype, ccy, mv_cents, issue_d, mat_d, call_d))

            linked = list(coll_fac_sets[j])
            rng.shuffle(linked)
            for rank, f_idx in enumerate(linked, start=1):
                map_rows.append((fac_ids_k[f_idx], cid, rank))

    # --- Trap 3: Currency mismatch (HKD loan, USD CASH collateral, no maturity) ---
    add_obligor("TO3", "TG3")
    add_facility("TF3", "TO3")
    coll_rows.append((
        "TC3", "CASH", "USD", 100_000_000,  # 1,000,000.00 USD
        date_to_days(datetime.date(2024, 1, 1)), None, None,
    ))
    map_rows.append(("TF3", "TC3", 1))

    # --- Trap 4: Retail 1st lien normal + 2nd lien cumulative LTV blowup ---
    prop_rows.append((
        "TP4", "HK", 1_000_000_000, 1_000_000_000, False, True, True,
    ))
    ret_rows.append((
        "TM4_1", "TRO4", "TP4", 1, "HKD", "HKD", False, False,
        450_000_000, 0, 0, 100_000, 10_000, 200_000, 0, False, 0, 0,
    ))
    ret_rows.append((
        "TM4_2", "TRO4", "TP4", 2, "HKD", "HKD", False, False,
        100_000_000, 0, 350_000_000, 100_000, 10_000, 200_000, 0, False, 0, 0,
    ))

    # --- Trap 5: High-risk IPRE FX mortgage capped at 150% ---
    prop_rows.append((
        "TP5", "HK", 1_000_000_000, 1_000_000_000, False, True, True,
    ))
    ret_rows.append((
        "TM5", "TRO5", "TP5", 1, "JPY", "HKD", False, True,
        21_126_760_563, 0, 0, 1_000_000, 10_000, 200_000, 0, False, 0, 0,
    ))

    # --- Trap 6: Guarantee with seller_call_date 80 days from as_of_date ---
    add_obligor("TO6", "TG6")
    add_obligor(
        "TO6G", "TG6G", otype="BANK", large_fi=False, sales_cents=sales_2b,
        grade="G01", pd_micro=500, rating="AAA", is_def=False,
    )
    add_facility("TF6", "TO6", mat_days=date_to_days(datetime.date(2029, 12, 30)))
    guar_rows.append((
        "TG6", "TF6", "TO6G", "HKD", drawn_10m,
        date_to_days(datetime.date(2024, 12, 30)),
        date_to_days(datetime.date(2029, 12, 29)),
        date_to_days(datetime.date(2026, 3, 21)),
    ))

    # --- Trap 7: Collateral with original tenor < 1 year ---
    add_obligor("TO7", "TG7")
    add_facility("TF7", "TO7", mat_days=date_to_days(datetime.date(2027, 12, 31)))
    coll_rows.append((
        "TC7", "CASH", "HKD", 500_000_000,  # 5,000,000.00 HKD
        date_to_days(datetime.date(2025, 10, 31)),
        date_to_days(datetime.date(2026, 8, 31)),
        None,
    ))
    map_rows.append(("TF7", "TC7", 1))

    # --- Traps 8A..8E: Boundary dirty data ---
    add_obligor("TO8A", "TG8A", pd_micro=100, grade="G01")
    add_facility("TF8A", "TO8A")

    add_obligor("TO8B", "TG8B", pd_micro=20_000, grade="D", is_def=True)
    add_facility("TF8B", "TO8B")

    add_obligor("TO8C", "TG8C", sales_cents=None)
    add_facility("TF8C", "TO8C")

    add_obligor("TO8D", "TG8D", sales_cents=-100)  # -1.00 HKD
    add_facility("TF8D", "TO8D")

    add_obligor("TO8E", "TG8E")
    add_obligor(
        "TO8EG", "TG8EG", otype="NON_FIN_CORP", large_fi=False, sales_cents=sales_2b,
        grade="G10", pd_micro=150_000, rating="NR", is_def=False,
    )
    add_facility("TF8E", "TO8E")
    guar_rows.append((
        "TG8E", "TF8E", "TO8EG", "HKD", drawn_10m,
        date_to_days(datetime.date(2024, 12, 31)),
        date_to_days(datetime.date(2031, 12, 30)),
        None,
    ))

    # Convert small trap lists into PyArrow Tables matching exact schemas
    ob_sales_vals = np.array([0 if r[4] is None else r[4] for r in ob_rows], dtype=np.int64)
    ob_sales_null = np.array([r[4] is None for r in ob_rows], dtype=np.bool_)
    tbl_ob = pa.Table.from_arrays(
        [
            pa.array([r[0] for r in ob_rows], type=pa.string()),
            pa.array([r[1] for r in ob_rows], type=pa.string()),
            pa.array([r[2] for r in ob_rows], type=pa.string()),
            pa.array([r[3] for r in ob_rows], type=pa.bool_()),
            int64_to_decimal128(ob_sales_vals, 18, 2, ob_sales_null),
            pa.array([r[5] for r in ob_rows], type=pa.string()),
            int64_to_decimal128(np.array([r[6] for r in ob_rows], dtype=np.int64), 9, 6),
            pa.array([r[7] for r in ob_rows], type=pa.string()),
            pa.array([r[8] for r in ob_rows], type=pa.bool_()),
        ],
        schema=SCHEMA_DIM_OBLIGOR,
    )

    tbl_fac = pa.Table.from_arrays(
        [
            pa.array([r[0] for r in fac_rows], type=pa.string()),
            pa.array([r[1] for r in fac_rows], type=pa.string()),
            pa.array([r[2] for r in fac_rows], type=pa.string()),
            int64_to_decimal128(np.array([r[3] for r in fac_rows], dtype=np.int64), 18, 2),
            int64_to_decimal128(np.array([r[4] for r in fac_rows], dtype=np.int64), 18, 2),
            int64_to_decimal128(np.array([r[5] for r in fac_rows], dtype=np.int64), 18, 2),
            pa.array([r[6] for r in fac_rows], type=pa.string()),
            pa.array([r[7] for r in fac_rows], type=pa.string()),
            days_to_date32(np.array([r[8] for r in fac_rows], dtype=np.int32)),
            int64_to_decimal128(np.array([r[9] for r in fac_rows], dtype=np.int64), 18, 2),
            int64_to_decimal128(np.array([r[10] for r in fac_rows], dtype=np.int64), 18, 2),
        ],
        schema=SCHEMA_FACT_FACILITY,
    )

    c_mat_vals = np.array([0 if r[5] is None else r[5] for r in coll_rows], dtype=np.int32)
    c_mat_null = np.array([r[5] is None for r in coll_rows], dtype=np.bool_)
    c_call_vals = np.array([0 if r[6] is None else r[6] for r in coll_rows], dtype=np.int32)
    c_call_null = np.array([r[6] is None for r in coll_rows], dtype=np.bool_)
    tbl_coll = pa.Table.from_arrays(
        [
            pa.array([r[0] for r in coll_rows], type=pa.string()),
            pa.array([r[1] for r in coll_rows], type=pa.string()),
            pa.array([r[2] for r in coll_rows], type=pa.string()),
            int64_to_decimal128(np.array([r[3] for r in coll_rows], dtype=np.int64), 18, 2),
            days_to_date32(np.array([r[4] for r in coll_rows], dtype=np.int32)),
            days_to_date32(c_mat_vals, c_mat_null),
            days_to_date32(c_call_vals, c_call_null),
        ],
        schema=SCHEMA_DIM_COLLATERAL,
    )

    tbl_map = pa.Table.from_arrays(
        [
            pa.array([r[0] for r in map_rows], type=pa.string()),
            pa.array([r[1] for r in map_rows], type=pa.string()),
            pa.array([r[2] for r in map_rows], type=pa.int32()),
        ],
        schema=SCHEMA_MAP_FAC_COLL,
    )

    g_call_vals = np.array([0 if r[7] is None else r[7] for r in guar_rows], dtype=np.int32)
    g_call_null = np.array([r[7] is None for r in guar_rows], dtype=np.bool_)
    tbl_guar = pa.Table.from_arrays(
        [
            pa.array([r[0] for r in guar_rows], type=pa.string()),
            pa.array([r[1] for r in guar_rows], type=pa.string()),
            pa.array([r[2] for r in guar_rows], type=pa.string()),
            pa.array([r[3] for r in guar_rows], type=pa.string()),
            int64_to_decimal128(np.array([r[4] for r in guar_rows], dtype=np.int64), 18, 2),
            days_to_date32(np.array([r[5] for r in guar_rows], dtype=np.int32)),
            days_to_date32(np.array([r[6] for r in guar_rows], dtype=np.int32)),
            days_to_date32(g_call_vals, g_call_null),
        ],
        schema=SCHEMA_FACT_GUARANTEE,
    )

    tbl_prop = pa.Table.from_arrays(
        [
            pa.array([r[0] for r in prop_rows], type=pa.string()),
            pa.array([r[1] for r in prop_rows], type=pa.string()),
            int64_to_decimal128(np.array([r[2] for r in prop_rows], dtype=np.int64), 18, 2),
            int64_to_decimal128(np.array([r[3] for r in prop_rows], dtype=np.int64), 18, 2),
            pa.array([r[4] for r in prop_rows], type=pa.bool_()),
            pa.array([r[5] for r in prop_rows], type=pa.bool_()),
            pa.array([r[6] for r in prop_rows], type=pa.bool_()),
        ],
        schema=SCHEMA_DIM_PROPERTY,
    )

    tbl_ret = pa.Table.from_arrays(
        [
            pa.array([r[0] for r in ret_rows], type=pa.string()),
            pa.array([r[1] for r in ret_rows], type=pa.string()),
            pa.array([r[2] for r in ret_rows], type=pa.string()),
            pa.array([r[3] for r in ret_rows], type=pa.int32()),
            pa.array([r[4] for r in ret_rows], type=pa.string()),
            pa.array([r[5] for r in ret_rows], type=pa.string()),
            pa.array([r[6] for r in ret_rows], type=pa.bool_()),
            pa.array([r[7] for r in ret_rows], type=pa.bool_()),
            int64_to_decimal128(np.array([r[8] for r in ret_rows], dtype=np.int64), 18, 2),
            int64_to_decimal128(np.array([r[9] for r in ret_rows], dtype=np.int64), 18, 2),
            int64_to_decimal128(np.array([r[10] for r in ret_rows], dtype=np.int64), 18, 2),
            int64_to_decimal128(np.array([r[11] for r in ret_rows], dtype=np.int64), 9, 6),
            int64_to_decimal128(np.array([r[12] for r in ret_rows], dtype=np.int64), 9, 6),
            int64_to_decimal128(np.array([r[13] for r in ret_rows], dtype=np.int64), 9, 6),
            int64_to_decimal128(np.array([r[14] for r in ret_rows], dtype=np.int64), 9, 6),
            pa.array([r[15] for r in ret_rows], type=pa.bool_()),
            int64_to_decimal128(np.array([r[16] for r in ret_rows], dtype=np.int64), 18, 2),
            int64_to_decimal128(np.array([r[17] for r in ret_rows], dtype=np.int64), 18, 2),
        ],
        schema=SCHEMA_FACT_RETAIL_MORTGAGE,
    )

    return {
        "dim_obligor": tbl_ob,
        "fact_facility": tbl_fac,
        "dim_collateral": tbl_coll,
        "map_fac_coll": tbl_map,
        "fact_guarantee": tbl_guar,
        "dim_property": tbl_prop,
        "fact_retail_mortgage": tbl_ret,
        "trap2_expected_facs": trap2_expected_facs,
        "trap2_expected_colls": trap2_expected_colls,
    }


def _mix_and_shuffle_table(
    batch_tbl: pa.Table,
    trap_tbl: pa.Table | None,
    rng: np.random.Generator,
) -> pa.Table:
    if trap_tbl is None or trap_tbl.num_rows == 0:
        return batch_tbl
    combined = pa.concat_tables([batch_tbl, trap_tbl])
    perm = rng.permutation(combined.num_rows).astype(np.int32)
    return combined.take(pa.array(perm, type=pa.int32()))


# ---------------------------------------------------------------------------
# Corporate Book Streaming Generator
# ---------------------------------------------------------------------------

def _assign_to_bins_at_least_one(
    rng: np.random.Generator, n_items: int, n_bins: int
) -> np.ndarray:
    """Assign n_items >= n_bins to n_bins bins (each bin >= 1), sorted by bin id."""
    if n_bins == 0 or n_items == 0:
        return np.empty(0, dtype=np.int32)
    counts = np.ones(n_bins, dtype=np.int32)
    extra = n_items - n_bins
    if extra > 0:
        counts += np.bincount(rng.integers(0, n_bins, size=extra), minlength=n_bins).astype(np.int32)
    return np.repeat(np.arange(n_bins, dtype=np.int32), counts)


def _generate_tenor_dates(
    rng: np.random.Generator,
    fac_rem: np.ndarray,
    regimes: np.ndarray,
) -> tuple[np.ndarray, np.ndarray]:
    """Generate (issue_days, mat_days) across 4 maturity mismatch regimes.

    Regimes:
      0: mat >= fac_mat (no mismatch)
      1: mat < fac_mat, t_raw > 0.25y, t_orig >= 1.0y (partial f_MM)
      2: mat < fac_mat, t_orig < 1.0y, t_raw > 0.25y (veto f_MM = 0)
      3: mat < fac_mat, t_raw <= 90d, t_orig >= 1.0y (veto f_MM = 0)
    """
    n = len(fac_rem)
    issue = np.empty(n, dtype=np.int32)
    mat = np.empty(n, dtype=np.int32)

    # Regime 0: no mismatch
    m0 = regimes == 0
    if np.any(m0):
        cnt = int(m0.sum())
        mat[m0] = AS_OF_DAYS + fac_rem[m0] + rng.integers(0, 1000, size=cnt, dtype=np.int32)
        issue[m0] = AS_OF_DAYS - rng.integers(60, 1095, size=cnt, dtype=np.int32)

    # Regime 1: partial mismatch (t_raw >= 95d, < fac_rem, t_orig >= 370d)
    m1 = regimes == 1
    if np.any(m1):
        fr1 = fac_rem[m1]
        can = fr1 >= 96
        rem1 = np.empty(len(fr1), dtype=np.int32)
        if np.any(can):
            rem1[can] = rng.integers(95, fr1[can], dtype=np.int32)
        if np.any(~can):
            rem1[~can] = fr1[~can]
        mat1 = AS_OF_DAYS + rem1
        orig1 = rng.integers(370, 1095, size=len(fr1), dtype=np.int32)
        issue1 = np.minimum(AS_OF_DAYS - 30, mat1 - orig1)
        mat[m1] = mat1
        issue[m1] = issue1

    # Regime 2: shorter than fac AND t_orig < 1y (with t_raw >= 95d when possible)
    m2 = regimes == 2
    if np.any(m2):
        fr2 = fac_rem[m2]
        can = fr2 >= 96
        rem2 = np.empty(len(fr2), dtype=np.int32)
        if np.any(can):
            hi = np.minimum(300, fr2[can])
            rem2[can] = rng.integers(95, np.maximum(96, hi), dtype=np.int32)
        if np.any(~can):
            rem2[~can] = rng.integers(1, np.maximum(2, fr2[~can]), dtype=np.int32)
        mat2 = AS_OF_DAYS + rem2
        hi_orig = np.maximum(rem2 + 2, 360)
        orig2 = rng.integers(rem2 + 1, hi_orig, dtype=np.int32)
        mat[m2] = mat2
        issue[m2] = mat2 - orig2

    # Regime 3: shorter than fac AND t_raw <= 90d, t_orig >= 1y
    m3 = regimes == 3
    if np.any(m3):
        fr3 = fac_rem[m3]
        hi = np.minimum(91, np.maximum(2, fr3))
        rem3 = rng.integers(1, hi, dtype=np.int32)
        mat3 = AS_OF_DAYS + rem3
        issue3 = mat3 - rng.integers(400, 1000, size=len(fr3), dtype=np.int32)
        mat[m3] = mat3
        issue[m3] = issue3

    return issue, mat


def generate_corporate_batches(
    out_dir: Path,
    n_corp: int,
    n_obligors: int,
    n_groups: int,
    n_super_groups: int,
    n_super_obligors: int,
    n_super_facs: int,
    phase: int,
    widths: dict[str, int],
    feistel_keys: dict[str, tuple[np.uint64, ...]],
    batch_seeds: list[np.random.SeedSequence],
    phase2_seeds: list[np.random.SeedSequence],
    traps: dict[str, Any],
) -> tuple[dict[str, int], dict[str, Any], dict[str, int]]:
    n_batches = len(batch_seeds)
    n_normal_groups = n_groups - n_super_groups
    n_normal_obligors = n_obligors - n_super_obligors
    n_normal_facs = n_corp - n_super_facs

    sg_parts = partition_int(n_super_groups, n_batches)
    so_parts = partition_int(n_super_obligors, n_batches)
    sf_parts = partition_int(n_super_facs, n_batches)
    ng_parts = partition_int(n_normal_groups, n_batches)
    no_parts = partition_int(n_normal_obligors, n_batches)
    nf_parts = partition_int(n_normal_facs, n_batches)

    coll_parts = [int(round(0.45 * (sf + nf))) for sf, nf in zip(sf_parts, nf_parts)]
    guar_parts = [int(round(0.12 * (sf + nf))) for sf, nf in zip(sf_parts, nf_parts)]
    n_coll_total = sum(coll_parts)
    n_guar_total = sum(guar_parts)

    # Ensure collateral/guarantee widths accommodate totals
    widths["C"] = max(9, len(str(max(1, n_coll_total))))
    widths["GU"] = max(9, len(str(max(1, n_guar_total))))

    w_ob = RowGroupBufferedWriter(out_dir / "dim_obligor.parquet", SCHEMA_DIM_OBLIGOR)
    w_fac = RowGroupBufferedWriter(out_dir / "fact_facility.parquet", SCHEMA_FACT_FACILITY)
    w_coll = RowGroupBufferedWriter(out_dir / "dim_collateral.parquet", SCHEMA_DIM_COLLATERAL)
    w_map = RowGroupBufferedWriter(out_dir / "map_fac_coll.parquet", SCHEMA_MAP_FAC_COLL)
    w_guar = RowGroupBufferedWriter(out_dir / "fact_guarantee.parquet", SCHEMA_FACT_GUARANTEE)

    # Running statistics (non-trap population, matching BRIEF.md distributions)
    st: dict[str, Any] = {
        "n_groups": n_groups,
        "n_super_groups": n_super_groups,
        "n_super_facs": n_super_facs,
        "n_obligors": n_obligors,
        "n_corp_facs": n_corp,
        "ob_type_counts": np.zeros(4, dtype=np.int64),
        "fi_count": 0,
        "large_fi_count": 0,
        "large_fi_outside_fi": 0,
        "ob_default_count": 0,
        "sov_zero_pd_count": 0,
        "pd_raw_min": 1.0,
        "pd_raw_max": 0.0,
        "defaulted_pd_eq_1": 0,
        "nf_sme_count": 0,
        "nf_sales_null_count": 0,
        "nf_sales_nonpos_count": 0,
        "nf_sales_eq_500m_count": 0,
        "ext_nr_count": 0,
        "ext_null_count": 0,
        "fac_ccy_counts": np.zeros(6, dtype=np.int64),
        "min_drawn_hkd": float("inf"),
        "max_drawn_hkd": 0.0,
        "zero_undrawn_count": 0,
        "sub_count": 0,
        "non_def_spec_prov_nonzero": 0,
        "def_fac_count": 0,
        "def_spec_prov_ratio_sum": 0.0,
        "n_coll": n_coll_total,
        "coll_type_counts": np.zeros(5, dtype=np.int64),
        "coll_single_count": 0,
        "coll_shared_count": 0,
        "coll_super_total": 0,
        "coll_super_shared": 0,
        "coll_norm_total": 0,
        "coll_norm_shared": 0,
        "coll_same_ccy_count": 0,
        "coll_cash_has_mat": 0,
        "coll_noncash_null_mat": 0,
        "coll_noncash_total": 0,
        "coll_seller_call_count": 0,
        "coll_cash_shorter": 0,
        "coll_cash_orig_lt_1y": 0,
        "coll_cash_rem_le_90d": 0,
        "n_guar": n_guar_total,
        "guaranteed_fac_count": 0,
        "guar_same_ccy_count": 0,
        "guar_better_count": 0,
        "guar_sov_bank_count": 0,
        "guar_def_count": 0,
        "guar_seller_call_count": 0,
    }

    sg_off = 0
    so_off = 0
    sf_off = 0
    ng_off = 0
    no_off = 0
    nf_off = 0
    coll_off = 0
    guar_off = 0

    for b in range(n_batches):
        rng = np.random.default_rng(batch_seeds[b])
        rng_p2 = np.random.default_rng(phase2_seeds[b])

        n_sg = sg_parts[b]
        n_so = so_parts[b]
        n_sf = sf_parts[b]
        n_ng = ng_parts[b]
        n_no = no_parts[b]
        n_nf = nf_parts[b]
        n_g_b = n_sg + n_ng
        n_ob_b = n_so + n_no
        n_fac_b = n_sf + n_nf
        n_coll_b = coll_parts[b]
        n_guar_b = guar_parts[b]

        # 1. Global raw indices -> Feistel-permuted 1-based IDs
        raw_g = np.concatenate([
            np.arange(sg_off, sg_off + n_sg, dtype=np.int64),
            np.arange(n_super_groups + ng_off, n_super_groups + ng_off + n_ng, dtype=np.int64),
        ])
        raw_ob = np.concatenate([
            np.arange(so_off, so_off + n_so, dtype=np.int64),
            np.arange(n_super_obligors + no_off, n_super_obligors + no_off + n_no, dtype=np.int64),
        ])
        raw_fac = np.concatenate([
            np.arange(sf_off, sf_off + n_sf, dtype=np.int64),
            np.arange(n_super_facs + nf_off, n_super_facs + nf_off + n_nf, dtype=np.int64),
        ])
        raw_coll = np.arange(coll_off, coll_off + n_coll_b, dtype=np.int64)
        raw_guar = np.arange(guar_off, guar_off + n_guar_b, dtype=np.int64)

        g_perm_ids = feistel_permute(raw_g, n_groups, feistel_keys["G"]) + 1
        ob_perm_ids = feistel_permute(raw_ob, n_obligors, feistel_keys["O"]) + 1
        fac_perm_ids = feistel_permute(raw_fac, n_corp, feistel_keys["F"]) + 1
        coll_perm_ids = feistel_permute(raw_coll, n_coll_total, feistel_keys["C"]) + 1
        guar_perm_ids = feistel_permute(raw_guar, n_guar_total, feistel_keys["GU"]) + 1

        # 2. Group -> Obligor -> Facility hierarchy (sorted by local group id)
        ob_local_g_s = _assign_to_bins_at_least_one(rng, n_so, n_sg)
        ob_local_g_n = _assign_to_bins_at_least_one(rng, n_no, n_ng) + n_sg
        ob_local_g = np.concatenate([ob_local_g_s, ob_local_g_n])

        fac_local_ob_s = _assign_to_bins_at_least_one(rng, n_sf, n_so)
        fac_local_ob_n = _assign_to_bins_at_least_one(rng, n_nf, n_no) + n_so
        fac_local_ob = np.concatenate([fac_local_ob_s, fac_local_ob_n])
        fac_local_g = ob_local_g[fac_local_ob]

        g_sizes = np.bincount(fac_local_g, minlength=n_g_b).astype(np.int32)
        g_starts = (np.cumsum(g_sizes) - g_sizes).astype(np.int32)

        # 3. Generate dim_obligor attributes
        ob_type = sample_cdf(rng, OB_TYPE_CDF, n_ob_b)  # 0:SOV, 1:BANK, 2:FIN_CORP, 3:NON_FIN_CORP
        is_fi = (ob_type == 1) | (ob_type == 2)
        is_large_fi = is_fi & (rng.random(n_ob_b) < 0.30)
        ob_default = rng.random(n_ob_b) < 0.02

        pd_micro = sample_pd_micro(rng, n_ob_b)
        is_sov = ob_type == 0
        sov_zero = is_sov & (rng.random(n_ob_b) < 0.30)
        pd_micro[sov_zero] = 0

        # annual_sales_hkd (cents)
        sales_cents = np.empty(n_ob_b, dtype=np.int64)
        sales_null = np.zeros(n_ob_b, dtype=np.bool_)
        is_nonfin = ob_type == 3
        n_nonfin = int(is_nonfin.sum())
        if n_nonfin > 0:
            u_s = rng.random(n_nonfin)
            nf_vals = np.empty(n_nonfin, dtype=np.int64)
            nf_null = u_s < 0.02
            m_nonpos = (u_s >= 0.02) & (u_s < 0.03)
            m_sme = (u_s >= 0.03) & (u_s < 0.68)
            m_large = u_s >= 0.68

            nf_vals[nf_null] = 0
            if np.any(m_nonpos):
                cnt_np = int(m_nonpos.sum())
                is_neg = rng.random(cnt_np) < 0.50
                np_vals = np.zeros(cnt_np, dtype=np.int64)
                if np.any(is_neg):
                    np_vals[is_neg] = -rng.integers(100, 1_000_000_000, size=int(is_neg.sum()), dtype=np.int64)
                nf_vals[m_nonpos] = np_vals
            if np.any(m_sme):
                cnt_sme = int(m_sme.sum())
                # 10M to 500M HKD (in cents: 1e9 to 5e10)
                log_v = rng.uniform(math.log(1e7), math.log(5e8), size=cnt_sme)
                sme_v = np.clip(np.round(np.exp(log_v) * 100.0).astype(np.int64), 1_000_000_000, 50_000_000_000)
                # Ensure ~1% (and at least 1 if cnt_sme > 0) equals exact 500,000,000.00
                eq_mask = rng.random(cnt_sme) < 0.01
                if not np.any(eq_mask):
                    eq_mask[0] = True
                sme_v[eq_mask] = 50_000_000_000
                nf_vals[m_sme] = sme_v
            if np.any(m_large):
                cnt_lg = int(m_large.sum())
                log_v = rng.uniform(math.log(5.000001e8), math.log(5e10), size=cnt_lg)
                nf_vals[m_large] = np.maximum(50_000_000_100, np.round(np.exp(log_v) * 100.0).astype(np.int64))

            sales_cents[is_nonfin] = nf_vals
            sales_null[is_nonfin] = nf_null

            st["nf_sales_null_count"] += int(nf_null.sum())
            st["nf_sales_nonpos_count"] += int(m_nonpos.sum())
            st["nf_sme_count"] += int(m_sme.sum())
            st["nf_sales_eq_500m_count"] += int(np.sum((~nf_null) & (nf_vals == 50_000_000_000)))

        n_other_ob = n_ob_b - n_nonfin
        if n_other_ob > 0:
            log_v = rng.uniform(math.log(1e9), math.log(5e11), size=n_other_ob)
            sales_cents[~is_nonfin] = np.round(np.exp(log_v) * 100.0).astype(np.int64)

        # internal_grade: G01..G10 by PD quantile, D if default
        pd_edges = np.array([300, 600, 1200, 2500, 5000, 10000, 25000, 50000, 100000], dtype=np.int64)
        ig_idx = np.searchsorted(pd_edges, pd_micro).astype(np.int32)
        ig_idx[ob_default] = 10  # "D"

        # ext_rating: 40% NR (idx 17), 1% null (idx 18), 59% rated (0..16 loosely correlated with PD)
        u_rat = rng.random(n_ob_b)
        rat_idx = np.full(n_ob_b, 17, dtype=np.int32)  # NR
        rat_null_m = u_rat < 0.01
        rat_nr_m = (u_rat >= 0.01) & (u_rat < 0.41)
        rat_rated_m = u_rat >= 0.41
        rat_idx[rat_null_m] = 18  # None
        if np.any(rat_rated_m):
            n_r = int(rat_rated_m.sum())
            pd_norm = np.log(np.maximum(pd_micro[rat_rated_m], 100) / 100.0) / math.log(2000.0)
            noisy = np.clip(pd_norm * 16.0 + rng.normal(0.0, 2.0, size=n_r), 0.0, 16.0)
            rat_idx[rat_rated_m] = np.round(noisy).astype(np.int32)

        # Update obligor stats
        st["ob_type_counts"] += np.bincount(ob_type, minlength=4)
        st["fi_count"] += int(is_fi.sum())
        st["large_fi_count"] += int(is_large_fi.sum())
        st["large_fi_outside_fi"] += int(np.sum(is_large_fi & (~is_fi)))
        st["ob_default_count"] += int(ob_default.sum())
        st["sov_zero_pd_count"] += int(sov_zero.sum())
        st["pd_raw_min"] = min(st["pd_raw_min"], float(pd_micro.min()) * 1e-6)
        st["pd_raw_max"] = max(st["pd_raw_max"], float(pd_micro.max()) * 1e-6)
        st["defaulted_pd_eq_1"] += int(np.sum(ob_default & (pd_micro >= 1_000_000)))
        st["ext_nr_count"] += int(rat_nr_m.sum())
        st["ext_null_count"] += int(rat_null_m.sum())

        # 4. Generate fact_facility attributes
        fac_ccy = sample_cdf(rng, CURR_CDF, n_fac_b)
        fac_fx = FX_RATES_FLOAT[fac_ccy]
        drawn_hkd = np.exp(rng.uniform(math.log(10_000.0), math.log(500_000_000.0), size=n_fac_b))
        drawn_cents = np.maximum(
            MIN_DRAWN_CCY_CENTS[fac_ccy],
            np.round(drawn_hkd / fac_fx * 100.0).astype(np.int64),
        )
        accrued_cents = np.round(drawn_cents * rng.uniform(0.0, 0.02, size=n_fac_b)).astype(np.int64)
        has_undrawn = rng.random(n_fac_b) >= 0.40
        undrawn_cents = np.zeros(n_fac_b, dtype=np.int64)
        if np.any(has_undrawn):
            cnt_u = int(has_undrawn.sum())
            max_u_cents = np.round(500_000_000.0 / fac_fx[has_undrawn] * 100.0).astype(np.int64)
            u_raw = np.round(drawn_cents[has_undrawn] * rng.uniform(0.05, 1.50, size=cnt_u)).astype(np.int64)
            undrawn_cents[has_undrawn] = np.clip(u_raw, 100, max_u_cents)

        fac_obs = sample_cdf(rng, OBS_TYPE_CDF, n_fac_b)
        fac_sen = (rng.random(n_fac_b) < 0.05).astype(np.int32)  # 0:SENIOR, 1:SUB
        fac_rem_days = rng.integers(30, 3651, size=n_fac_b, dtype=np.int32)
        fac_mat_days = AS_OF_DAYS + fac_rem_days

        fac_is_def = ob_default[fac_local_ob]
        spec_prov_cents = np.zeros(n_fac_b, dtype=np.int64)
        if np.any(fac_is_def):
            cnt_d = int(fac_is_def.sum())
            ratios = rng.uniform(0.05, 0.60, size=cnt_d)
            spec_prov_cents[fac_is_def] = np.round(drawn_cents[fac_is_def] * ratios).astype(np.int64)
            st["def_fac_count"] += cnt_d
            st["def_spec_prov_ratio_sum"] += float(ratios.sum())
        gen_prov_cents = np.round(drawn_cents * rng.uniform(0.0, 0.01, size=n_fac_b)).astype(np.int64)

        # Approximate HKD EAD for sizing collaterals & guarantees
        fac_ead_hkd = (
            (drawn_cents + accrued_cents + undrawn_cents * OBS_CCF_FLOAT[fac_obs]) * 0.01 * fac_fx
        )
        actual_drawn_hkd = drawn_cents * 0.01 * fac_fx
        st["fac_ccy_counts"] += np.bincount(fac_ccy, minlength=6)
        st["min_drawn_hkd"] = min(st["min_drawn_hkd"], float(actual_drawn_hkd.min()))
        st["max_drawn_hkd"] = max(st["max_drawn_hkd"], float(actual_drawn_hkd.max()))
        st["zero_undrawn_count"] += int(np.sum(~has_undrawn))
        st["sub_count"] += int(fac_sen.sum())
        st["non_def_spec_prov_nonzero"] += int(np.sum((~fac_is_def) & (spec_prov_cents != 0)))

        # 5. Generate dim_collateral & map_fac_coll (strictly intra-group sharing)
        f0 = rng.integers(0, n_fac_b, size=n_coll_b, dtype=np.int32)
        c_grp = fac_local_g[f0]
        c_gsz = g_sizes[c_grp]
        c_gst = g_starts[c_grp]
        c_is_super = c_grp < n_sg
        p_share = np.where(c_is_super, 0.28, 0.11)
        is_shared = (c_gsz >= 2) & (rng.random(n_coll_b) < p_share)

        k_arr = np.ones(n_coll_b, dtype=np.int32)
        sh_idx = np.flatnonzero(is_shared)
        n_sh = len(sh_idx)
        if n_sh > 0:
            sh_sz = c_gsz[sh_idx]
            sh_st = c_gst[sh_idx]
            sh_k = np.minimum(rng.integers(2, 9, size=n_sh, dtype=np.int32), sh_sz)
            k_arr[sh_idx] = sh_k

            mat_off = np.empty((n_sh, 8), dtype=np.int32)
            large_m = sh_sz >= 16
            small_m = ~large_m
            if np.any(small_m):
                cnt_sm = int(small_m.sum())
                sz_sm = sh_sz[small_m]
                off_sm = rng.integers(0, sz_sm, dtype=np.int32)
                sign_sm = np.where(rng.random(cnt_sm) < 0.5, 1, -1).astype(np.int32)
                j_grid = np.arange(8, dtype=np.int32)[None, :]
                mat_off[small_m] = (off_sm[:, None] + sign_sm[:, None] * j_grid) % sz_sm[:, None]

            if np.any(large_m):
                sz_lg = sh_sz[large_m]
                k_lg = sh_k[large_m]
                mat_lg = rng.integers(0, sz_lg[:, None], size=(len(sz_lg), 8), dtype=np.int32)

                def _has_dup(m_arr: np.ndarray, kk: np.ndarray) -> np.ndarray:
                    dup = np.zeros(len(kk), dtype=np.bool_)
                    for a in range(8):
                        for bb in range(a + 1, 8):
                            dup |= (bb < kk) & (m_arr[:, a] == m_arr[:, bb])
                    return dup

                for _ in range(4):
                    dup = _has_dup(mat_lg, k_lg)
                    if not np.any(dup):
                        break
                    d_i = np.flatnonzero(dup)
                    mat_lg[d_i] = rng.integers(0, sz_lg[d_i, None], size=(len(d_i), 8), dtype=np.int32)
                dup = _has_dup(mat_lg, k_lg)
                if np.any(dup):
                    d_i = np.flatnonzero(dup)
                    off_d = rng.integers(0, sz_lg[d_i], dtype=np.int32)
                    mat_lg[d_i] = (
                        off_d[:, None] + np.arange(8, dtype=np.int32)[None, :]
                    ) % sz_lg[d_i, None]
                mat_off[large_m] = mat_lg

            mat_off += sh_st[:, None]
            valid_m = np.arange(8, dtype=np.int32)[None, :] < sh_k[:, None]
            sh_facs_flat = mat_off[valid_m]
        else:
            sh_facs_flat = np.empty(0, dtype=np.int32)

        total_links = int(k_arr.sum())
        cum_k = np.cumsum(k_arr)
        starts_k = cum_k - k_arr
        map_coll_local = np.repeat(np.arange(n_coll_b, dtype=np.int32), k_arr)
        map_pledge_rank = (np.arange(total_links, dtype=np.int32) - np.repeat(starts_k, k_arr)) + 1
        is_link_shared = np.repeat(is_shared, k_arr)
        map_fac_local = np.empty(total_links, dtype=np.int32)
        map_fac_local[~is_link_shared] = f0[~is_shared]
        map_fac_local[is_link_shared] = sh_facs_flat
        first_fac = map_fac_local[starts_k]

        # Collateral attributes
        coll_type = sample_cdf(rng, COLL_TYPE_CDF_P1, n_coll_b)  # 0:CASH, 1:FIN_EQUITY, 2:RRE, 3:CRE
        # Currency: 80% same as first linked facility, 20% strictly different
        first_ccy = fac_ccy[first_fac]
        same_ccy = rng.random(n_coll_b) < 0.80
        coll_ccy = first_ccy.copy()
        if np.any(~same_ccy):
            diff_n = int(np.sum(~same_ccy))
            shift = rng.integers(1, 6, size=diff_n, dtype=np.int32)
            coll_ccy[~same_ccy] = (first_ccy[~same_ccy] + shift) % 6

        # Market value: 0.2 to 1.8x sum of pledged facilities' HKD EAD
        sum_ead_hkd = np.bincount(
            map_coll_local, weights=fac_ead_hkd[map_fac_local], minlength=n_coll_b
        )
        mv_hkd = sum_ead_hkd * rng.uniform(0.2, 1.8, size=n_coll_b)
        mv_cents = np.maximum(100, np.round(mv_hkd / FX_RATES_FLOAT[coll_ccy] * 100.0).astype(np.int64))

        # Dates: CASH always has maturity_date across 4 regimes; others 90% null maturity_date
        coll_issue = np.empty(n_coll_b, dtype=np.int32)
        coll_mat = np.zeros(n_coll_b, dtype=np.int32)
        coll_mat_null = np.zeros(n_coll_b, dtype=np.bool_)

        is_cash = coll_type == 0
        n_cash = int(is_cash.sum())
        if n_cash > 0:
            cash_fac_rem = fac_rem_days[first_fac[is_cash]]
            cash_reg = sample_cdf(rng, np.array([0.40, 0.70, 0.85, 1.00]), n_cash)
            c_iss, c_mat = _generate_tenor_dates(rng, cash_fac_rem, cash_reg)
            coll_issue[is_cash] = c_iss
            coll_mat[is_cash] = c_mat
            coll_mat_null[is_cash] = False

            c_rem = c_mat - AS_OF_DAYS
            c_orig = c_mat - c_iss
            st["coll_cash_has_mat"] += n_cash
            st["coll_cash_shorter"] += int(np.sum(c_rem < cash_fac_rem))
            st["coll_cash_orig_lt_1y"] += int(np.sum(c_orig < 365))
            st["coll_cash_rem_le_90d"] += int(np.sum(c_rem <= 90))

        n_noncash = n_coll_b - n_cash
        if n_noncash > 0:
            nc_null = rng.random(n_noncash) < 0.90
            coll_mat_null[~is_cash] = nc_null
            coll_issue[~is_cash] = AS_OF_DAYS - rng.integers(30, 1825, size=n_noncash, dtype=np.int32)
            nc_mat = np.zeros(n_noncash, dtype=np.int32)
            has_m = ~nc_null
            if np.any(has_m):
                nc_mat[has_m] = AS_OF_DAYS + rng.integers(30, 3650, size=int(has_m.sum()), dtype=np.int32)
            coll_mat[~is_cash] = nc_mat
            st["coll_noncash_total"] += n_noncash
            st["coll_noncash_null_mat"] += int(nc_null.sum())

        # seller_call_date: ~3% non-null
        has_call = rng.random(n_coll_b) < 0.03
        coll_call = np.zeros(n_coll_b, dtype=np.int32)
        coll_call_null = ~has_call
        if np.any(has_call):
            cnt_c = int(has_call.sum())
            raw_call = AS_OF_DAYS + rng.integers(10, 1000, size=cnt_c, dtype=np.int32)
            # Keep call_date <= maturity_date when maturity_date is present
            c_has_m = ~coll_mat_null[has_call]
            if np.any(c_has_m):
                raw_call[c_has_m] = np.minimum(raw_call[c_has_m], coll_mat[has_call][c_has_m])
            coll_call[has_call] = raw_call

        # Phase 2: split half of CRE -> OTHER_PHYSICAL using dedicated independent RNG
        cre_flip = rng_p2.random(n_coll_b) < 0.50
        if phase == 2:
            coll_type = np.where((coll_type == 3) & cre_flip, 4, coll_type).astype(np.int32)

        st["coll_type_counts"] += np.bincount(coll_type, minlength=5)
        st["coll_single_count"] += int(np.sum(~is_shared))
        st["coll_shared_count"] += int(n_sh)
        st["coll_super_total"] += int(np.sum(c_is_super))
        st["coll_super_shared"] += int(np.sum(c_is_super & is_shared))
        st["coll_norm_total"] += int(np.sum(~c_is_super))
        st["coll_norm_shared"] += int(np.sum((~c_is_super) & is_shared))
        st["coll_same_ccy_count"] += int(np.sum(same_ccy))
        st["coll_seller_call_count"] += int(np.sum(has_call))

        # 6. Generate fact_guarantee (exact n_guar_b guarantees, 1..3 per guaranteed facility)
        if n_guar_b > 0:
            # Draw counts 1 (68%), 2 (22%), 3 (10%) until sum >= n_guar_b
            est_f = min(n_fac_b, int(math.ceil(n_guar_b / 1.15)) + 64)
            g_cnts = sample_cdf(rng, np.array([0.68, 0.90, 1.00]), est_f) + 1
            csum = np.cumsum(g_cnts)
            if csum[-1] < n_guar_b:
                extra_f = n_fac_b - est_f
                if extra_f > 0:
                    g_cnts = np.concatenate([g_cnts, np.ones(extra_f, dtype=np.int32)])
                    csum = np.cumsum(g_cnts)
            cut = int(np.searchsorted(csum, n_guar_b)) + 1
            g_cnts = g_cnts[:cut].copy()
            overflow = int(csum[cut - 1] - n_guar_b)
            if overflow > 0:
                g_cnts[-1] -= overflow
            n_gfac = len(g_cnts)
            chosen_facs = rng.choice(n_fac_b, size=n_gfac, replace=False).astype(np.int32)
            guar_fac_local = np.repeat(chosen_facs, g_cnts)
            st["guaranteed_fac_count"] += n_gfac

            # Guarantor pools within batch obligors
            pool_sov = np.flatnonzero((ob_type == 0) & (~ob_default)).astype(np.int32)
            pool_bank = np.flatnonzero((ob_type == 1) & (~ob_default)).astype(np.int32)
            pool_low = np.flatnonzero((~ob_default) & (pd_micro <= 2000)).astype(np.int32)
            pool_nondef = np.flatnonzero(~ob_default).astype(np.int32)
            pool_def = np.flatnonzero(ob_default).astype(np.int32)
            pool_any = np.arange(n_ob_b, dtype=np.int32)

            if len(pool_nondef) == 0:
                pool_nondef = pool_any
            if len(pool_sov) == 0:
                pool_sov = pool_nondef
            if len(pool_bank) == 0:
                pool_bank = pool_nondef
            if len(pool_low) == 0:
                pool_low = pool_nondef
            if len(pool_def) == 0:
                pool_def = pool_any

            # 10% SOV, 15% BANK, 15% low_pd, 55% nondef, 5% default
            g_cat = sample_cdf(rng, np.array([0.10, 0.25, 0.40, 0.95, 1.00]), n_guar_b)
            guar_ob_local = np.empty(n_guar_b, dtype=np.int32)
            for cat_i, pool in enumerate((pool_sov, pool_bank, pool_low, pool_nondef, pool_def)):
                m_cat = g_cat == cat_i
                if np.any(m_cat):
                    guar_ob_local[m_cat] = pool[rng.integers(0, len(pool), size=int(m_cat.sum()))]

            # Ensure guarantor != borrower
            borrower_local = fac_local_ob[guar_fac_local]
            same_ob = guar_ob_local == borrower_local
            if np.any(same_ob):
                guar_ob_local[same_ob] = (guar_ob_local[same_ob] + 1) % n_ob_b

            # Currency: 80% same as facility, 20% different
            gf_ccy = fac_ccy[guar_fac_local]
            g_same_ccy = rng.random(n_guar_b) < 0.80
            guar_ccy = gf_ccy.copy()
            if np.any(~g_same_ccy):
                diff_n = int(np.sum(~g_same_ccy))
                guar_ccy[~g_same_ccy] = (gf_ccy[~g_same_ccy] + rng.integers(1, 6, size=diff_n, dtype=np.int32)) % 6

            # Guarantee amount: 0.2 to 1.2x facility HKD EAD
            g_amt_hkd = fac_ead_hkd[guar_fac_local] * rng.uniform(0.2, 1.2, size=n_guar_b)
            guar_amt_cents = np.maximum(
                100, np.round(g_amt_hkd / FX_RATES_FLOAT[guar_ccy] * 100.0).astype(np.int64)
            )

            # Tenor dates (non-null maturity_date)
            g_reg = sample_cdf(rng, np.array([0.50, 0.80, 0.90, 1.00]), n_guar_b)
            guar_issue, guar_mat = _generate_tenor_dates(rng, fac_rem_days[guar_fac_local], g_reg)

            # seller_call_date: ~5% non-null (half <= 90d, half > 90d)
            g_has_call = rng.random(n_guar_b) < 0.05
            guar_call = np.zeros(n_guar_b, dtype=np.int32)
            guar_call_null = ~g_has_call
            if np.any(g_has_call):
                cnt_gc = int(g_has_call.sum())
                short_c = rng.random(cnt_gc) < 0.50
                gc_days = np.empty(cnt_gc, dtype=np.int32)
                if np.any(short_c):
                    gc_days[short_c] = AS_OF_DAYS + rng.integers(10, 90, size=int(short_c.sum()), dtype=np.int32)
                if np.any(~short_c):
                    gc_days[~short_c] = AS_OF_DAYS + rng.integers(91, 730, size=int(np.sum(~short_c)), dtype=np.int32)
                guar_call[g_has_call] = np.minimum(gc_days, guar_mat[g_has_call])

            # Guarantee stats (including exact FIRB RW comparison)
            rw_bor = compute_firb_rw_vec(
                ob_type[borrower_local],
                is_large_fi[borrower_local],
                sales_cents[borrower_local],
                sales_null[borrower_local],
                pd_micro[borrower_local],
                ob_default[borrower_local],
                fac_sen[guar_fac_local] == 1,
                phase,
            )
            rw_gua = compute_firb_rw_vec(
                ob_type[guar_ob_local],
                is_large_fi[guar_ob_local],
                sales_cents[guar_ob_local],
                sales_null[guar_ob_local],
                pd_micro[guar_ob_local],
                ob_default[guar_ob_local],
                np.zeros(n_guar_b, dtype=np.bool_),
                phase,
            )
            better = (~ob_default[borrower_local]) & (~ob_default[guar_ob_local]) & (rw_gua < rw_bor - 1e-12)
            st["guar_same_ccy_count"] += int(np.sum(g_same_ccy))
            st["guar_better_count"] += int(np.sum(better))
            st["guar_sov_bank_count"] += int(np.sum((ob_type[guar_ob_local] == 0) | (ob_type[guar_ob_local] == 1)))
            st["guar_def_count"] += int(np.sum(ob_default[guar_ob_local]))
            st["guar_seller_call_count"] += int(np.sum(g_has_call))
        else:
            guar_fac_local = np.empty(0, dtype=np.int32)
            guar_ob_local = np.empty(0, dtype=np.int32)
            guar_ccy = np.empty(0, dtype=np.int32)
            guar_amt_cents = np.empty(0, dtype=np.int64)
            guar_issue = np.empty(0, dtype=np.int32)
            guar_mat = np.empty(0, dtype=np.int32)
            guar_call = np.empty(0, dtype=np.int32)
            guar_call_null = np.empty(0, dtype=np.bool_)

        # 7. Shuffle each table within batch, mix traps into batch 0, and write
        # --- dim_obligor ---
        p_ob = rng.permutation(n_ob_b)
        tbl_ob = pa.Table.from_arrays(
            [
                format_ids_arrow(b"O", ob_perm_ids[p_ob], widths["O"]),
                format_ids_arrow(b"G", g_perm_ids[ob_local_g[p_ob]], widths["G"]),
                take_strings(PA_OBLIGOR_TYPES, ob_type[p_ob]),
                pa.array(is_large_fi[p_ob], type=pa.bool_()),
                int64_to_decimal128(sales_cents[p_ob], 18, 2, sales_null[p_ob]),
                take_strings(PA_INTERNAL_GRADES, ig_idx[p_ob]),
                int64_to_decimal128(pd_micro[p_ob], 9, 6),
                take_strings(PA_EXT_RATINGS_NULL, rat_idx[p_ob]),
                pa.array(ob_default[p_ob], type=pa.bool_()),
            ],
            schema=SCHEMA_DIM_OBLIGOR,
        )
        if b == 0:
            tbl_ob = _mix_and_shuffle_table(tbl_ob, traps["dim_obligor"], rng)
        w_ob.write(tbl_ob)
        del tbl_ob, p_ob

        # --- fact_facility ---
        p_fac = rng.permutation(n_fac_b)
        tbl_fac = pa.Table.from_arrays(
            [
                format_ids_arrow(b"F", fac_perm_ids[p_fac], widths["F"]),
                format_ids_arrow(b"O", ob_perm_ids[fac_local_ob[p_fac]], widths["O"]),
                take_strings(PA_CURRENCIES, fac_ccy[p_fac]),
                int64_to_decimal128(drawn_cents[p_fac], 18, 2),
                int64_to_decimal128(accrued_cents[p_fac], 18, 2),
                int64_to_decimal128(undrawn_cents[p_fac], 18, 2),
                take_strings(PA_OBS_TYPES, fac_obs[p_fac]),
                take_strings(PA_SENIORITIES, fac_sen[p_fac]),
                days_to_date32(fac_mat_days[p_fac]),
                int64_to_decimal128(spec_prov_cents[p_fac], 18, 2),
                int64_to_decimal128(gen_prov_cents[p_fac], 18, 2),
            ],
            schema=SCHEMA_FACT_FACILITY,
        )
        if b == 0:
            tbl_fac = _mix_and_shuffle_table(tbl_fac, traps["fact_facility"], rng)
        w_fac.write(tbl_fac)
        del tbl_fac, p_fac

        # --- dim_collateral ---
        p_coll = rng.permutation(n_coll_b)
        tbl_coll = pa.Table.from_arrays(
            [
                format_ids_arrow(b"C", coll_perm_ids[p_coll], widths["C"]),
                take_strings(PA_COLL_TYPES, coll_type[p_coll]),
                take_strings(PA_CURRENCIES, coll_ccy[p_coll]),
                int64_to_decimal128(mv_cents[p_coll], 18, 2),
                days_to_date32(coll_issue[p_coll]),
                days_to_date32(coll_mat[p_coll], coll_mat_null[p_coll]),
                days_to_date32(coll_call[p_coll], coll_call_null[p_coll]),
            ],
            schema=SCHEMA_DIM_COLLATERAL,
        )
        if b == 0:
            tbl_coll = _mix_and_shuffle_table(tbl_coll, traps["dim_collateral"], rng)
        w_coll.write(tbl_coll)
        del tbl_coll, p_coll

        # --- map_fac_coll ---
        p_map = rng.permutation(total_links)
        tbl_map = pa.Table.from_arrays(
            [
                format_ids_arrow(b"F", fac_perm_ids[map_fac_local[p_map]], widths["F"]),
                format_ids_arrow(b"C", coll_perm_ids[map_coll_local[p_map]], widths["C"]),
                pa.array(map_pledge_rank[p_map], type=pa.int32()),
            ],
            schema=SCHEMA_MAP_FAC_COLL,
        )
        if b == 0:
            tbl_map = _mix_and_shuffle_table(tbl_map, traps["map_fac_coll"], rng)
        w_map.write(tbl_map)
        del tbl_map, p_map

        # --- fact_guarantee ---
        p_guar = rng.permutation(n_guar_b)
        tbl_guar = pa.Table.from_arrays(
            [
                format_ids_arrow(b"GU", guar_perm_ids[p_guar], widths["GU"]),
                format_ids_arrow(b"F", fac_perm_ids[guar_fac_local[p_guar]], widths["F"]),
                format_ids_arrow(b"O", ob_perm_ids[guar_ob_local[p_guar]], widths["O"]),
                take_strings(PA_CURRENCIES, guar_ccy[p_guar]),
                int64_to_decimal128(guar_amt_cents[p_guar], 18, 2),
                days_to_date32(guar_issue[p_guar]),
                days_to_date32(guar_mat[p_guar]),
                days_to_date32(guar_call[p_guar], guar_call_null[p_guar]),
            ],
            schema=SCHEMA_FACT_GUARANTEE,
        )
        if b == 0:
            tbl_guar = _mix_and_shuffle_table(tbl_guar, traps["fact_guarantee"], rng)
        w_guar.write(tbl_guar)
        del tbl_guar, p_guar

        sg_off += n_sg
        so_off += n_so
        sf_off += n_sf
        ng_off += n_ng
        no_off += n_no
        nf_off += n_nf
        coll_off += n_coll_b
        guar_off += n_guar_b

    row_counts = {
        "dim_obligor": w_ob.close(),
        "fact_facility": w_fac.close(),
        "dim_collateral": w_coll.close(),
        "map_fac_coll": w_map.close(),
        "fact_guarantee": w_guar.close(),
    }
    totals = {
        "n_coll": n_coll_total,
        "n_guar": n_guar_total,
    }
    return row_counts, st, totals


# ---------------------------------------------------------------------------
# Retail Book Streaming Generator
# ---------------------------------------------------------------------------

def generate_retail_batches(
    out_dir: Path,
    n_retail: int,
    widths: dict[str, int],
    feistel_keys: dict[str, tuple[np.uint64, ...]],
    batch_seeds: list[np.random.SeedSequence],
    traps: dict[str, Any],
) -> tuple[dict[str, int], dict[str, Any], dict[str, int]]:
    n_batches = len(batch_seeds)
    ret_parts = partition_int(n_retail, n_batches)
    prop_parts = [max(1, min(r, int(round(r / 1.125)))) if r > 0 else 0 for r in ret_parts]
    n_prop_total = sum(prop_parts)

    widths["P"] = max(9, len(str(max(1, n_prop_total))))
    widths["RO"] = max(9, len(str(max(1, n_prop_total))))

    w_prop = RowGroupBufferedWriter(out_dir / "dim_property.parquet", SCHEMA_DIM_PROPERTY)
    w_ret = RowGroupBufferedWriter(out_dir / "fact_retail_mortgage.parquet", SCHEMA_FACT_RETAIL_MORTGAGE)

    # LTV categories: 6 open intervals + 5 exact boundaries (11 total)
    ltv_cat_cdf = np.cumsum(
        np.array([0.25, 0.02, 0.16, 0.02, 0.25, 0.02, 0.12, 0.02, 0.07, 0.02, 0.05])
    )
    ltv_cat_cdf[-1] = 1.0
    ccf_choices = np.array([100_000, 400_000, 1_000_000], dtype=np.int64)
    ccf_cdf = np.array([0.40, 0.80, 1.00], dtype=np.float64)
    same_ccy_cdf = np.array([0.92, 0.97, 1.00], dtype=np.float64)  # HKD, USD, CNY
    fx_loan_ccys = np.array([1, 2, 3, 4, 5], dtype=np.int32)       # USD, CNY, EUR, JPY, GBP

    st: dict[str, Any] = {
        "n_props": n_prop_total,
        "n_retail": n_retail,
        "single_lien_props": 0,
        "multi_lien_props": 0,
        "same_rank_props": 0,
        "ltv_bucket_counts": np.zeros(6, dtype=np.int64),
        "exact_ltv_counts": {k: 0 for k in ("0.50", "0.60", "0.80", "0.90", "1.00")},
        "is_ipre_count": 0,
        "is_reg_rre_count": 0,
        "reval_trigger_count": 0,
        "fx_mismatch_count": 0,
        "fx_hedged_given_mismatch": 0,
        "ccf_counts": np.zeros(3, dtype=np.int64),
        "default_count": 0,
        "lgd_raw_min": 1.0,
        "lgd_raw_max": 0.0,
        "el_be_min": 1.0,
        "el_be_max": 0.0,
        "el_be_gt_lgd_default_count": 0,
    }

    prop_off = 0
    ret_off = 0

    for b in range(n_batches):
        rng = np.random.default_rng(batch_seeds[b])
        n_ret_b = ret_parts[b]
        n_prop_b = prop_parts[b]
        if n_ret_b == 0:
            continue

        raw_prop = np.arange(prop_off, prop_off + n_prop_b, dtype=np.int64)
        raw_ret = np.arange(ret_off, ret_off + n_ret_b, dtype=np.int64)
        prop_perm_ids = feistel_permute(raw_prop, n_prop_total, feistel_keys["P"]) + 1
        ro_perm_ids = feistel_permute(raw_prop, n_prop_total, feistel_keys["RO"]) + 1
        ret_perm_ids = feistel_permute(raw_ret, n_retail, feistel_keys["M"]) + 1

        # 1. Property structure: exact n_ret_b mortgages across n_prop_b properties
        # Pattern codes: 0=[1], 1=[1,2], 2=[1,1], 3=[1,2,2]
        extra = n_ret_b - n_prop_b
        n_triple = min(extra // 2, int(round(0.005 * n_prop_b)))
        n_double = extra - 2 * n_triple
        n_same_double = int(round(0.13 * n_double))
        n_diff_double = n_double - n_same_double
        n_single = n_prop_b - n_double - n_triple

        patterns = np.empty(n_prop_b, dtype=np.int32)
        patterns[:n_single] = 0
        patterns[n_single : n_single + n_diff_double] = 1
        patterns[n_single + n_diff_double : n_single + n_double] = 2
        patterns[n_single + n_double :] = 3
        rng.shuffle(patterns)

        loans_per_prop = np.where(patterns == 0, 1, np.where(patterns == 3, 3, 2)).astype(np.int32)
        st["single_lien_props"] += n_single
        st["multi_lien_props"] += n_double + n_triple
        st["same_rank_props"] += n_same_double + n_triple

        # 2. Property attributes (valuations in multiples of 100,000.00 HKD for exact LTV boundaries)
        loc_idx = (rng.random(n_prop_b) >= 0.90).astype(np.int32)  # 90% HK, 10% NON_HK
        orig_units = rng.integers(20, 501, size=n_prop_b, dtype=np.int64)
        orig_val_cents = orig_units * 10_000_000
        reval_trigger = rng.random(n_prop_b) < 0.10
        curr_units = np.maximum(
            10, np.round(orig_units * rng.uniform(0.75, 1.25, size=n_prop_b)).astype(np.int64)
        )
        curr_val_cents = curr_units * 10_000_000
        eff_val_cents = np.where(reval_trigger, curr_val_cents, orig_val_cents)
        is_completed = rng.random(n_prop_b) < 0.95
        is_reg_rre = rng.random(n_prop_b) < 0.95

        st["reval_trigger_count"] += int(reval_trigger.sum())
        st["is_reg_rre_count"] += int(is_reg_rre.sum())

        # 3. Target property LTV covering all 6 buckets + 5 exact boundaries
        ltv_cat = sample_cdf(rng, ltv_cat_cdf, n_prop_b)
        target_tot_cents = np.empty(n_prop_b, dtype=np.int64)
        is_exact_prop = np.zeros(n_prop_b, dtype=np.bool_)

        interval_specs = (
            (0, 0.15, 0.495),
            (2, 0.505, 0.595),
            (4, 0.605, 0.795),
            (6, 0.805, 0.895),
            (8, 0.905, 0.995),
            (10, 1.01, 1.25),
        )
        for cat_code, lo, hi in interval_specs:
            m = ltv_cat == cat_code
            if np.any(m):
                ratio = rng.uniform(lo, hi, size=int(m.sum()))
                target_tot_cents[m] = np.round(eff_val_cents[m] * ratio).astype(np.int64)

        exact_specs = ((1, 50, "0.50"), (3, 60, "0.60"), (5, 80, "0.80"), (7, 90, "0.90"), (9, 100, "1.00"))
        for cat_code, pct, label in exact_specs:
            m = ltv_cat == cat_code
            if np.any(m):
                target_tot_cents[m] = (eff_val_cents[m] // 100) * pct
                is_exact_prop[m] = True
                st["exact_ltv_counts"][label] += int(m.sum())

        # Map property total LTV category to 6 STC buckets for manifest
        prop_bucket = np.select(
            [ltv_cat <= 1, ltv_cat <= 3, ltv_cat <= 5, ltv_cat <= 7, ltv_cat <= 9],
            [0, 1, 2, 3, 4],
            default=5,
        )
        st["ltv_bucket_counts"] += np.bincount(prop_bucket, minlength=6)

        # 4. Expand properties -> mortgages with lien ranks and split amounts
        ret_prop_local = np.repeat(np.arange(n_prop_b, dtype=np.int32), loans_per_prop)
        cum_l = np.cumsum(loans_per_prop)
        starts_l = cum_l - loans_per_prop
        pos_in_prop = np.arange(n_ret_b, dtype=np.int32) - np.repeat(starts_l, loans_per_prop)
        pat_per_loan = patterns[ret_prop_local]

        # lien_rank: pattern 0 -> [1]; pattern 1 -> [1,2]; pattern 2 -> [1,1]; pattern 3 -> [1,2,2]
        lien_rank = np.ones(n_ret_b, dtype=np.int32)
        lien_rank[(pat_per_loan == 1) & (pos_in_prop == 1)] = 2
        lien_rank[(pat_per_loan == 3) & (pos_in_prop >= 1)] = 2

        # Split target_tot_cents across each property's mortgages
        loan_tot_hkd_cents = np.empty(n_ret_b, dtype=np.int64)
        # Single-loan properties
        m0_l = pat_per_loan == 0
        loan_tot_hkd_cents[m0_l] = target_tot_cents[ret_prop_local[m0_l]]

        # Double-loan properties ([1,2] and [1,1])
        for pat_code, lo_f, hi_f in ((1, 0.55, 0.80), (2, 0.35, 0.65)):
            p_m = patterns == pat_code
            if np.any(p_m):
                cnt_p = int(p_m.sum())
                tot_p = target_tot_cents[p_m]
                l1 = np.round(tot_p * rng.uniform(lo_f, hi_f, size=cnt_p)).astype(np.int64)
                l1 = np.clip(l1, 10_000, tot_p - 10_000)
                l2 = tot_p - l1
                s_idx = starts_l[p_m]
                loan_tot_hkd_cents[s_idx] = l1
                loan_tot_hkd_cents[s_idx + 1] = l2

        # Triple-loan properties ([1,2,2])
        p3_m = patterns == 3
        if np.any(p3_m):
            cnt_p3 = int(p3_m.sum())
            tot_p3 = target_tot_cents[p3_m]
            l1 = np.round(tot_p3 * rng.uniform(0.50, 0.70, size=cnt_p3)).astype(np.int64)
            l1 = np.clip(l1, 10_000, tot_p3 - 20_000)
            rem3 = tot_p3 - l1
            l2 = rem3 // 2
            l3 = rem3 - l2
            s_idx = starts_l[p3_m]
            loan_tot_hkd_cents[s_idx] = l1
            loan_tot_hkd_cents[s_idx + 1] = l2
            loan_tot_hkd_cents[s_idx + 2] = l3

        # 5. Mortgage currencies (exact-boundary properties stay HKD; overall ~5% mismatch, 30% hedged)
        loan_exact = is_exact_prop[ret_prop_local]
        loan_ccy = np.zeros(n_ret_b, dtype=np.int32)
        inc_ccy = np.zeros(n_ret_b, dtype=np.int32)
        is_fx_hedged = np.zeros(n_ret_b, dtype=np.bool_)

        non_ex = ~loan_exact
        n_non_ex = int(non_ex.sum())
        if n_non_ex > 0:
            # 0.05 / 0.90 ≈ 5.556% of non-exact loans -> 5.0% overall
            fx_mis = rng.random(n_non_ex) < (0.05 / 0.90)
            lc = np.zeros(n_non_ex, dtype=np.int32)
            ic = np.zeros(n_non_ex, dtype=np.int32)
            hd = np.zeros(n_non_ex, dtype=np.bool_)

            n_mis = int(fx_mis.sum())
            if n_mis > 0:
                ic[fx_mis] = 0  # HKD income
                lc[fx_mis] = fx_loan_ccys[rng.integers(0, len(fx_loan_ccys), size=n_mis)]
                hd[fx_mis] = rng.random(n_mis) < 0.30

            n_match = n_non_ex - n_mis
            if n_match > 0:
                c_same = sample_cdf(rng, same_ccy_cdf, n_match)
                lc[~fx_mis] = c_same
                ic[~fx_mis] = c_same

            loan_ccy[non_ex] = lc
            inc_ccy[non_ex] = ic
            is_fx_hedged[non_ex] = hd

        # Convert nominal total to loan_currency cents and split into drawn/accrued/undrawn
        tot_ccy_cents = np.where(
            loan_ccy == 0,
            loan_tot_hkd_cents,
            np.maximum(100, np.round(loan_tot_hkd_cents / FX_RATES_FLOAT[loan_ccy]).astype(np.int64)),
        )
        p_undrawn = np.where(lien_rank >= 2, 0.60, 0.25)
        has_undrawn = rng.random(n_ret_b) < p_undrawn
        undrawn_cents = np.where(
            has_undrawn,
            np.round(tot_ccy_cents * rng.uniform(0.10, 0.40, size=n_ret_b)).astype(np.int64),
            0,
        )
        rem_cents = tot_ccy_cents - undrawn_cents
        accrued_cents = np.round(rem_cents * rng.uniform(0.0, 0.01, size=n_ret_b)).astype(np.int64)
        drawn_cents = rem_cents - accrued_cents

        # Remaining mortgage attributes
        is_ipre = rng.random(n_ret_b) < 0.15
        ccf_idx = sample_cdf(rng, ccf_cdf, n_ret_b)
        ccf_micro = ccf_choices[ccf_idx]
        ret_default = rng.random(n_ret_b) < 0.015
        pd_micro = sample_pd_micro(rng, n_ret_b)
        lgd_micro = np.clip(
            np.round(rng.uniform(0.01, 0.60, size=n_ret_b) * 1_000_000.0).astype(np.int64),
            10_000,
            600_000,
        )
        el_be_micro = np.zeros(n_ret_b, dtype=np.int64)
        spec_prov_cents = np.zeros(n_ret_b, dtype=np.int64)
        if np.any(ret_default):
            cnt_rd = int(ret_default.sum())
            el_be_micro[ret_default] = np.clip(
                np.round(rng.uniform(0.0, 0.70, size=cnt_rd) * 1_000_000.0).astype(np.int64),
                0,
                700_000,
            )
            spec_prov_cents[ret_default] = np.round(
                drawn_cents[ret_default] * rng.uniform(0.05, 0.60, size=cnt_rd)
            ).astype(np.int64)
            st["el_be_gt_lgd_default_count"] += int(
                np.sum(el_be_micro[ret_default] > lgd_micro[ret_default])
            )
        gen_prov_cents = np.round(drawn_cents * rng.uniform(0.0, 0.01, size=n_ret_b)).astype(np.int64)

        # Update retail stats
        fx_mis_all = loan_ccy != inc_ccy
        st["is_ipre_count"] += int(is_ipre.sum())
        st["fx_mismatch_count"] += int(fx_mis_all.sum())
        st["fx_hedged_given_mismatch"] += int(np.sum(fx_mis_all & is_fx_hedged))
        st["ccf_counts"] += np.bincount(ccf_idx, minlength=3)
        st["default_count"] += int(ret_default.sum())
        st["lgd_raw_min"] = min(st["lgd_raw_min"], float(lgd_micro.min()) * 1e-6)
        st["lgd_raw_max"] = max(st["lgd_raw_max"], float(lgd_micro.max()) * 1e-6)
        st["el_be_min"] = min(st["el_be_min"], float(el_be_micro.min()) * 1e-6)
        st["el_be_max"] = max(st["el_be_max"], float(el_be_micro.max()) * 1e-6)

        # 6. Shuffle & write dim_property and fact_retail_mortgage
        p_prop = rng.permutation(n_prop_b)
        tbl_prop = pa.Table.from_arrays(
            [
                format_ids_arrow(b"P", prop_perm_ids[p_prop], widths["P"]),
                take_strings(PA_LOCATION_CODES, loc_idx[p_prop]),
                int64_to_decimal128(orig_val_cents[p_prop], 18, 2),
                int64_to_decimal128(curr_val_cents[p_prop], 18, 2),
                pa.array(reval_trigger[p_prop], type=pa.bool_()),
                pa.array(is_completed[p_prop], type=pa.bool_()),
                pa.array(is_reg_rre[p_prop], type=pa.bool_()),
            ],
            schema=SCHEMA_DIM_PROPERTY,
        )
        if b == 0:
            tbl_prop = _mix_and_shuffle_table(tbl_prop, traps["dim_property"], rng)
        w_prop.write(tbl_prop)
        del tbl_prop, p_prop

        p_ret = rng.permutation(n_ret_b)
        tbl_ret = pa.Table.from_arrays(
            [
                format_ids_arrow(b"M", ret_perm_ids[p_ret], widths["M"]),
                format_ids_arrow(b"RO", ro_perm_ids[ret_prop_local[p_ret]], widths["RO"]),
                format_ids_arrow(b"P", prop_perm_ids[ret_prop_local[p_ret]], widths["P"]),
                pa.array(lien_rank[p_ret], type=pa.int32()),
                take_strings(PA_CURRENCIES, loan_ccy[p_ret]),
                take_strings(PA_CURRENCIES, inc_ccy[p_ret]),
                pa.array(is_fx_hedged[p_ret], type=pa.bool_()),
                pa.array(is_ipre[p_ret], type=pa.bool_()),
                int64_to_decimal128(drawn_cents[p_ret], 18, 2),
                int64_to_decimal128(accrued_cents[p_ret], 18, 2),
                int64_to_decimal128(undrawn_cents[p_ret], 18, 2),
                int64_to_decimal128(ccf_micro[p_ret], 9, 6),
                int64_to_decimal128(pd_micro[p_ret], 9, 6),
                int64_to_decimal128(lgd_micro[p_ret], 9, 6),
                int64_to_decimal128(el_be_micro[p_ret], 9, 6),
                pa.array(ret_default[p_ret], type=pa.bool_()),
                int64_to_decimal128(spec_prov_cents[p_ret], 18, 2),
                int64_to_decimal128(gen_prov_cents[p_ret], 18, 2),
            ],
            schema=SCHEMA_FACT_RETAIL_MORTGAGE,
        )
        if b == 0:
            tbl_ret = _mix_and_shuffle_table(tbl_ret, traps["fact_retail_mortgage"], rng)
        w_ret.write(tbl_ret)
        del tbl_ret, p_ret

        prop_off += n_prop_b
        ret_off += n_ret_b

    row_counts = {
        "dim_property": w_prop.close(),
        "fact_retail_mortgage": w_ret.close(),
    }
    totals = {"n_props": n_prop_total}
    return row_counts, st, totals


# ---------------------------------------------------------------------------
# Streaming Self-Verification (PK uniqueness, FK integrity, Trap 2 BFS)
# ---------------------------------------------------------------------------

def _parse_id_array(
    arr: pa.Array,
    prefix: str,
    width: int,
    max_id: int,
) -> tuple[np.ndarray, list[str]]:
    """Vectorized split of a StringArray into normal 1..max_id ints and T* trap IDs."""
    if len(arr) == 0:
        return np.empty(0, dtype=np.int64), []
    is_trap = pc.starts_with(arr, "T")
    trap_arr = pc.filter(arr, is_trap)
    trap_list = trap_arr.to_pylist() if len(trap_arr) > 0 else []

    norm_arr = pc.filter(arr, pc.invert(is_trap))
    m = len(norm_arr)
    if m == 0:
        return np.empty(0, dtype=np.int64), trap_list

    p = len(prefix)
    exp_len = p + width
    if not pc.all(pc.equal(pc.binary_length(norm_arr), exp_len)).as_py():
        raise AssertionError(f"Unexpected ID length for prefix {prefix}")
    if not pc.all(pc.starts_with(norm_arr, prefix)).as_py():
        raise AssertionError(f"Unexpected ID prefix, expected {prefix}")

    offsets = np.frombuffer(
        norm_arr.buffers()[1], dtype="<i4", count=m + 1, offset=norm_arr.offset * 4
    )
    raw_bytes = np.frombuffer(norm_arr.buffers()[2], dtype=np.uint8)
    mat = raw_bytes[offsets[0] : offsets[m]].reshape(m, exp_len)
    dig = mat[:, p:]
    if not (np.all(dig >= 48) and np.all(dig <= 57)):
        raise AssertionError(f"Non-digit characters in IDs with prefix {prefix}")
    vals = np.zeros(m, dtype=np.int64)
    for d in range(width):
        vals = vals * 10 + (dig[:, d] - 48)
    if not (np.all(vals >= 1) and np.all(vals <= max_id)):
        raise AssertionError(f"ID out of range [1, {max_id}] for prefix {prefix}")
    return vals, trap_list


def _mark_pk_seen(
    seen: np.ndarray,
    trap_seen: set[str],
    vals: np.ndarray,
    traps: list[str],
    label: str,
) -> None:
    if len(vals) > 0:
        if np.unique(vals).size != len(vals):
            raise AssertionError(f"Duplicate PK within chunk in {label}")
        if np.any(seen[vals]):
            raise AssertionError(f"Duplicate PK across chunks in {label}")
        seen[vals] = True
    for tid in traps:
        if tid in trap_seen:
            raise AssertionError(f"Duplicate trap PK {tid} in {label}")
        trap_seen.add(tid)


def _check_fk_exists(
    seen: np.ndarray,
    trap_seen: set[str],
    vals: np.ndarray,
    traps: list[str],
    label: str,
) -> None:
    if len(vals) > 0 and not np.all(seen[vals]):
        raise AssertionError(f"Missing normal FK target in {label}")
    for tid in traps:
        if tid not in trap_seen:
            raise AssertionError(f"Missing trap FK target {tid} in {label}")


def verify_outputs(
    out_dir: Path,
    totals: dict[str, int],
    widths: dict[str, int],
    trap2_expected_facs: dict[int, set[str]],
    trap2_expected_colls: dict[int, set[str]],
) -> dict[str, bool]:
    # --- Corporate tables ---
    seen_ob = np.zeros(totals["n_obligors"] + 1, dtype=np.bool_)
    trap_ob: set[str] = set()
    pf = pq.ParquetFile(out_dir / "dim_obligor.parquet")
    for rg in range(pf.num_row_groups):
        col = pf.read_row_group(rg, columns=["obligor_id"]).column(0)
        for chunk in col.chunks:
            vals, tr = _parse_id_array(chunk, "O", widths["O"], totals["n_obligors"])
            _mark_pk_seen(seen_ob, trap_ob, vals, tr, "dim_obligor.obligor_id")

    seen_fac = np.zeros(totals["n_corp"] + 1, dtype=np.bool_)
    trap_fac: set[str] = set()
    pf = pq.ParquetFile(out_dir / "fact_facility.parquet")
    for rg in range(pf.num_row_groups):
        tbl = pf.read_row_group(rg, columns=["facility_id", "obligor_id"])
        f_col = tbl.column("facility_id").combine_chunks()
        o_col = tbl.column("obligor_id").combine_chunks()
        f_vals, f_tr = _parse_id_array(f_col, "F", widths["F"], totals["n_corp"])
        _mark_pk_seen(seen_fac, trap_fac, f_vals, f_tr, "fact_facility.facility_id")
        o_vals, o_tr = _parse_id_array(o_col, "O", widths["O"], totals["n_obligors"])
        _check_fk_exists(seen_ob, trap_ob, o_vals, o_tr, "fact_facility.obligor_id -> dim_obligor")

    seen_coll = np.zeros(totals["n_coll"] + 1, dtype=np.bool_)
    trap_coll: set[str] = set()
    pf = pq.ParquetFile(out_dir / "dim_collateral.parquet")
    for rg in range(pf.num_row_groups):
        col = pf.read_row_group(rg, columns=["coll_id"]).column(0)
        for chunk in col.chunks:
            vals, tr = _parse_id_array(chunk, "C", widths["C"], totals["n_coll"])
            _mark_pk_seen(seen_coll, trap_coll, vals, tr, "dim_collateral.coll_id")

    # map_fac_coll: FK check, (coll_id, pledge_rank) uniqueness, and Trap 2 edge extraction
    coll_rank_mask = np.zeros(totals["n_coll"] + 1, dtype=np.uint8)
    trap_map_cr: set[tuple[str, int]] = set()
    trap_map_cf: set[tuple[str, str]] = set()
    trap2_adj: dict[int, dict[str, set[str]]] = {1: {}, 2: {}, 3: {}}
    trap2_coll_deg: dict[int, dict[str, int]] = {1: {}, 2: {}, 3: {}}

    pf = pq.ParquetFile(out_dir / "map_fac_coll.parquet")
    for rg in range(pf.num_row_groups):
        tbl = pf.read_row_group(rg, columns=["facility_id", "coll_id", "pledge_rank"])
        f_col = tbl.column("facility_id").combine_chunks()
        c_col = tbl.column("coll_id").combine_chunks()
        r_col = tbl.column("pledge_rank").combine_chunks()

        is_trap_c = pc.starts_with(c_col, "T")
        if pc.any(is_trap_c).as_py():
            tf_list = pc.filter(f_col, is_trap_c).to_pylist()
            tc_list = pc.filter(c_col, is_trap_c).to_pylist()
            tr_list = pc.filter(r_col, is_trap_c).to_pylist()
            for fid, cid, rank in zip(tf_list, tc_list, tr_list):
                if fid not in trap_fac:
                    raise AssertionError(f"Missing trap facility FK {fid} in map_fac_coll")
                if cid not in trap_coll:
                    raise AssertionError(f"Missing trap coll FK {cid} in map_fac_coll")
                if (cid, rank) in trap_map_cr:
                    raise AssertionError(f"Duplicate trap (coll_id, pledge_rank) ({cid}, {rank})")
                trap_map_cr.add((cid, rank))
                if (cid, fid) in trap_map_cf:
                    raise AssertionError(f"Duplicate trap (coll_id, facility_id) ({cid}, {fid})")
                trap_map_cf.add((cid, fid))
                if cid.startswith("TC2_"):
                    k = int(cid.split("_")[1])
                    trap2_adj[k].setdefault(cid, set()).add(fid)
                    trap2_adj[k].setdefault(fid, set()).add(cid)
                    trap2_coll_deg[k][cid] = trap2_coll_deg[k].get(cid, 0) + 1

        not_trap_c = pc.invert(is_trap_c)
        if pc.any(not_trap_c).as_py():
            nf_vals, nf_tr = _parse_id_array(
                pc.filter(f_col, not_trap_c), "F", widths["F"], totals["n_corp"]
            )
            if nf_tr:
                raise AssertionError("Normal collateral linked to trap facility")
            nc_vals, nc_tr = _parse_id_array(
                pc.filter(c_col, not_trap_c), "C", widths["C"], totals["n_coll"]
            )
            if nc_tr:
                raise AssertionError("Unexpected trap collateral after filtering")
            nr_vals = pc.filter(r_col, not_trap_c).to_numpy(zero_copy_only=False)
            _check_fk_exists(seen_fac, trap_fac, nf_vals, [], "map_fac_coll.facility_id")
            _check_fk_exists(seen_coll, trap_coll, nc_vals, [], "map_fac_coll.coll_id")
            if not (np.all(nr_vals >= 1) and np.all(nr_vals <= 8)):
                raise AssertionError("Normal pledge_rank outside 1..8")
            for rank in range(1, 9):
                c_r = nc_vals[nr_vals == rank]
                if len(c_r) == 0:
                    continue
                if np.unique(c_r).size != len(c_r):
                    raise AssertionError(f"Duplicate (coll_id, pledge_rank={rank}) within chunk")
                bit = np.uint8(1 << (rank - 1))
                if np.any(coll_rank_mask[c_r] & bit):
                    raise AssertionError(f"Duplicate (coll_id, pledge_rank={rank}) across chunks")
                coll_rank_mask[c_r] |= bit
    del coll_rank_mask, seen_coll

    # Verify Trap 2 connectivity (3 components, each 50 facs + 20 colls = 70 nodes, deg 8..20)
    for k in (1, 2, 3):
        exp_nodes = trap2_expected_facs[k] | trap2_expected_colls[k]
        adj = trap2_adj[k]
        if set(adj.keys()) != exp_nodes:
            raise AssertionError(f"Trap 2 component {k} missing nodes")
        for cid in trap2_expected_colls[k]:
            deg = trap2_coll_deg[k].get(cid, 0)
            if not (8 <= deg <= 20):
                raise AssertionError(f"Trap 2 collateral {cid} degree {deg} outside [8, 20]")
        start = f"TF2_{k}_01"
        visited: set[str] = {start}
        q: deque[str] = deque([start])
        while q:
            u = q.popleft()
            for v in adj[u]:
                if v not in visited:
                    visited.add(v)
                    q.append(v)
        if visited != exp_nodes:
            raise AssertionError(
                f"Trap 2 component {k} is NOT connected: reached {len(visited)}/{len(exp_nodes)} nodes"
            )

    # fact_guarantee: PK & FKs
    seen_guar = np.zeros(totals["n_guar"] + 1, dtype=np.bool_)
    trap_guar: set[str] = set()
    pf = pq.ParquetFile(out_dir / "fact_guarantee.parquet")
    for rg in range(pf.num_row_groups):
        tbl = pf.read_row_group(rg, columns=["guar_id", "facility_id", "guarantor_id"])
        g_vals, g_tr = _parse_id_array(
            tbl.column("guar_id").combine_chunks(), "GU", widths["GU"], totals["n_guar"]
        )
        _mark_pk_seen(seen_guar, trap_guar, g_vals, g_tr, "fact_guarantee.guar_id")
        f_vals, f_tr = _parse_id_array(
            tbl.column("facility_id").combine_chunks(), "F", widths["F"], totals["n_corp"]
        )
        _check_fk_exists(seen_fac, trap_fac, f_vals, f_tr, "fact_guarantee.facility_id")
        o_vals, o_tr = _parse_id_array(
            tbl.column("guarantor_id").combine_chunks(), "O", widths["O"], totals["n_obligors"]
        )
        _check_fk_exists(seen_ob, trap_ob, o_vals, o_tr, "fact_guarantee.guarantor_id")
    del seen_guar, seen_fac, seen_ob

    # --- Retail tables ---
    seen_prop = np.zeros(totals["n_props"] + 1, dtype=np.bool_)
    trap_prop: set[str] = set()
    pf = pq.ParquetFile(out_dir / "dim_property.parquet")
    for rg in range(pf.num_row_groups):
        col = pf.read_row_group(rg, columns=["prop_id"]).column(0)
        for chunk in col.chunks:
            vals, tr = _parse_id_array(chunk, "P", widths["P"], totals["n_props"])
            _mark_pk_seen(seen_prop, trap_prop, vals, tr, "dim_property.prop_id")

    seen_ret = np.zeros(totals["n_retail"] + 1, dtype=np.bool_)
    trap_ret: set[str] = set()
    pf = pq.ParquetFile(out_dir / "fact_retail_mortgage.parquet")
    for rg in range(pf.num_row_groups):
        tbl = pf.read_row_group(rg, columns=["facility_id", "obligor_id", "prop_id"])
        m_vals, m_tr = _parse_id_array(
            tbl.column("facility_id").combine_chunks(), "M", widths["M"], totals["n_retail"]
        )
        _mark_pk_seen(seen_ret, trap_ret, m_vals, m_tr, "fact_retail_mortgage.facility_id")
        p_vals, p_tr = _parse_id_array(
            tbl.column("prop_id").combine_chunks(), "P", widths["P"], totals["n_props"]
        )
        _check_fk_exists(seen_prop, trap_prop, p_vals, p_tr, "fact_retail_mortgage.prop_id")
        ro_col = tbl.column("obligor_id").combine_chunks()
        # Retail obligors must be RO* or TRO* (disjoint from dim_obligor's O* / TO*)
        valid_ro = pc.or_(pc.starts_with(ro_col, "RO"), pc.starts_with(ro_col, "TRO"))
        if not pc.all(valid_ro).as_py():
            raise AssertionError("Retail obligor_id collides with dim_obligor namespace")
    del seen_prop, seen_ret

    # --- Reference tables ---
    fx_tbl = pq.read_table(out_dir / "ref_fx_rates.parquet", columns=["currency"])
    fx_list = fx_tbl.column("currency").to_pylist()
    if len(fx_list) != len(set(fx_list)) or len(fx_list) != 6:
        raise AssertionError("ref_fx_rates currency PK invalid")

    stc_tbl = pq.read_table(out_dir / "ref_stc_rw.parquet", columns=["stc_class", "ext_rating"])
    stc_pairs = list(
        zip(stc_tbl.column("stc_class").to_pylist(), stc_tbl.column("ext_rating").to_pylist())
    )
    if len(stc_pairs) != len(set(stc_pairs)) or len(stc_pairs) != 72:
        raise AssertionError("ref_stc_rw PK invalid")

    return {"trap2_connected": True, "pk_unique": True, "fk_complete": True}


# ---------------------------------------------------------------------------
# Hashing & Manifest
# ---------------------------------------------------------------------------

def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            buf = f.read(1 << 20)
            if not buf:
                break
            h.update(buf)
    return h.hexdigest()


def _safe_div(num: float, den: float) -> float:
    return round(num / den, 6) if den > 0 else 0.0


def build_manifest(
    facilities: int,
    seed: int,
    phase: int,
    row_counts: dict[str, int],
    sha256_map: dict[str, str],
    corp_st: dict[str, Any],
    ret_st: dict[str, Any],
    trap_counts: dict[str, int],
    self_checks: dict[str, bool],
) -> dict[str, Any]:
    n_corp = corp_st["n_corp_facs"]
    n_ob = corp_st["n_obligors"]
    n_nonfin = int(corp_st["ob_type_counts"][3])
    n_sov = int(corp_st["ob_type_counts"][0])
    n_coll = corp_st["n_coll"]
    n_guar = corp_st["n_guar"]
    n_ret = ret_st["n_retail"]
    n_props = ret_st["n_props"]

    return {
        "params": {
            "facilities": facilities,
            "seed": seed,
            "phase": phase,
            "as_of_date": AS_OF_DATE.isoformat(),
        },
        "row_counts": row_counts,
        "sha256": sha256_map,
        "distributions": {
            "book_split": {
                "corp_facilities": n_corp,
                "retail_facilities": n_ret,
                "corp_share": _safe_div(n_corp, facilities),
                "retail_share": _safe_div(n_ret, facilities),
                "trap_corp_facilities": trap_counts["fact_facility"],
                "trap_retail_facilities": trap_counts["fact_retail_mortgage"],
            },
            "groups_and_obligors": {
                "n_groups": corp_st["n_groups"],
                "n_super_groups": corp_st["n_super_groups"],
                "super_group_share": _safe_div(corp_st["n_super_groups"], corp_st["n_groups"]),
                "super_group_fac_share": _safe_div(corp_st["n_super_facs"], n_corp),
                "n_obligors": n_ob,
                "obligor_to_corp_fac_ratio": _safe_div(n_ob, n_corp),
                "group_to_obligor_ratio": _safe_div(corp_st["n_groups"], n_ob),
            },
            "obligor_attributes": {
                "type_shares": {
                    t: _safe_div(int(corp_st["ob_type_counts"][i]), n_ob)
                    for i, t in enumerate(OBLIGOR_TYPES)
                },
                "is_large_fi_share_in_fi": _safe_div(corp_st["large_fi_count"], corp_st["fi_count"]),
                "is_large_fi_outside_fi_count": corp_st["large_fi_outside_fi"],
                "default_rate": _safe_div(corp_st["ob_default_count"], n_ob),
                "sov_zero_pd_share": _safe_div(corp_st["sov_zero_pd_count"], n_sov),
                "pd_raw_min": round(corp_st["pd_raw_min"], 6),
                "pd_raw_max": round(corp_st["pd_raw_max"], 6),
                "defaulted_pd_eq_1_count": corp_st["defaulted_pd_eq_1"],
                "non_fin_corp_sme_share": _safe_div(corp_st["nf_sme_count"], n_nonfin),
                "non_fin_corp_sales_null_share": _safe_div(corp_st["nf_sales_null_count"], n_nonfin),
                "non_fin_corp_sales_nonpos_share": _safe_div(corp_st["nf_sales_nonpos_count"], n_nonfin),
                "non_fin_corp_sales_eq_500m_count": corp_st["nf_sales_eq_500m_count"],
                "ext_rating_nr_share": _safe_div(corp_st["ext_nr_count"], n_ob),
                "ext_rating_null_share": _safe_div(corp_st["ext_null_count"], n_ob),
            },
            "corp_facilities": {
                "currency_shares": {
                    c: _safe_div(int(corp_st["fac_ccy_counts"][i]), n_corp)
                    for i, c in enumerate(CURRENCIES)
                },
                "min_drawn_hkd": round(corp_st["min_drawn_hkd"], 2),
                "max_drawn_hkd": round(corp_st["max_drawn_hkd"], 2),
                "zero_undrawn_share": _safe_div(corp_st["zero_undrawn_count"], n_corp),
                "sub_share": _safe_div(corp_st["sub_count"], n_corp),
                "non_default_spec_prov_nonzero_count": corp_st["non_def_spec_prov_nonzero"],
                "default_spec_prov_avg_ratio": _safe_div(
                    corp_st["def_spec_prov_ratio_sum"], corp_st["def_fac_count"]
                ),
            },
            "collateral": {
                "coll_to_corp_fac_ratio": _safe_div(n_coll, n_corp),
                "type_shares": {
                    t: _safe_div(int(corp_st["coll_type_counts"][i]), n_coll)
                    for i, t in enumerate(COLL_TYPES_ALL)
                },
                "single_pledge_share": _safe_div(corp_st["coll_single_count"], n_coll),
                "shared_pledge_share": _safe_div(corp_st["coll_shared_count"], n_coll),
                "super_group_shared_share": _safe_div(
                    corp_st["coll_super_shared"], corp_st["coll_super_total"]
                ),
                "normal_group_shared_share": _safe_div(
                    corp_st["coll_norm_shared"], corp_st["coll_norm_total"]
                ),
                "same_currency_share": _safe_div(corp_st["coll_same_ccy_count"], n_coll),
                "cash_has_maturity_share": _safe_div(
                    corp_st["coll_cash_has_mat"], int(corp_st["coll_type_counts"][0])
                ),
                "cash_shorter_than_fac_share": _safe_div(
                    corp_st["coll_cash_shorter"], int(corp_st["coll_type_counts"][0])
                ),
                "cash_orig_lt_1y_share": _safe_div(
                    corp_st["coll_cash_orig_lt_1y"], int(corp_st["coll_type_counts"][0])
                ),
                "cash_rem_le_90d_share": _safe_div(
                    corp_st["coll_cash_rem_le_90d"], int(corp_st["coll_type_counts"][0])
                ),
                "non_cash_null_maturity_share": _safe_div(
                    corp_st["coll_noncash_null_mat"], corp_st["coll_noncash_total"]
                ),
                "seller_call_share": _safe_div(corp_st["coll_seller_call_count"], n_coll),
            },
            "guarantee": {
                "guar_to_corp_fac_ratio": _safe_div(n_guar, n_corp),
                "guaranteed_fac_share": _safe_div(corp_st["guaranteed_fac_count"], n_corp),
                "same_currency_share": _safe_div(corp_st["guar_same_ccy_count"], n_guar),
                "better_than_borrower_share": _safe_div(corp_st["guar_better_count"], n_guar),
                "sov_or_bank_guarantor_share": _safe_div(corp_st["guar_sov_bank_count"], n_guar),
                "defaulted_guarantor_share": _safe_div(corp_st["guar_def_count"], n_guar),
                "seller_call_share": _safe_div(corp_st["guar_seller_call_count"], n_guar),
            },
            "retail": {
                "single_lien_prop_share": _safe_div(ret_st["single_lien_props"], n_props),
                "multi_lien_prop_share": _safe_div(ret_st["multi_lien_props"], n_props),
                "same_rank_prop_share": _safe_div(ret_st["same_rank_props"], n_props),
                "ltv_bucket_shares": {
                    label: _safe_div(int(ret_st["ltv_bucket_counts"][i]), n_props)
                    for i, label in enumerate(
                        ("<=50%", "50-60%", "60-80%", "80-90%", "90-100%", ">100%")
                    )
                },
                "exact_ltv_boundary_counts": ret_st["exact_ltv_counts"],
                "is_ipre_share": _safe_div(ret_st["is_ipre_count"], n_ret),
                "is_regulatory_rre_share": _safe_div(ret_st["is_reg_rre_count"], n_props),
                "reval_trigger_share": _safe_div(ret_st["reval_trigger_count"], n_props),
                "fx_mismatch_share": _safe_div(ret_st["fx_mismatch_count"], n_ret),
                "fx_hedged_given_mismatch_share": _safe_div(
                    ret_st["fx_hedged_given_mismatch"], ret_st["fx_mismatch_count"]
                ),
                "ccf_shares": {
                    label: _safe_div(int(ret_st["ccf_counts"][i]), n_ret)
                    for i, label in enumerate(("0.1", "0.4", "1.0"))
                },
                "default_rate": _safe_div(ret_st["default_count"], n_ret),
                "lgd_raw_min": round(ret_st["lgd_raw_min"], 6),
                "lgd_raw_max": round(ret_st["lgd_raw_max"], 6),
                "el_be_rate_min": round(ret_st["el_be_min"], 6),
                "el_be_rate_max": round(ret_st["el_be_max"], 6),
                "el_be_gt_lgd_default_count": ret_st["el_be_gt_lgd_default_count"],
            },
        },
        "self_checks": self_checks,
    }


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Generate HKMA 2025 BCR RWA benchmark dataset.")
    parser.add_argument("--out", required=True, type=Path, help="Output directory")
    parser.add_argument("--facilities", required=True, type=int, help="Total facilities (corp + retail)")
    parser.add_argument("--seed", required=True, type=int, help="Master random seed")
    parser.add_argument("--phase", type=int, default=1, choices=(1, 2), help="Phase 1 or 2")
    args = parser.parse_args()

    if args.facilities < 20:
        raise ValueError("--facilities must be at least 20")

    out_dir: Path = args.out
    out_dir.mkdir(parents=True, exist_ok=True)

    # Book & entity counts (excluding fixed traps)
    n_corp = int(round(args.facilities * 0.60))
    n_retail = args.facilities - n_corp
    n_obligors = max(10, int(round(n_corp / 3.0)))
    n_groups = max(2, int(round(n_obligors / 2.0)))
    n_super_groups = max(1, int(round(n_groups * 0.001)))
    n_normal_groups = n_groups - n_super_groups
    n_super_facs = max(n_super_groups, int(round(n_corp * 0.25)))
    max_super_obs = min(n_obligors - n_normal_groups, n_super_facs)
    n_super_obligors = max(n_super_groups, min(30 * n_super_groups, max_super_obs))

    n_batches_corp = max(1, math.ceil(n_corp / ROW_GROUP_SIZE))
    n_batches_retail = max(1, math.ceil(n_retail / ROW_GROUP_SIZE))

    # Deterministic SeedSequence tree (Phase 1 and Phase 2 share identical seeds;
    # Phase 2 only consumes its dedicated independent seed branch for CRE -> OTHER_PHYSICAL)
    root_ss = np.random.SeedSequence(args.seed)
    ss_feistel, ss_traps, ss_corp, ss_retail, ss_phase2 = root_ss.spawn(5)
    f_names = ("G", "O", "F", "C", "GU", "P", "M", "RO")
    feistel_keys = {
        name: make_feistel_keys(child) for name, child in zip(f_names, ss_feistel.spawn(len(f_names)))
    }
    corp_batch_seeds = ss_corp.spawn(n_batches_corp)
    retail_batch_seeds = ss_retail.spawn(n_batches_retail)
    p2_children = ss_phase2.spawn(1 + n_batches_corp)
    p2_trap_seed = p2_children[0]
    p2_corp_seeds = p2_children[1:]

    widths = {
        "G": max(9, len(str(n_groups))),
        "O": max(9, len(str(n_obligors))),
        "F": max(9, len(str(n_corp))),
        "M": max(9, len(str(max(1, n_retail)))),
        "C": 9,
        "GU": 9,
        "P": 9,
        "RO": 9,
    }

    # 1. Reference tables
    ref_fx_rows = write_ref_fx_rates(out_dir)
    ref_stc_rows = write_ref_stc_rw(out_dir)

    # 2. Fixed traps
    traps = build_traps(ss_traps, p2_trap_seed, args.phase)
    trap_counts = {
        k: traps[k].num_rows
        for k in (
            "dim_obligor",
            "fact_facility",
            "dim_collateral",
            "map_fac_coll",
            "fact_guarantee",
            "dim_property",
            "fact_retail_mortgage",
        )
    }

    # 3. Corporate batches
    corp_row_counts, corp_st, corp_totals = generate_corporate_batches(
        out_dir=out_dir,
        n_corp=n_corp,
        n_obligors=n_obligors,
        n_groups=n_groups,
        n_super_groups=n_super_groups,
        n_super_obligors=n_super_obligors,
        n_super_facs=n_super_facs,
        phase=args.phase,
        widths=widths,
        feistel_keys=feistel_keys,
        batch_seeds=corp_batch_seeds,
        phase2_seeds=p2_corp_seeds,
        traps=traps,
    )

    # 4. Retail batches
    ret_row_counts, ret_st, ret_totals = generate_retail_batches(
        out_dir=out_dir,
        n_retail=n_retail,
        widths=widths,
        feistel_keys=feistel_keys,
        batch_seeds=retail_batch_seeds,
        traps=traps,
    )

    # 5. Self-verification on written Parquet files
    totals = {
        "n_groups": n_groups,
        "n_obligors": n_obligors,
        "n_corp": n_corp,
        "n_coll": corp_totals["n_coll"],
        "n_guar": corp_totals["n_guar"],
        "n_retail": n_retail,
        "n_props": ret_totals["n_props"],
    }
    self_checks = verify_outputs(
        out_dir=out_dir,
        totals=totals,
        widths=widths,
        trap2_expected_facs=traps["trap2_expected_facs"],
        trap2_expected_colls=traps["trap2_expected_colls"],
    )

    # 6. Collect row counts, SHA-256, and write manifest.json
    table_names = (
        "dim_obligor",
        "fact_facility",
        "dim_collateral",
        "map_fac_coll",
        "fact_guarantee",
        "dim_property",
        "fact_retail_mortgage",
        "ref_fx_rates",
        "ref_stc_rw",
    )
    row_counts = {
        **corp_row_counts,
        **ret_row_counts,
        "ref_fx_rates": ref_fx_rows,
        "ref_stc_rw": ref_stc_rows,
    }
    ordered_row_counts = {name: row_counts[name] for name in table_names}
    sha256_map = {
        f"{name}.parquet": sha256_file(out_dir / f"{name}.parquet") for name in table_names
    }

    manifest = build_manifest(
        facilities=args.facilities,
        seed=args.seed,
        phase=args.phase,
        row_counts=ordered_row_counts,
        sha256_map=sha256_map,
        corp_st=corp_st,
        ret_st=ret_st,
        trap_counts=trap_counts,
        self_checks=self_checks,
    )
    (out_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
