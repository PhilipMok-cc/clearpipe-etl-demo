"""Golden reference implementation for HKMA 2025 BCR Credit RWA benchmark.

Usage:
    python golden.py --in DIR --out DIR [--phase 2]
"""

from __future__ import annotations

import argparse
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import tempfile
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.special import ndtr, ndtri

AS_OF_DATE_SQL = "DATE '2025-12-31'"
SCALE10 = 10_000_000_000
INT64_SAFE_LIMIT = 9_000_000_000_000_000_000
G_999 = float(ndtri(0.999))
EXP_NEG50 = float(np.exp(-50.0))


def _sql_path(path: Path) -> str:
    return str(path).replace("'", "''")


def round_half_up_2(val: float | Decimal) -> Decimal:
    """Round a numeric value half away from zero to 2 decimal places."""
    if isinstance(val, Decimal):
        d = val
    else:
        d = Decimal(repr(float(val)))
    res = d.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return Decimal("0.00") if res == 0 else res


def firb_r_and_k_unit(
    pd: np.ndarray,
    is_sme: np.ndarray,
    sales_hkd: np.ndarray,
    is_large_fi: np.ndarray,
    is_default: np.ndarray,
) -> tuple[np.ndarray, np.ndarray]:
    """Compute FIRB correlation R and K per unit LGD for obligors.

    K = LGD * k_unit, so RWA = LGD * k_unit * 12.5 * EAD.
    Defaulted obligors and PD == 0 (Sovereign) yield k_unit = 0.0.
    """
    n = len(pd)
    r_arr = np.zeros(n, dtype=np.float64)
    k_unit = np.zeros(n, dtype=np.float64)

    mask = (~is_default) & (pd > 0.0) & (pd < 1.0)
    if not np.any(mask):
        return r_arr, k_unit

    p = pd[mask]
    f_pd = (1.0 - np.exp(-50.0 * p)) / (1.0 - EXP_NEG50)
    r_val = 0.12 * f_pd + 0.24 * (1.0 - f_pd)

    sme_sub = is_sme[mask]
    if np.any(sme_sub):
        s = np.clip(sales_hkd[mask][sme_sub] / 1_000_000.0, 50.0, 500.0)
        r_val[sme_sub] -= 0.04 * (1.0 - (s - 50.0) / 450.0)

    lfi_sub = is_large_fi[mask]
    if np.any(lfi_sub):
        r_val[lfi_sub] *= 1.25

    b = (0.11852 - 0.05478 * np.log(p)) ** 2
    z = (ndtri(p) + np.sqrt(r_val) * G_999) / np.sqrt(1.0 - r_val)
    cond_pd = ndtr(z)
    # FIRB fixed M = 2.5 => numerator 1 + (M - 2.5) * b = 1.0
    ku = (cond_pd - p) / (1.0 - 1.5 * b)

    r_arr[mask] = r_val
    k_unit[mask] = ku
    return r_arr, k_unit


def retail_k_vec(
    pd_eff: np.ndarray,
    lgd_eff: np.ndarray,
    el_be_rate: np.ndarray,
    is_default: np.ndarray,
) -> np.ndarray:
    """Compute Retail Residential Mortgage IRB capital requirement K."""
    n = len(pd_eff)
    k_arr = np.zeros(n, dtype=np.float64)

    nd = ~is_default
    if np.any(nd):
        p = pd_eff[nd]
        l = lgd_eff[nd]
        z = (ndtri(p) + np.sqrt(0.15) * G_999) / np.sqrt(0.85)
        k_arr[nd] = l * ndtr(z) - p * l

    if np.any(is_default):
        k_arr[is_default] = np.maximum(0.0, lgd_eff[is_default] - el_be_rate[is_default])

    return k_arr


def compute_fmm_and_m(
    has_mat: np.ndarray,
    d_orig: np.ndarray,
    d_prot: np.ndarray,
    d_fac: np.ndarray,
    fx_mismatch: np.ndarray,
) -> tuple[np.ndarray, np.ndarray]:
    """Compute exact f_MM and m, each round_half_up to 10 decimal places (scaled by 10^10).

    Rules (HKMA BCR s.103 / RULES.md §2.4 & §4):
    - No protection maturity (both maturity_date and seller_call_date NULL) => f_MM = 1.
    - t_raw >= T_raw (d_prot >= d_fac) => f_MM = 1.
    - t_raw < T_raw and (t_orig < 1 or t_raw <= 0.25) => f_MM = 0.
    - Otherwise T = min(5, T_raw), t = min(T, t_raw),
      f_MM = (t - 0.25) / (T - 0.25) = (4*d_t - 365) / (4*d_T - 365).
    - m = round_half_up((1 - H_fx) * f_MM_exact, 10).
    """
    n = len(has_mat)
    f_num = np.ones(n, dtype=np.int64)
    f_den = np.ones(n, dtype=np.int64)

    mismatch = has_mat & (d_prot < d_fac)
    veto = mismatch & ((d_orig < 365) | (4 * d_prot <= 365))
    scaled = mismatch & (~veto)

    f_num[veto] = 0
    if np.any(scaled):
        d_T = np.minimum(np.int64(1825), d_fac[scaled])
        d_t = np.minimum(d_T, d_prot[scaled])
        f_num[scaled] = 4 * d_t - 365
        f_den[scaled] = 4 * d_T - 365

    # Max possible f_num, f_den is 4*1825 - 365 = 6935, so 2*100*6935*10^10 < 1.4e16 << int64 max.
    s10 = np.int64(SCALE10)
    f_mm_int10 = (2 * f_num * s10 + f_den) // (2 * f_den)
    fx_mult = np.where(fx_mismatch, np.int64(92), np.int64(100))
    m_int10 = (2 * fx_mult * f_num * s10 + 100 * f_den) // (200 * f_den)
    return f_mm_int10, m_int10


def compute_exact_ltv_int10(
    num_cents: list[int] | np.ndarray,
    val_cents: list[int] | np.ndarray,
) -> list[int] | np.ndarray:
    """Compute exact round_half_up(numerator / valuation, 10) scaled by 10^10."""
    n = len(num_cents)
    if n == 0:
        return np.empty(0, dtype=np.int64)

    if isinstance(num_cents, np.ndarray) and isinstance(val_cents, np.ndarray):
        # Fast exact 2-step long division in int64 when val_cents <= 4e13 (400B HKD).
        safe = (val_cents > 0) & (val_cents <= 40_000_000_000_000) & (num_cents >= 0)
        if np.all(safe):
            q0 = num_cents // val_cents
            r0 = num_cents % val_cents
            if np.all(q0 <= 900_000_000):
                t1 = r0 * np.int64(100_000)
                q1 = t1 // val_cents
                r1 = t1 % val_cents
                t2 = r1 * np.int64(100_000)
                q2 = t2 // val_cents
                r2 = t2 % val_cents
                carry = (2 * r2 >= val_cents).astype(np.int64)
                return q0 * np.int64(SCALE10) + q1 * np.int64(100_000) + q2 + carry

    # Arbitrary-precision exact Python int fallback
    out: list[int] = [0] * n
    for i in range(n):
        nc = int(num_cents[i])
        vc = int(val_cents[i])
        out[i] = (2 * nc * SCALE10 + vc) // (2 * vc)
    return out


def fetch_decimal_cents(
    con: duckdb.DuckDBPyConnection,
    table: str,
    col: str,
    order_col: str,
) -> tuple[np.ndarray | list[int], bool]:
    """Fetch a DECIMAL(*, 2) column as exact integer cents.

    Returns (values, is_numpy_int64). Falls back to Python ints if values exceed safe int64 range.
    """
    max_abs = con.execute(
        f"SELECT COALESCE(MAX(ABS({col})), 0) FROM {table}"
    ).fetchone()[0]
    if max_abs is None or max_abs <= Decimal("900000000000000"):
        arr = con.execute(
            f"SELECT CAST({col} * CAST(100 AS DECIMAL(3, 0)) AS BIGINT) AS c "
            f"FROM {table} ORDER BY {order_col}"
        ).fetchnumpy()["c"]
        return np.asarray(arr, dtype=np.int64), True
    rows = con.execute(f"SELECT {col} FROM {table} ORDER BY {order_col}").fetchall()
    return [int(r[0] * 100) for r in rows], False


def scaled_ints_to_pa_and_expr(
    vals: list[int] | np.ndarray,
    col_name: str,
    precision: int,
    scale: int,
) -> tuple[pa.Array, str]:
    """Convert scaled integer values (value * 10^scale) into a PyArrow array and DuckDB cast expr."""
    n = len(vals)
    if n == 0:
        return (
            pa.array([], type=pa.decimal128(precision, scale)),
            f"CAST({col_name} AS DECIMAL({precision}, {scale}))",
        )

    use_int64 = False
    arr_i64: np.ndarray | None = None
    if isinstance(vals, np.ndarray) and vals.dtype == np.int64:
        use_int64 = True
        arr_i64 = vals
    else:
        vmax = max(vals)
        vmin = min(vals)
        if vmax <= INT64_SAFE_LIMIT and vmin >= -INT64_SAFE_LIMIT:
            use_int64 = True
            arr_i64 = np.asarray(vals, dtype=np.int64)

    if use_int64 and arr_i64 is not None:
        unit = "0." + "0" * (scale - 1) + "1"
        unit_prec = scale + 2
        expr = (
            f"CAST(CAST({col_name} AS DECIMAL({precision}, 0)) "
            f"* CAST('{unit}' AS DECIMAL({unit_prec}, {scale})) "
            f"AS DECIMAL({precision}, {scale}))"
        )
        return pa.array(arr_i64, type=pa.int64()), expr

    dec_list = [Decimal(int(v)).scaleb(-scale) for v in vals]
    return (
        pa.array(dec_list, type=pa.decimal128(precision, scale)),
        f"CAST({col_name} AS DECIMAL({precision}, {scale}))",
    )


def _pd_band_sql(is_default_col: str, pd_dec_col: str) -> str:
    return f"""
        CASE
            WHEN {is_default_col} OR {pd_dec_col} >= CAST('1.000000' AS DECIMAL(9, 6)) THEN 'DEFAULT'
            WHEN {pd_dec_col} < CAST('0.001500' AS DECIMAL(9, 6)) THEN '0.00-0.15%'
            WHEN {pd_dec_col} < CAST('0.002500' AS DECIMAL(9, 6)) THEN '0.15-0.25%'
            WHEN {pd_dec_col} < CAST('0.005000' AS DECIMAL(9, 6)) THEN '0.25-0.50%'
            WHEN {pd_dec_col} < CAST('0.007500' AS DECIMAL(9, 6)) THEN '0.50-0.75%'
            WHEN {pd_dec_col} < CAST('0.025000' AS DECIMAL(9, 6)) THEN '0.75-2.50%'
            WHEN {pd_dec_col} < CAST('0.100000' AS DECIMAL(9, 6)) THEN '2.50-10.00%'
            ELSE '10.00-100.00%'
        END
    """


def run(in_dir: Path, out_dir: Path, phase: int = 1) -> None:
    """Execute the full HKMA 2025 BCR Credit RWA pipeline."""
    in_dir = Path(in_dir)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    non_fin_senior_lgd = 0.42 if phase == 2 else 0.40

    with tempfile.TemporaryDirectory(prefix="golden_rwa_") as tmp_dir:
        con = duckdb.connect(":memory:")
        try:
            con.execute(f"PRAGMA temp_directory='{_sql_path(Path(tmp_dir))}'")
            con.execute("SET memory_limit='10GB'")

            # ------------------------------------------------------------------
            # 0. Load reference tables
            # ------------------------------------------------------------------
            con.execute(f"""
                CREATE TEMP TABLE fx_rates AS
                SELECT
                    currency,
                    CAST(to_hkd_rate AS DECIMAL(18, 8)) AS to_hkd_rate
                FROM read_parquet('{_sql_path(in_dir / "ref_fx_rates.parquet")}')
                WHERE as_of_date = {AS_OF_DATE_SQL}
            """)

            con.execute(f"""
                CREATE TEMP TABLE stc_rw_ref AS
                SELECT
                    stc_class,
                    ext_rating,
                    CAST(risk_weight AS DECIMAL(5, 4)) AS risk_weight
                FROM read_parquet('{_sql_path(in_dir / "ref_stc_rw.parquet")}')
            """)

            # ------------------------------------------------------------------
            # 1. Enrich dim_obligor + compute obligor-level FIRB R & k_unit
            # ------------------------------------------------------------------
            con.execute(f"""
                CREATE TEMP TABLE obligor_base AS
                WITH raw AS (
                    SELECT
                        obligor_id,
                        obligor_type,
                        is_large_fi,
                        annual_sales_hkd,
                        CAST(pd_raw AS DECIMAL(9, 6)) AS pd_raw,
                        COALESCE(ext_rating, 'NR') AS ext_rating_clean,
                        is_default
                    FROM read_parquet('{_sql_path(in_dir / "dim_obligor.parquet")}')
                ),
                classified AS (
                    SELECT
                        ROW_NUMBER() OVER (ORDER BY obligor_id ASC) - 1 AS obligor_idx,
                        obligor_id,
                        obligor_type,
                        is_large_fi,
                        annual_sales_hkd,
                        ext_rating_clean,
                        is_default,
                        CASE
                            WHEN is_default THEN 'DEFAULTED'
                            WHEN obligor_type = 'SOV' THEN 'SOVEREIGN'
                            WHEN obligor_type = 'BANK' THEN 'BANK'
                            WHEN obligor_type = 'NON_FIN_CORP'
                                 AND annual_sales_hkd IS NOT NULL
                                 AND annual_sales_hkd > 0
                                 AND annual_sales_hkd <= 500000000 THEN 'SME_CORP'
                            ELSE 'LARGE_CORP'
                        END AS asset_class,
                        CASE
                            WHEN obligor_type = 'SOV' THEN 'SOV'
                            WHEN obligor_type = 'BANK' THEN 'BANK'
                            WHEN obligor_type = 'NON_FIN_CORP'
                                 AND annual_sales_hkd IS NOT NULL
                                 AND annual_sales_hkd > 0
                                 AND annual_sales_hkd <= 500000000 THEN 'SME'
                            ELSE 'CORP'
                        END AS stc_class,
                        CASE
                            WHEN is_default THEN CAST('1.000000' AS DECIMAL(9, 6))
                            WHEN obligor_type = 'SOV' THEN pd_raw
                            WHEN pd_raw < CAST('0.000500' AS DECIMAL(9, 6))
                                THEN CAST('0.000500' AS DECIMAL(9, 6))
                            ELSE pd_raw
                        END AS pd_eff_dec,
                        CASE
                            WHEN obligor_type = 'NON_FIN_CORP' THEN CAST({non_fin_senior_lgd} AS DOUBLE)
                            ELSE CAST(0.45 AS DOUBLE)
                        END AS senior_lgd_u
                    FROM raw
                )
                SELECT
                    obligor_idx,
                    obligor_id,
                    obligor_type,
                    is_large_fi,
                    COALESCE(CAST(annual_sales_hkd AS DOUBLE), 0.0) AS sales_f64,
                    ext_rating_clean,
                    is_default,
                    asset_class,
                    stc_class,
                    pd_eff_dec,
                    CAST(pd_eff_dec AS DOUBLE) AS pd_eff,
                    {_pd_band_sql('is_default', 'pd_eff_dec')} AS pd_band,
                    senior_lgd_u
                FROM classified
            """)

            obl_np = con.execute("""
                SELECT
                    obligor_idx,
                    pd_eff,
                    (asset_class = 'SME_CORP') AS is_sme,
                    sales_f64,
                    is_large_fi,
                    is_default,
                    senior_lgd_u
                FROM obligor_base
                ORDER BY obligor_idx
            """).fetchnumpy()

            n_obl = len(obl_np["obligor_idx"])
            obl_pd_eff = np.asarray(obl_np["pd_eff"], dtype=np.float64)
            obl_is_sme = np.asarray(obl_np["is_sme"], dtype=bool)
            obl_sales_f64 = np.asarray(obl_np["sales_f64"], dtype=np.float64)
            obl_is_lfi = np.asarray(obl_np["is_large_fi"], dtype=bool)
            obl_is_def = np.asarray(obl_np["is_default"], dtype=bool)
            obl_senior_lgd_u = np.asarray(obl_np["senior_lgd_u"], dtype=np.float64)

            _, obl_k_unit = firb_r_and_k_unit(
                obl_pd_eff, obl_is_sme, obl_sales_f64, obl_is_lfi, obl_is_def
            )

            pa_obl_k = pa.Table.from_pydict(
                {
                    "obligor_idx": pa.array(
                        np.arange(n_obl, dtype=np.int64), type=pa.int64()
                    ),
                    "k_unit": pa.array(obl_k_unit, type=pa.float64()),
                }
            )
            con.register("tmp_obl_k", pa_obl_k)
            con.execute("""
                CREATE TEMP TABLE obligor_enriched AS
                SELECT o.*, k.k_unit
                FROM obligor_base o
                INNER JOIN tmp_obl_k k ON o.obligor_idx = k.obligor_idx
            """)
            con.unregister("tmp_obl_k")
            con.execute("DROP TABLE obligor_base")
            del obl_np, obl_is_sme, obl_sales_f64, obl_is_lfi, obl_is_def, pa_obl_k

            # ------------------------------------------------------------------
            # 2. Corporate facilities: FX conversion, EAD, LGD_U, STC RW/RWA
            # ------------------------------------------------------------------
            con.execute(f"""
                CREATE TEMP TABLE corp_fac AS
                WITH conv AS (
                    SELECT
                        ROW_NUMBER() OVER (ORDER BY f.facility_id ASC) - 1 AS fac_idx,
                        f.facility_id,
                        f.obligor_id,
                        o.obligor_idx,
                        f.currency,
                        f.seniority,
                        f.maturity_date,
                        CAST(f.maturity_date - {AS_OF_DATE_SQL} AS BIGINT) AS d_fac,
                        CAST(ROUND(CAST(f.drawn_bal AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS drawn_hkd,
                        CAST(ROUND(CAST(f.accrued_int AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS accrued_hkd,
                        CAST(ROUND(CAST(f.undrawn_limit AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS undrawn_hkd,
                        CAST(ROUND(CAST(f.specific_provision AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS spec_prov_hkd,
                        CAST(ROUND(CAST(f.general_provision AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS gen_prov_hkd,
                        CASE f.obs_type
                            WHEN 'UCC' THEN CAST('0.10' AS DECIMAL(3, 2))
                            WHEN 'IRREVOCABLE' THEN CAST('0.40' AS DECIMAL(3, 2))
                            WHEN 'DIRECT_SUB' THEN CAST('1.00' AS DECIMAL(3, 2))
                            ELSE NULL
                        END AS ccf,
                        o.asset_class,
                        o.pd_band,
                        o.pd_eff,
                        o.is_default,
                        o.k_unit,
                        CASE
                            WHEN f.seniority = 'SUB' THEN CAST(0.75 AS DOUBLE)
                            ELSE o.senior_lgd_u
                        END AS lgd_u,
                        stc.risk_weight AS ref_stc_rw
                    FROM read_parquet('{_sql_path(in_dir / "fact_facility.parquet")}') f
                    INNER JOIN obligor_enriched o ON f.obligor_id = o.obligor_id
                    INNER JOIN fx_rates fx ON f.currency = fx.currency
                    LEFT JOIN stc_rw_ref stc
                        ON o.stc_class = stc.stc_class AND o.ext_rating_clean = stc.ext_rating
                ),
                calc AS (
                    SELECT
                        fac_idx,
                        facility_id,
                        obligor_idx,
                        currency,
                        d_fac,
                        spec_prov_hkd,
                        gen_prov_hkd,
                        CAST(
                            drawn_hkd + accrued_hkd + CAST(ROUND(undrawn_hkd * ccf, 2) AS DECIMAL(22, 2))
                            AS DECIMAL(22, 2)
                        ) AS ead,
                        asset_class,
                        pd_band,
                        pd_eff,
                        is_default,
                        k_unit,
                        lgd_u,
                        (lgd_u * k_unit * 12.5) AS borrower_rw,
                        CASE
                            WHEN is_default THEN
                                CASE
                                    WHEN (drawn_hkd + accrued_hkd) > 0
                                         AND CAST(5 AS DECIMAL(1, 0)) * spec_prov_hkd >= (drawn_hkd + accrued_hkd)
                                        THEN CAST('1.0000' AS DECIMAL(5, 4))
                                    ELSE CAST('1.5000' AS DECIMAL(5, 4))
                                END
                            ELSE ref_stc_rw
                        END AS stc_rw
                    FROM conv
                )
                SELECT
                    *,
                    CAST(ead AS DOUBLE) * CAST(stc_rw AS DOUBLE) AS stc_rwa
                FROM calc
            """)

            n_corp = con.execute("SELECT COUNT(*) FROM corp_fac").fetchone()[0]
            corp_ep = con.execute(
                "SELECT COALESCE(CAST(SUM(spec_prov_hkd + gen_prov_hkd) AS DECIMAL(28, 2)), "
                "CAST('0.00' AS DECIMAL(28, 2))) FROM corp_fac"
            ).fetchone()[0]

            # ------------------------------------------------------------------
            # 3A. Collateral Enrichment & Sequential Waterfall (Corporate)
            # ------------------------------------------------------------------
            other_phys_hc = (
                "WHEN 'OTHER_PHYSICAL' THEN CAST('0.60' AS DECIMAL(3, 2))"
                if phase == 2
                else ""
            )
            other_phys_lgd = (
                "WHEN 'OTHER_PHYSICAL' THEN 25" if phase == 2 else ""
            )

            con.execute(f"""
                CREATE TEMP TABLE coll_enriched AS
                WITH base AS (
                    SELECT
                        ROW_NUMBER() OVER (ORDER BY c.coll_id ASC) - 1 AS coll_idx,
                        c.coll_id,
                        c.coll_type,
                        c.currency,
                        CAST(ROUND(CAST(c.market_value AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS mv_hkd,
                        CASE c.coll_type
                            WHEN 'CASH' THEN CAST('1.00' AS DECIMAL(3, 2))
                            WHEN 'FIN_EQUITY' THEN CAST('1.00' AS DECIMAL(3, 2))
                            WHEN 'RRE' THEN CAST('0.60' AS DECIMAL(3, 2))
                            WHEN 'CRE' THEN CAST('0.60' AS DECIMAL(3, 2))
                            {other_phys_hc}
                            ELSE NULL
                        END AS one_minus_hc,
                        CASE c.coll_type
                            WHEN 'CASH' THEN 0
                            WHEN 'FIN_EQUITY' THEN 0
                            WHEN 'RRE' THEN 20
                            WHEN 'CRE' THEN 20
                            {other_phys_lgd}
                            ELSE NULL
                        END AS lgd_s_pct,
                        c.issue_date,
                        CASE
                            WHEN c.maturity_date IS NULL AND c.seller_call_date IS NULL THEN NULL
                            WHEN c.maturity_date IS NULL THEN c.seller_call_date
                            WHEN c.seller_call_date IS NULL THEN c.maturity_date
                            ELSE LEAST(c.maturity_date, c.seller_call_date)
                        END AS eff_mat
                    FROM read_parquet('{_sql_path(in_dir / "dim_collateral.parquet")}') c
                    INNER JOIN fx_rates fx ON c.currency = fx.currency
                )
                SELECT
                    coll_idx,
                    coll_id,
                    currency,
                    CAST(ROUND(mv_hkd * one_minus_hc, 2) AS DECIMAL(22, 2)) AS v_init,
                    lgd_s_pct,
                    (eff_mat IS NOT NULL) AS has_mat,
                    COALESCE(CAST(eff_mat - issue_date AS BIGINT), 0) AS d_orig,
                    COALESCE(CAST(eff_mat - {AS_OF_DATE_SQL} AS BIGINT), 0) AS d_prot
                FROM base
            """)

            bad_coll = con.execute(
                "SELECT COUNT(*) FROM coll_enriched WHERE v_init IS NULL OR lgd_s_pct IS NULL"
            ).fetchone()[0]
            if bad_coll > 0:
                raise ValueError(f"Unsupported coll_type found for phase {phase}")

            # Build exact micro-HKD (10^-6) state lists in Python ints
            fac_ead_cents, fac_ead_is_np = fetch_decimal_cents(
                con, "corp_fac", "ead", "fac_idx"
            )
            if fac_ead_is_np:
                ead_orig_micro: list[int] = [int(x) * 10_000 for x in fac_ead_cents.tolist()]
            else:
                ead_orig_micro = [x * 10_000 for x in fac_ead_cents]
            del fac_ead_cents
            ead_rem: list[int] = list(ead_orig_micro)

            coll_v_cents, coll_v_is_np = fetch_decimal_cents(
                con, "coll_enriched", "v_init", "coll_idx"
            )
            if coll_v_is_np:
                v_rem: list[int] = [int(x) * 10_000 for x in coll_v_cents.tolist()]
            else:
                v_rem = [x * 10_000 for x in coll_v_cents]
            del coll_v_cents

            coll_lgd_s_pct: list[int] = (
                con.execute(
                    "SELECT lgd_s_pct FROM coll_enriched ORDER BY coll_idx"
                )
                .fetchnumpy()["lgd_s_pct"]
                .astype(np.int64)
                .tolist()
            )

            # Fetch pairings strictly in (coll_id ASC, pledge_rank ASC, facility_id ASC)
            pair_np = con.execute(f"""
                SELECT
                    c.coll_idx,
                    f.fac_idx,
                    CAST(m.pledge_rank AS INTEGER) AS pledge_rank,
                    c.has_mat,
                    c.d_orig,
                    c.d_prot,
                    f.d_fac,
                    (f.currency <> c.currency) AS fx_mismatch
                FROM read_parquet('{_sql_path(in_dir / "map_fac_coll.parquet")}') m
                INNER JOIN coll_enriched c ON m.coll_id = c.coll_id
                INNER JOIN corp_fac f ON m.facility_id = f.facility_id
                ORDER BY c.coll_id ASC, m.pledge_rank ASC, f.facility_id ASC
            """).fetchnumpy()

            n_pairs = len(pair_np["coll_idx"])
            fac_sum_es: list[int] = [0] * n_corp
            fac_sum_lgds_es_pct: list[int] = [0] * n_corp

            out_coll_idx: list[int] = []
            out_fac_idx: list[int] = []
            out_rank: list[int] = []
            out_fmm: list[int] = []
            out_hfx: list[bool] = []
            out_m: list[int] = []
            out_es: list[int] = []
            out_consumed: list[int] = []

            if n_pairs > 0:
                f_mm_int10, m_int10 = compute_fmm_and_m(
                    np.asarray(pair_np["has_mat"], dtype=bool),
                    np.asarray(pair_np["d_orig"], dtype=np.int64),
                    np.asarray(pair_np["d_prot"], dtype=np.int64),
                    np.asarray(pair_np["d_fac"], dtype=np.int64),
                    np.asarray(pair_np["fx_mismatch"], dtype=bool),
                )
                c_list = np.asarray(pair_np["coll_idx"], dtype=np.int64).tolist()
                f_list = np.asarray(pair_np["fac_idx"], dtype=np.int64).tolist()
                r_list = np.asarray(pair_np["pledge_rank"], dtype=np.int32).tolist()
                hfx_list = np.asarray(pair_np["fx_mismatch"], dtype=bool).tolist()
                fmm_list = f_mm_int10.tolist()
                m_list = m_int10.tolist()
                del pair_np, f_mm_int10, m_int10

                for i in range(n_pairs):
                    m_i = m_list[i]
                    if m_i == 0:
                        continue
                    ci = c_list[i]
                    v = v_rem[ci]
                    if v == 0:
                        continue
                    fi = f_list[i]
                    e = ead_rem[fi]
                    if e == 0:
                        continue

                    cap = (v * m_i) // SCALE10
                    if cap == 0:
                        continue

                    if cap <= e:
                        e_s = cap
                        consumed = v
                        v_rem[ci] = 0
                        ead_rem[fi] = e - e_s
                    else:
                        e_s = e
                        c_up = (e_s * SCALE10 + m_i - 1) // m_i
                        consumed = v if c_up > v else c_up
                        v_rem[ci] = v - consumed
                        ead_rem[fi] = 0

                    out_coll_idx.append(ci)
                    out_fac_idx.append(fi)
                    out_rank.append(r_list[i])
                    out_fmm.append(fmm_list[i])
                    out_hfx.append(hfx_list[i])
                    out_m.append(m_i)
                    out_es.append(e_s)
                    out_consumed.append(consumed)

                    fac_sum_es[fi] += e_s
                    lgd_pct = coll_lgd_s_pct[ci]
                    if lgd_pct:
                        fac_sum_lgds_es_pct[fi] += lgd_pct * e_s

                del c_list, f_list, r_list, hfx_list, fmm_list, m_list
            else:
                del pair_np

            del v_rem, coll_lgd_s_pct

            # Write out_alloc.parquet immediately and free allocation buffers
            pa_fmm, fmm_expr = scaled_ints_to_pa_and_expr(out_fmm, "a.f_mm_raw", 12, 10)
            pa_m, m_expr = scaled_ints_to_pa_and_expr(out_m, "a.m_raw", 12, 10)
            pa_es, es_expr = scaled_ints_to_pa_and_expr(out_es, "a.es_raw", 24, 6)
            pa_cons, cons_expr = scaled_ints_to_pa_and_expr(
                out_consumed, "a.cons_raw", 24, 6
            )

            pa_alloc = pa.Table.from_pydict(
                {
                    "coll_idx": pa.array(out_coll_idx, type=pa.int64()),
                    "fac_idx": pa.array(out_fac_idx, type=pa.int64()),
                    "pledge_rank": pa.array(out_rank, type=pa.int32()),
                    "f_mm_raw": pa_fmm,
                    "fx_mismatch": pa.array(out_hfx, type=pa.bool_()),
                    "m_raw": pa_m,
                    "es_raw": pa_es,
                    "cons_raw": pa_cons,
                }
            )
            con.register("tmp_alloc", pa_alloc)
            con.execute(f"""
                COPY (
                    SELECT
                        c.coll_id,
                        f.facility_id,
                        CAST(a.pledge_rank AS INTEGER) AS pledge_rank,
                        {fmm_expr} AS f_mm,
                        CASE WHEN a.fx_mismatch THEN CAST('0.08' AS DECIMAL(4, 2))
                             ELSE CAST('0.00' AS DECIMAL(4, 2)) END AS h_fx,
                        {m_expr} AS m,
                        {es_expr} AS e_s,
                        {cons_expr} AS consumed
                    FROM tmp_alloc a
                    INNER JOIN coll_enriched c ON a.coll_idx = c.coll_idx
                    INNER JOIN corp_fac f ON a.fac_idx = f.fac_idx
                    ORDER BY c.coll_id ASC, a.pledge_rank ASC, f.facility_id ASC
                ) TO '{_sql_path(out_dir / "out_alloc.parquet")}' (FORMAT PARQUET)
            """)
            con.unregister("tmp_alloc")
            con.execute("DROP TABLE coll_enriched")
            del (
                pa_alloc,
                pa_fmm,
                pa_m,
                pa_es,
                pa_cons,
                out_coll_idx,
                out_fac_idx,
                out_rank,
                out_fmm,
                out_hfx,
                out_m,
                out_es,
                out_consumed,
            )

            # ------------------------------------------------------------------
            # 3B. Guarantee Substitution (Corporate)
            # ------------------------------------------------------------------
            con.execute(f"""
                CREATE TEMP TABLE guar_enriched AS
                WITH base AS (
                    SELECT
                        g.guar_id,
                        f.fac_idx,
                        g.facility_id,
                        g.guarantor_id,
                        go.obligor_idx AS guar_obligor_idx,
                        go.is_default AS guar_is_default,
                        (go.senior_lgd_u * go.k_unit * 12.5) AS guar_rw,
                        f.borrower_rw,
                        CAST(ROUND(CAST(g.guar_amount AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS guar_amt_hkd,
                        g.issue_date,
                        CASE
                            WHEN g.maturity_date IS NULL AND g.seller_call_date IS NULL THEN NULL
                            WHEN g.maturity_date IS NULL THEN g.seller_call_date
                            WHEN g.seller_call_date IS NULL THEN g.maturity_date
                            ELSE LEAST(g.maturity_date, g.seller_call_date)
                        END AS eff_mat,
                        f.d_fac,
                        (f.currency <> g.currency) AS fx_mismatch
                    FROM read_parquet('{_sql_path(in_dir / "fact_guarantee.parquet")}') g
                    INNER JOIN corp_fac f ON g.facility_id = f.facility_id
                    INNER JOIN obligor_enriched go ON g.guarantor_id = go.obligor_id
                    INNER JOIN fx_rates fx ON g.currency = fx.currency
                )
                SELECT
                    ROW_NUMBER() OVER (ORDER BY fac_idx ASC, guar_id ASC) - 1 AS guar_row_idx,
                    guar_id,
                    fac_idx,
                    facility_id,
                    guarantor_id,
                    guar_obligor_idx,
                    guar_is_default,
                    guar_rw,
                    borrower_rw,
                    guar_amt_hkd,
                    (eff_mat IS NOT NULL) AS has_mat,
                    COALESCE(CAST(eff_mat - issue_date AS BIGINT), 0) AS d_orig,
                    COALESCE(CAST(eff_mat - {AS_OF_DATE_SQL} AS BIGINT), 0) AS d_prot,
                    d_fac,
                    fx_mismatch
                FROM base
            """)

            n_guar = con.execute("SELECT COUNT(*) FROM guar_enriched").fetchone()[0]
            fac_sum_g: list[int] = [0] * n_corp

            gp_fac_idx: list[int] = []
            gp_guar_row_idx: list[int] = []
            gp_guar_obl_idx: list[int] = []
            gp_ead_micro: list[int] = []

            if n_guar > 0:
                g_np = con.execute("""
                    SELECT
                        guar_row_idx,
                        fac_idx,
                        guar_obligor_idx,
                        guar_is_default,
                        guar_rw,
                        borrower_rw,
                        has_mat,
                        d_orig,
                        d_prot,
                        d_fac,
                        fx_mismatch
                    FROM guar_enriched
                    ORDER BY guar_row_idx
                """).fetchnumpy()

                g_amt_cents, g_amt_is_np = fetch_decimal_cents(
                    con, "guar_enriched", "guar_amt_hkd", "guar_row_idx"
                )
                if g_amt_is_np:
                    g_amt_micro = [int(x) * 10_000 for x in g_amt_cents.tolist()]
                else:
                    g_amt_micro = [x * 10_000 for x in g_amt_cents]
                del g_amt_cents

                gf_mm_int10, gm_int10 = compute_fmm_and_m(
                    np.asarray(g_np["has_mat"], dtype=bool),
                    np.asarray(g_np["d_orig"], dtype=np.int64),
                    np.asarray(g_np["d_prot"], dtype=np.int64),
                    np.asarray(g_np["d_fac"], dtype=np.int64),
                    np.asarray(g_np["fx_mismatch"], dtype=bool),
                )

                g_fac_list = np.asarray(g_np["fac_idx"], dtype=np.int64).tolist()
                g_obl_list = np.asarray(g_np["guar_obligor_idx"], dtype=np.int64).tolist()
                g_def_list = np.asarray(g_np["guar_is_default"], dtype=bool).tolist()
                g_rw_list = np.asarray(g_np["guar_rw"], dtype=np.float64).tolist()
                b_rw_list = np.asarray(g_np["borrower_rw"], dtype=np.float64).tolist()
                gm_list = gm_int10.tolist()
                del g_np

                guar_covered: list[int] = [0] * n_guar
                for i in range(n_guar):
                    if g_def_list[i]:
                        continue
                    if b_rw_list[i] - g_rw_list[i] <= 1e-12:
                        continue
                    m_i = gm_list[i]
                    if m_i == 0:
                        continue
                    fi = g_fac_list[i]
                    e = ead_rem[fi]
                    if e == 0:
                        continue
                    cap = (g_amt_micro[i] * m_i) // SCALE10
                    if cap == 0:
                        continue
                    g_val = cap if cap <= e else e
                    ead_rem[fi] = e - g_val
                    guar_covered[i] = g_val
                    fac_sum_g[fi] += g_val
                    gp_fac_idx.append(fi)
                    gp_guar_row_idx.append(i)
                    gp_guar_obl_idx.append(g_obl_list[i])
                    gp_ead_micro.append(g_val)

                del g_amt_micro, g_fac_list, g_obl_list, g_def_list, g_rw_list, b_rw_list, gm_list

                pa_gfmm, gfmm_expr = scaled_ints_to_pa_and_expr(
                    gf_mm_int10, "gr.f_mm_raw", 12, 10
                )
                pa_gm, gm_expr = scaled_ints_to_pa_and_expr(
                    gm_int10, "gr.m_raw", 12, 10
                )
                pa_gcov, gcov_expr = scaled_ints_to_pa_and_expr(
                    guar_covered, "gr.cov_raw", 24, 6
                )
                pa_guar_res = pa.Table.from_pydict(
                    {
                        "guar_row_idx": pa.array(
                            np.arange(n_guar, dtype=np.int64), type=pa.int64()
                        ),
                        "f_mm_raw": pa_gfmm,
                        "m_raw": pa_gm,
                        "cov_raw": pa_gcov,
                    }
                )
                con.register("tmp_guar_res", pa_guar_res)
                con.execute(f"""
                    COPY (
                        SELECT
                            g.guar_id,
                            g.facility_id,
                            g.guarantor_id,
                            {gfmm_expr} AS f_mm,
                            CASE WHEN g.fx_mismatch THEN CAST('0.08' AS DECIMAL(4, 2))
                                 ELSE CAST('0.00' AS DECIMAL(4, 2)) END AS h_fx,
                            {gm_expr} AS m,
                            {gcov_expr} AS covered
                        FROM guar_enriched g
                        INNER JOIN tmp_guar_res gr ON g.guar_row_idx = gr.guar_row_idx
                        ORDER BY g.guar_id ASC
                    ) TO '{_sql_path(out_dir / "out_guar.parquet")}' (FORMAT PARQUET)
                """)
                con.unregister("tmp_guar_res")
                del pa_guar_res, pa_gfmm, pa_gm, pa_gcov, gf_mm_int10, gm_int10, guar_covered
            else:
                con.execute(f"""
                    COPY (
                        SELECT
                            CAST(NULL AS VARCHAR) AS guar_id,
                            CAST(NULL AS VARCHAR) AS facility_id,
                            CAST(NULL AS VARCHAR) AS guarantor_id,
                            CAST(NULL AS DECIMAL(12, 10)) AS f_mm,
                            CAST(NULL AS DECIMAL(4, 2)) AS h_fx,
                            CAST(NULL AS DECIMAL(12, 10)) AS m,
                            CAST(NULL AS DECIMAL(24, 6)) AS covered
                        WHERE FALSE
                    ) TO '{_sql_path(out_dir / "out_guar.parquet")}' (FORMAT PARQUET)
                """)

            # ------------------------------------------------------------------
            # 4A. Corporate Portions & Corporate Facility Summary
            # ------------------------------------------------------------------
            fac_params = con.execute("""
                SELECT
                    fac_idx,
                    pd_eff,
                    k_unit,
                    lgd_u
                FROM corp_fac
                ORDER BY fac_idx
            """).fetchnumpy()

            fac_pd_eff = np.asarray(fac_params["pd_eff"], dtype=np.float64)
            fac_k_unit = np.asarray(fac_params["k_unit"], dtype=np.float64)
            fac_lgd_u = np.asarray(fac_params["lgd_u"], dtype=np.float64)
            del fac_params

            # Compute lgd_star (for out_facility) and OWN portions
            fac_lgd_star = np.empty(n_corp, dtype=np.float64)
            fac_irb_rwa = np.zeros(n_corp, dtype=np.float64)
            fac_el = np.zeros(n_corp, dtype=np.float64)

            own_fac_idx: list[int] = []
            own_ead_micro: list[int] = []
            own_lgd: list[float] = []
            own_rwa: list[float] = []
            own_el: list[float] = []

            fac_pd_list = fac_pd_eff.tolist()
            fac_ku_list = fac_k_unit.tolist()
            fac_lgdu_list = fac_lgd_u.tolist()

            for fi in range(n_corp):
                ead_m = ead_orig_micro[fi]
                lgd_u = fac_lgdu_list[fi]
                sum_lgds_es = fac_sum_lgds_es_pct[fi] * 1e-8

                if ead_m > 0:
                    e_u_star = (ead_m - fac_sum_es[fi]) * 1e-6
                    fac_lgd_star[fi] = (lgd_u * e_u_star + sum_lgds_es) / (ead_m * 1e-6)
                else:
                    fac_lgd_star[fi] = lgd_u

                ead_own_m = ead_m - fac_sum_g[fi]
                if ead_own_m > 0:
                    ead_own = ead_own_m * 1e-6
                    lgd_own = (lgd_u * (ead_rem[fi] * 1e-6) + sum_lgds_es) / ead_own
                    pd_own = fac_pd_list[fi]
                    rwa_own = lgd_own * fac_ku_list[fi] * 12.5 * ead_own
                    el_own = pd_own * lgd_own * ead_own

                    fac_irb_rwa[fi] = rwa_own
                    fac_el[fi] = el_own

                    own_fac_idx.append(fi)
                    own_ead_micro.append(ead_own_m)
                    own_lgd.append(lgd_own)
                    own_rwa.append(rwa_own)
                    own_el.append(el_own)

            del (
                ead_orig_micro,
                ead_rem,
                fac_sum_es,
                fac_sum_lgds_es_pct,
                fac_sum_g,
                fac_pd_eff,
                fac_k_unit,
                fac_lgd_u,
                fac_pd_list,
                fac_ku_list,
                fac_lgdu_list,
            )

            # Guarantee portions (G > 0)
            n_gp = len(gp_fac_idx)
            if n_gp > 0:
                gp_obl_arr = np.asarray(gp_guar_obl_idx, dtype=np.int64)
                gp_ead_f64 = np.asarray(
                    [x * 1e-6 for x in gp_ead_micro], dtype=np.float64
                )
                gp_pd = obl_pd_eff[gp_obl_arr]
                gp_lgd = obl_senior_lgd_u[gp_obl_arr]
                gp_ku = obl_k_unit[gp_obl_arr]
                gp_rwa = gp_lgd * gp_ku * 12.5 * gp_ead_f64
                gp_el = gp_pd * gp_lgd * gp_ead_f64

                gp_fi_arr = np.asarray(gp_fac_idx, dtype=np.int64)
                np.add.at(fac_irb_rwa, gp_fi_arr, gp_rwa)
                np.add.at(fac_el, gp_fi_arr, gp_el)
                del gp_obl_arr, gp_ead_f64, gp_ku, gp_fi_arr
            else:
                gp_pd = np.empty(0, dtype=np.float64)
                gp_lgd = np.empty(0, dtype=np.float64)
                gp_rwa = np.empty(0, dtype=np.float64)
                gp_el = np.empty(0, dtype=np.float64)

            del obl_pd_eff, obl_senior_lgd_u, obl_k_unit

            # Materialize corporate portions into temp DuckDB table
            pa_own_ead, own_ead_expr = scaled_ints_to_pa_and_expr(
                own_ead_micro, "p.ead_raw", 24, 6
            )
            pa_own = pa.Table.from_pydict(
                {
                    "fac_idx": pa.array(own_fac_idx, type=pa.int64()),
                    "ead_raw": pa_own_ead,
                    "lgd": pa.array(own_lgd, type=pa.float64()),
                    "irb_rwa": pa.array(own_rwa, type=pa.float64()),
                    "el": pa.array(own_el, type=pa.float64()),
                }
            )
            con.register("tmp_own_p", pa_own)

            pa_gp_ead, gp_ead_expr = scaled_ints_to_pa_and_expr(
                gp_ead_micro, "p.ead_raw", 24, 6
            )
            pa_gp = pa.Table.from_pydict(
                {
                    "guar_row_idx": pa.array(gp_guar_row_idx, type=pa.int64()),
                    "ead_raw": pa_gp_ead,
                    "pd": pa.array(gp_pd, type=pa.float64()),
                    "lgd": pa.array(gp_lgd, type=pa.float64()),
                    "irb_rwa": pa.array(gp_rwa, type=pa.float64()),
                    "el": pa.array(gp_el, type=pa.float64()),
                }
            )
            con.register("tmp_gp_p", pa_gp)

            con.execute(f"""
                CREATE TEMP TABLE corp_portion AS
                SELECT
                    f.facility_id,
                    'OWN' AS portion_id,
                    f.asset_class,
                    f.pd_band,
                    f.pd_eff AS pd,
                    p.lgd,
                    {own_ead_expr} AS ead,
                    p.irb_rwa,
                    p.el
                FROM tmp_own_p p
                INNER JOIN corp_fac f ON p.fac_idx = f.fac_idx
                UNION ALL
                SELECT
                    g.facility_id,
                    g.guar_id AS portion_id,
                    go.asset_class,
                    go.pd_band,
                    p.pd,
                    p.lgd,
                    {gp_ead_expr} AS ead,
                    p.irb_rwa,
                    p.el
                FROM tmp_gp_p p
                INNER JOIN guar_enriched g ON p.guar_row_idx = g.guar_row_idx
                INNER JOIN obligor_enriched go ON g.guar_obligor_idx = go.obligor_idx
            """)

            con.unregister("tmp_own_p")
            con.unregister("tmp_gp_p")
            con.execute("DROP TABLE guar_enriched")
            con.execute("DROP TABLE obligor_enriched")
            del (
                pa_own,
                pa_own_ead,
                own_fac_idx,
                own_ead_micro,
                own_lgd,
                own_rwa,
                own_el,
                pa_gp,
                pa_gp_ead,
                gp_fac_idx,
                gp_guar_row_idx,
                gp_guar_obl_idx,
                gp_ead_micro,
                gp_pd,
                gp_lgd,
                gp_rwa,
                gp_el,
            )

            # Materialize corporate out_facility into temp table
            pa_corp_fac_res = pa.Table.from_pydict(
                {
                    "fac_idx": pa.array(
                        np.arange(n_corp, dtype=np.int64), type=pa.int64()
                    ),
                    "lgd_star": pa.array(fac_lgd_star, type=pa.float64()),
                    "irb_rwa": pa.array(fac_irb_rwa, type=pa.float64()),
                    "el": pa.array(fac_el, type=pa.float64()),
                }
            )
            con.register("tmp_corp_fac_res", pa_corp_fac_res)
            con.execute("""
                CREATE TEMP TABLE corp_out_facility AS
                SELECT
                    f.facility_id,
                    'CORP' AS book,
                    f.asset_class,
                    f.pd_eff,
                    f.ead,
                    r.lgd_star,
                    r.irb_rwa,
                    r.el,
                    CAST(NULL AS DECIMAL(20, 10)) AS ltv,
                    f.stc_rw,
                    f.stc_rwa
                FROM corp_fac f
                INNER JOIN tmp_corp_fac_res r ON f.fac_idx = r.fac_idx
            """)
            con.unregister("tmp_corp_fac_res")
            con.execute("DROP TABLE corp_fac")
            del pa_corp_fac_res, fac_lgd_star, fac_irb_rwa, fac_el

            # ------------------------------------------------------------------
            # 4B. Retail Residential Mortgages: LTV, STC, Retail IRB
            # ------------------------------------------------------------------
            con.execute(f"""
                CREATE TEMP TABLE retail_base AS
                WITH conv AS (
                    SELECT
                        ROW_NUMBER() OVER (ORDER BY r.facility_id ASC) - 1 AS ret_idx,
                        r.facility_id,
                        r.prop_id,
                        r.lien_rank,
                        r.loan_currency,
                        r.income_currency,
                        r.is_fx_hedged,
                        r.is_ipre,
                        r.is_default,
                        CAST(r.ccf AS DECIMAL(9, 6)) AS ccf,
                        CAST(r.pd_raw AS DECIMAL(9, 6)) AS pd_raw,
                        CAST(r.lgd_raw AS DECIMAL(9, 6)) AS lgd_raw,
                        CAST(r.el_be_rate AS DOUBLE) AS el_be_rate,
                        CAST(ROUND(CAST(r.drawn_bal AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS drawn_hkd,
                        CAST(ROUND(CAST(r.accrued_int AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS accrued_hkd,
                        CAST(ROUND(CAST(r.undrawn_limit AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS undrawn_hkd,
                        CAST(ROUND(CAST(r.specific_provision AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS spec_prov_hkd,
                        CAST(ROUND(CAST(r.general_provision AS DECIMAL(28,2)) * fx.to_hkd_rate, 2) AS DECIMAL(22, 2)) AS gen_prov_hkd,
                        CASE
                            WHEN p.reval_trigger THEN CAST(p.current_val_hkd AS DECIMAL(18, 2))
                            ELSE CAST(p.origination_val_hkd AS DECIMAL(18, 2))
                        END AS valuation,
                        p.is_regulatory_rre
                    FROM read_parquet('{_sql_path(in_dir / "fact_retail_mortgage.parquet")}') r
                    INNER JOIN read_parquet('{_sql_path(in_dir / "dim_property.parquet")}') p
                        ON r.prop_id = p.prop_id
                    INNER JOIN fx_rates fx ON r.loan_currency = fx.currency
                )
                SELECT
                    ret_idx,
                    facility_id,
                    prop_id,
                    lien_rank,
                    loan_currency,
                    income_currency,
                    is_fx_hedged,
                    is_ipre,
                    is_default,
                    is_regulatory_rre,
                    drawn_hkd,
                    accrued_hkd,
                    spec_prov_hkd,
                    gen_prov_hkd,
                    CAST(
                        drawn_hkd + accrued_hkd + CAST(ROUND(undrawn_hkd * ccf, 2) AS DECIMAL(22, 2))
                        AS DECIMAL(22, 2)
                    ) AS ead,
                    CAST(drawn_hkd + accrued_hkd + undrawn_hkd AS DECIMAL(22, 2)) AS nominal_hkd,
                    valuation,
                    CASE
                        WHEN is_default THEN CAST('1.000000' AS DECIMAL(9, 6))
                        WHEN pd_raw < CAST('0.000500' AS DECIMAL(9, 6))
                            THEN CAST('0.000500' AS DECIMAL(9, 6))
                        ELSE pd_raw
                    END AS pd_eff_dec,
                    CASE
                        WHEN lgd_raw < CAST('0.050000' AS DECIMAL(9, 6))
                            THEN CAST(0.05 AS DOUBLE)
                        ELSE CAST(lgd_raw AS DOUBLE)
                    END AS lgd_eff,
                    el_be_rate
                FROM conv
            """)

            con.execute(f"""
                CREATE TEMP TABLE retail_enriched AS
                WITH rank_sums AS (
                    SELECT
                        prop_id,
                        lien_rank,
                        CAST(SUM(nominal_hkd) AS DECIMAL(24, 2)) AS rank_nom
                    FROM retail_base
                    GROUP BY prop_id, lien_rank
                ),
                cum_sums AS (
                    SELECT
                        prop_id,
                        lien_rank,
                        CAST(SUM(rank_nom) OVER (
                            PARTITION BY prop_id
                            ORDER BY lien_rank ASC
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                        ) AS DECIMAL(24, 2)) AS numerator
                    FROM rank_sums
                ),
                joined AS (
                    SELECT
                        b.*,
                        c.numerator,
                        CASE
                            WHEN b.is_default THEN NULL
                            WHEN NOT b.is_regulatory_rre THEN CAST('0.75' AS DECIMAL(3, 2))
                            WHEN NOT b.is_ipre THEN
                                CASE
                                    WHEN CAST(10 AS DECIMAL(2, 0)) * c.numerator <= CAST(5 AS DECIMAL(2, 0)) * b.valuation THEN CAST('0.20' AS DECIMAL(3, 2))
                                    WHEN CAST(10 AS DECIMAL(2, 0)) * c.numerator <= CAST(6 AS DECIMAL(2, 0)) * b.valuation THEN CAST('0.25' AS DECIMAL(3, 2))
                                    WHEN CAST(10 AS DECIMAL(2, 0)) * c.numerator <= CAST(8 AS DECIMAL(2, 0)) * b.valuation THEN CAST('0.30' AS DECIMAL(3, 2))
                                    WHEN CAST(10 AS DECIMAL(2, 0)) * c.numerator <= CAST(9 AS DECIMAL(2, 0)) * b.valuation THEN CAST('0.40' AS DECIMAL(3, 2))
                                    WHEN CAST(10 AS DECIMAL(2, 0)) * c.numerator <= CAST(10 AS DECIMAL(2, 0)) * b.valuation THEN CAST('0.50' AS DECIMAL(3, 2))
                                    ELSE CAST('0.70' AS DECIMAL(3, 2))
                                END
                            ELSE
                                CASE
                                    WHEN CAST(10 AS DECIMAL(2, 0)) * c.numerator <= CAST(5 AS DECIMAL(2, 0)) * b.valuation THEN CAST('0.30' AS DECIMAL(3, 2))
                                    WHEN CAST(10 AS DECIMAL(2, 0)) * c.numerator <= CAST(6 AS DECIMAL(2, 0)) * b.valuation THEN CAST('0.35' AS DECIMAL(3, 2))
                                    WHEN CAST(10 AS DECIMAL(2, 0)) * c.numerator <= CAST(8 AS DECIMAL(2, 0)) * b.valuation THEN CAST('0.45' AS DECIMAL(3, 2))
                                    WHEN CAST(10 AS DECIMAL(2, 0)) * c.numerator <= CAST(9 AS DECIMAL(2, 0)) * b.valuation THEN CAST('0.60' AS DECIMAL(3, 2))
                                    WHEN CAST(10 AS DECIMAL(2, 0)) * c.numerator <= CAST(10 AS DECIMAL(2, 0)) * b.valuation THEN CAST('0.75' AS DECIMAL(3, 2))
                                    ELSE CAST('1.05' AS DECIMAL(3, 2))
                                END
                        END AS rw_table
                    FROM retail_base b
                    INNER JOIN cum_sums c
                        ON b.prop_id = c.prop_id AND b.lien_rank = c.lien_rank
                ),
                with_rw AS (
                    SELECT
                        ret_idx,
                        facility_id,
                        ead,
                        numerator,
                        valuation,
                        spec_prov_hkd,
                        gen_prov_hkd,
                        is_default,
                        CAST(pd_eff_dec AS DOUBLE) AS pd_eff,
                        {_pd_band_sql('is_default', 'pd_eff_dec')} AS pd_band,
                        lgd_eff,
                        el_be_rate,
                        CASE
                            WHEN is_default THEN
                                CASE
                                    WHEN NOT is_ipre THEN CAST('1.0000' AS DECIMAL(5, 4))
                                    WHEN (drawn_hkd + accrued_hkd) > 0
                                         AND CAST(5 AS DECIMAL(1, 0)) * spec_prov_hkd >= (drawn_hkd + accrued_hkd)
                                        THEN CAST('1.0000' AS DECIMAL(5, 4))
                                    ELSE CAST('1.5000' AS DECIMAL(5, 4))
                                END
                            WHEN loan_currency <> income_currency AND NOT is_fx_hedged THEN
                                LEAST(
                                    CAST('1.5000' AS DECIMAL(5, 4)),
                                    CAST(rw_table * CAST('1.5' AS DECIMAL(2, 1)) AS DECIMAL(5, 4))
                                )
                            ELSE CAST(rw_table AS DECIMAL(5, 4))
                        END AS stc_rw
                    FROM joined
                )
                SELECT
                    *,
                    CAST(ead AS DOUBLE) * CAST(stc_rw AS DOUBLE) AS stc_rwa
                FROM with_rw
            """)
            con.execute("DROP TABLE retail_base")

            # Write out_ltv.parquet
            con.execute(f"""
                COPY (
                    SELECT facility_id, numerator, valuation
                    FROM retail_enriched
                    ORDER BY facility_id ASC
                ) TO '{_sql_path(out_dir / "out_ltv.parquet")}' (FORMAT PARQUET)
            """)

            n_ret = con.execute("SELECT COUNT(*) FROM retail_enriched").fetchone()[0]
            ret_ep = con.execute(
                "SELECT COALESCE(CAST(SUM(spec_prov_hkd + gen_prov_hkd) AS DECIMAL(28, 2)), "
                "CAST('0.00' AS DECIMAL(28, 2))) FROM retail_enriched"
            ).fetchone()[0]

            if n_ret > 0:
                ret_np = con.execute("""
                    SELECT
                        ret_idx,
                        pd_eff,
                        lgd_eff,
                        el_be_rate,
                        is_default,
                        CAST(ead AS DOUBLE) AS ead_f64
                    FROM retail_enriched
                    ORDER BY ret_idx
                """).fetchnumpy()

                r_pd = np.asarray(ret_np["pd_eff"], dtype=np.float64)
                r_lgd = np.asarray(ret_np["lgd_eff"], dtype=np.float64)
                r_elbe = np.asarray(ret_np["el_be_rate"], dtype=np.float64)
                r_def = np.asarray(ret_np["is_default"], dtype=bool)
                r_ead = np.asarray(ret_np["ead_f64"], dtype=np.float64)
                del ret_np

                r_k = retail_k_vec(r_pd, r_lgd, r_elbe, r_def)
                r_irb_rwa = r_k * 12.5 * r_ead
                r_el = np.where(r_def, r_elbe * r_ead, r_pd * r_lgd * r_ead)
                del r_k, r_pd, r_lgd, r_elbe, r_def, r_ead

                num_cents, _ = fetch_decimal_cents(
                    con, "retail_enriched", "numerator", "ret_idx"
                )
                val_cents, _ = fetch_decimal_cents(
                    con, "retail_enriched", "valuation", "ret_idx"
                )
                ltv_int10 = compute_exact_ltv_int10(num_cents, val_cents)
                del num_cents, val_cents

                pa_ltv, ltv_expr = scaled_ints_to_pa_and_expr(
                    ltv_int10, "res.ltv_raw", 20, 10
                )
                pa_ret_res = pa.Table.from_pydict(
                    {
                        "ret_idx": pa.array(
                            np.arange(n_ret, dtype=np.int64), type=pa.int64()
                        ),
                        "irb_rwa": pa.array(r_irb_rwa, type=pa.float64()),
                        "el": pa.array(r_el, type=pa.float64()),
                        "ltv_raw": pa_ltv,
                    }
                )
                con.register("tmp_ret_res", pa_ret_res)
                con.execute(f"""
                    CREATE TEMP TABLE retail_out_facility AS
                    SELECT
                        r.facility_id,
                        'RETAIL' AS book,
                        'RETAIL_RESIDENTIAL_MORTGAGE' AS asset_class,
                        r.pd_eff,
                        r.ead,
                        r.lgd_eff AS lgd_star,
                        res.irb_rwa,
                        res.el,
                        {ltv_expr} AS ltv,
                        r.stc_rw,
                        r.stc_rwa
                    FROM retail_enriched r
                    INNER JOIN tmp_ret_res res ON r.ret_idx = res.ret_idx
                """)
                con.execute("""
                    CREATE TEMP TABLE retail_portion AS
                    SELECT
                        r.facility_id,
                        'OWN' AS portion_id,
                        'RETAIL_RESIDENTIAL_MORTGAGE' AS asset_class,
                        r.pd_band,
                        r.pd_eff AS pd,
                        r.lgd_eff AS lgd,
                        CAST(r.ead AS DECIMAL(24, 6)) AS ead,
                        res.irb_rwa,
                        res.el
                    FROM retail_enriched r
                    INNER JOIN tmp_ret_res res ON r.ret_idx = res.ret_idx
                    WHERE r.ead > 0
                """)
                con.unregister("tmp_ret_res")
                del pa_ret_res, pa_ltv, r_irb_rwa, r_el, ltv_int10
            else:
                con.execute("""
                    CREATE TEMP TABLE retail_out_facility AS
                    SELECT
                        CAST(NULL AS VARCHAR) AS facility_id,
                        CAST(NULL AS VARCHAR) AS book,
                        CAST(NULL AS VARCHAR) AS asset_class,
                        CAST(NULL AS DOUBLE) AS pd_eff,
                        CAST(NULL AS DECIMAL(22, 2)) AS ead,
                        CAST(NULL AS DOUBLE) AS lgd_star,
                        CAST(NULL AS DOUBLE) AS irb_rwa,
                        CAST(NULL AS DOUBLE) AS el,
                        CAST(NULL AS DECIMAL(20, 10)) AS ltv,
                        CAST(NULL AS DECIMAL(5, 4)) AS stc_rw,
                        CAST(NULL AS DOUBLE) AS stc_rwa
                    WHERE FALSE
                """)
                con.execute("""
                    CREATE TEMP TABLE retail_portion AS
                    SELECT
                        CAST(NULL AS VARCHAR) AS facility_id,
                        CAST(NULL AS VARCHAR) AS portion_id,
                        CAST(NULL AS VARCHAR) AS asset_class,
                        CAST(NULL AS VARCHAR) AS pd_band,
                        CAST(NULL AS DOUBLE) AS pd,
                        CAST(NULL AS DOUBLE) AS lgd,
                        CAST(NULL AS DECIMAL(24, 6)) AS ead,
                        CAST(NULL AS DOUBLE) AS irb_rwa,
                        CAST(NULL AS DOUBLE) AS el
                    WHERE FALSE
                """)

            con.execute("DROP TABLE retail_enriched")

            # ------------------------------------------------------------------
            # 5. Write out_facility.parquet & out_portion.parquet
            # ------------------------------------------------------------------
            out_facility_path = out_dir / "out_facility.parquet"
            out_portion_path = out_dir / "out_portion.parquet"

            con.execute(f"""
                COPY (
                    SELECT * FROM corp_out_facility
                    UNION ALL
                    SELECT * FROM retail_out_facility
                    ORDER BY book ASC, facility_id ASC
                ) TO '{_sql_path(out_facility_path)}' (FORMAT PARQUET)
            """)
            con.execute("DROP TABLE corp_out_facility")
            con.execute("DROP TABLE retail_out_facility")

            con.execute(f"""
                COPY (
                    SELECT * FROM corp_portion
                    UNION ALL
                    SELECT * FROM retail_portion
                    ORDER BY facility_id ASC, portion_id ASC
                ) TO '{_sql_path(out_portion_path)}' (FORMAT PARQUET)
            """)
            con.execute("DROP TABLE corp_portion")
            con.execute("DROP TABLE retail_portion")

            # ------------------------------------------------------------------
            # 6. Reports (4 Parquet files)
            # ------------------------------------------------------------------
            # 6.1 rpt_mabs3_iiic_summary
            mabs3_rows = con.execute(f"""
                SELECT
                    asset_class,
                    pd_band,
                    CAST(SUM(ead) AS DECIMAL(28, 6)) AS ead,
                    SUM(pd * CAST(ead AS DOUBLE)) / SUM(CAST(ead AS DOUBLE)) AS avg_pd,
                    SUM(lgd * CAST(ead AS DOUBLE)) / SUM(CAST(ead AS DOUBLE)) AS avg_lgd,
                    SUM(el) AS el_raw,
                    SUM(irb_rwa) AS rwa_raw
                FROM read_parquet('{_sql_path(out_portion_path)}')
                GROUP BY asset_class, pd_band
                ORDER BY asset_class ASC, pd_band ASC
            """).fetchall()

            mabs3_tbl = pa.Table.from_pydict(
                {
                    "asset_class": pa.array([r[0] for r in mabs3_rows], type=pa.string()),
                    "pd_band": pa.array([r[1] for r in mabs3_rows], type=pa.string()),
                    "ead": pa.array([r[2] for r in mabs3_rows], type=pa.decimal128(28, 6)),
                    "avg_pd": pa.array([float(r[3]) for r in mabs3_rows], type=pa.float64()),
                    "avg_lgd": pa.array([float(r[4]) for r in mabs3_rows], type=pa.float64()),
                    "el": pa.array(
                        [round_half_up_2(r[5]) for r in mabs3_rows],
                        type=pa.decimal128(28, 2),
                    ),
                    "irb_rwa": pa.array(
                        [round_half_up_2(r[6]) for r in mabs3_rows],
                        type=pa.decimal128(28, 2),
                    ),
                }
            )
            pq.write_table(mabs3_tbl, out_dir / "rpt_mabs3_iiic_summary.parquet")

            # 6.2 rpt_output_floor_check (1 row)
            tot_irb, tot_stc, tot_el_f64 = con.execute(f"""
                SELECT
                    COALESCE(SUM(irb_rwa), 0.0),
                    COALESCE(SUM(stc_rwa), 0.0),
                    COALESCE(SUM(el), 0.0)
                FROM read_parquet('{_sql_path(out_facility_path)}')
            """).fetchone()

            tot_irb = float(tot_irb)
            tot_stc = float(tot_stc)
            tot_el_f64 = float(tot_el_f64)

            floor_rwa = 0.725 * tot_stc
            floor_addon = max(0.0, floor_rwa - tot_irb)
            final_rwa = max(tot_irb, floor_rwa)

            floor_tbl = pa.Table.from_pydict(
                {
                    "irb_rwa": pa.array([round_half_up_2(tot_irb)], type=pa.decimal128(28, 2)),
                    "stc_rwa": pa.array([round_half_up_2(tot_stc)], type=pa.decimal128(28, 2)),
                    "floor_rwa": pa.array([round_half_up_2(floor_rwa)], type=pa.decimal128(28, 2)),
                    "floor_addon": pa.array([round_half_up_2(floor_addon)], type=pa.decimal128(28, 2)),
                    "final_rwa": pa.array([round_half_up_2(final_rwa)], type=pa.decimal128(28, 2)),
                }
            )
            pq.write_table(floor_tbl, out_dir / "rpt_output_floor_check.parquet")

            # 6.3 rpt_el_ep_reconcile (1 row)
            total_el_dec = round_half_up_2(tot_el_f64)
            total_ep_dec = round_half_up_2(Decimal(corp_ep) + Decimal(ret_ep))
            shortfall_dec = max(Decimal("0.00"), total_el_dec - total_ep_dec)
            excess_dec = max(Decimal("0.00"), total_ep_dec - total_el_dec)

            el_ep_tbl = pa.Table.from_pydict(
                {
                    "total_el": pa.array([total_el_dec], type=pa.decimal128(28, 2)),
                    "total_ep": pa.array([total_ep_dec], type=pa.decimal128(28, 2)),
                    "shortfall": pa.array([shortfall_dec], type=pa.decimal128(28, 2)),
                    "excess": pa.array([excess_dec], type=pa.decimal128(28, 2)),
                }
            )
            pq.write_table(el_ep_tbl, out_dir / "rpt_el_ep_reconcile.parquet")

            # 6.4 rpt_stc_summary
            stc_rows = con.execute(f"""
                SELECT
                    asset_class,
                    stc_rw AS risk_weight,
                    CAST(SUM(ead) AS DECIMAL(28, 2)) AS ead,
                    SUM(stc_rwa) AS stc_rwa_raw
                FROM read_parquet('{_sql_path(out_facility_path)}')
                GROUP BY asset_class, stc_rw
                ORDER BY asset_class ASC, stc_rw ASC
            """).fetchall()

            stc_tbl = pa.Table.from_pydict(
                {
                    "asset_class": pa.array([r[0] for r in stc_rows], type=pa.string()),
                    "risk_weight": pa.array([r[1] for r in stc_rows], type=pa.decimal128(5, 4)),
                    "ead": pa.array([r[2] for r in stc_rows], type=pa.decimal128(28, 2)),
                    "stc_rwa": pa.array(
                        [round_half_up_2(r[3]) for r in stc_rows],
                        type=pa.decimal128(28, 2),
                    ),
                }
            )
            pq.write_table(stc_tbl, out_dir / "rpt_stc_summary.parquet")
        finally:
            con.close()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="HKMA 2025 BCR Credit RWA golden reference calculator."
    )
    parser.add_argument("--in", dest="in_dir", required=True, type=Path)
    parser.add_argument("--out", dest="out_dir", required=True, type=Path)
    parser.add_argument("--phase", type=int, default=1, choices=[1, 2])
    args = parser.parse_args(argv)
    run(args.in_dir, args.out_dir, phase=args.phase)


if __name__ == "__main__":
    main()
