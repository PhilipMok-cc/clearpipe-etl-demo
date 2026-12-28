"""Unit tests for golden.py covering hand-verifiable HKMA 2025 BCR RWA cases."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
import math
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from scipy.special import ndtr, ndtri

import golden

AS_OF = date(2025, 12, 31)

RATINGS = [
    "AAA", "AA+", "AA", "AA-",
    "A+", "A", "A-",
    "BBB+", "BBB", "BBB-",
    "BB+", "BB", "BB-",
    "B+", "B", "B-",
    "CCC", "NR",
]


def _default_ref_stc_rw() -> list[dict[str, Any]]:
    table = {
        "SOV":  ["0.0000"] * 4 + ["0.2000"] * 3 + ["0.5000"] * 3 + ["1.0000"] * 6 + ["1.5000", "1.0000"],
        "BANK": ["0.2000"] * 4 + ["0.3000"] * 3 + ["0.5000"] * 3 + ["1.0000"] * 6 + ["1.5000", "0.7500"],
        "CORP": ["0.2000"] * 4 + ["0.5000"] * 3 + ["0.7500"] * 3 + ["1.0000"] * 3 + ["1.5000"] * 4 + ["1.0000"],
        "SME":  ["0.2000"] * 4 + ["0.5000"] * 3 + ["0.7500"] * 3 + ["1.0000"] * 3 + ["1.5000"] * 4 + ["0.8500"],
    }
    rows = []
    for stc_class, rws in table.items():
        for rating, rw in zip(RATINGS, rws):
            rows.append(
                {
                    "stc_class": stc_class,
                    "ext_rating": rating,
                    "risk_weight": Decimal(rw),
                }
            )
    return rows


def _default_fx_rates() -> list[dict[str, Any]]:
    return [
        {"currency": "HKD", "to_hkd_rate": Decimal("1.00000000"), "as_of_date": AS_OF},
        {"currency": "USD", "to_hkd_rate": Decimal("7.80000000"), "as_of_date": AS_OF},
        {"currency": "JPY", "to_hkd_rate": Decimal("0.05000000"), "as_of_date": AS_OF},
        {"currency": "EUR", "to_hkd_rate": Decimal("8.50000000"), "as_of_date": AS_OF},
    ]


SCHEMAS: dict[str, pa.Schema] = {
    "dim_obligor": pa.schema([
        ("obligor_id", pa.string()),
        ("group_id", pa.string()),
        ("obligor_type", pa.string()),
        ("is_large_fi", pa.bool_()),
        ("annual_sales_hkd", pa.decimal128(18, 2)),
        ("internal_grade", pa.string()),
        ("pd_raw", pa.decimal128(9, 6)),
        ("ext_rating", pa.string()),
        ("is_default", pa.bool_()),
    ]),
    "fact_facility": pa.schema([
        ("facility_id", pa.string()),
        ("obligor_id", pa.string()),
        ("currency", pa.string()),
        ("drawn_bal", pa.decimal128(18, 2)),
        ("accrued_int", pa.decimal128(18, 2)),
        ("undrawn_limit", pa.decimal128(18, 2)),
        ("obs_type", pa.string()),
        ("seniority", pa.string()),
        ("maturity_date", pa.date32()),
        ("specific_provision", pa.decimal128(18, 2)),
        ("general_provision", pa.decimal128(18, 2)),
    ]),
    "dim_collateral": pa.schema([
        ("coll_id", pa.string()),
        ("coll_type", pa.string()),
        ("currency", pa.string()),
        ("market_value", pa.decimal128(18, 2)),
        ("issue_date", pa.date32()),
        ("maturity_date", pa.date32()),
        ("seller_call_date", pa.date32()),
    ]),
    "map_fac_coll": pa.schema([
        ("facility_id", pa.string()),
        ("coll_id", pa.string()),
        ("pledge_rank", pa.int32()),
    ]),
    "fact_guarantee": pa.schema([
        ("guar_id", pa.string()),
        ("facility_id", pa.string()),
        ("guarantor_id", pa.string()),
        ("currency", pa.string()),
        ("guar_amount", pa.decimal128(18, 2)),
        ("issue_date", pa.date32()),
        ("maturity_date", pa.date32()),
        ("seller_call_date", pa.date32()),
    ]),
    "dim_property": pa.schema([
        ("prop_id", pa.string()),
        ("location_code", pa.string()),
        ("origination_val_hkd", pa.decimal128(18, 2)),
        ("current_val_hkd", pa.decimal128(18, 2)),
        ("reval_trigger", pa.bool_()),
        ("is_completed", pa.bool_()),
        ("is_regulatory_rre", pa.bool_()),
    ]),
    "fact_retail_mortgage": pa.schema([
        ("facility_id", pa.string()),
        ("obligor_id", pa.string()),
        ("prop_id", pa.string()),
        ("lien_rank", pa.int32()),
        ("loan_currency", pa.string()),
        ("income_currency", pa.string()),
        ("is_fx_hedged", pa.bool_()),
        ("is_ipre", pa.bool_()),
        ("drawn_bal", pa.decimal128(18, 2)),
        ("accrued_int", pa.decimal128(18, 2)),
        ("undrawn_limit", pa.decimal128(18, 2)),
        ("ccf", pa.decimal128(9, 6)),
        ("pd_raw", pa.decimal128(9, 6)),
        ("lgd_raw", pa.decimal128(9, 6)),
        ("el_be_rate", pa.decimal128(9, 6)),
        ("is_default", pa.bool_()),
        ("specific_provision", pa.decimal128(18, 2)),
        ("general_provision", pa.decimal128(18, 2)),
    ]),
    "ref_fx_rates": pa.schema([
        ("currency", pa.string()),
        ("to_hkd_rate", pa.decimal128(18, 8)),
        ("as_of_date", pa.date32()),
    ]),
    "ref_stc_rw": pa.schema([
        ("stc_class", pa.string()),
        ("ext_rating", pa.string()),
        ("risk_weight", pa.decimal128(5, 4)),
    ]),
}


def _write_inputs(in_dir: Path, **tables: list[dict[str, Any]]) -> None:
    in_dir.mkdir(parents=True, exist_ok=True)
    defaults: dict[str, list[dict[str, Any]]] = {
        "ref_fx_rates": _default_fx_rates(),
        "ref_stc_rw": _default_ref_stc_rw(),
    }
    for name, schema in SCHEMAS.items():
        rows = tables.get(name, defaults.get(name, []))
        cols = {
            field.name: pa.array([r[field.name] for r in rows], type=field.type)
            for field in schema
        }
        pq.write_table(pa.table(cols, schema=schema), in_dir / f"{name}.parquet")


def _read_rows(path: Path) -> list[dict[str, Any]]:
    return pq.read_table(path).to_pylist()


def _hand_firb_k(
    pd: float,
    lgd: float,
    *,
    sme_sales_hkd: float | None = None,
    is_large_fi: bool = False,
) -> float:
    f_pd = (1.0 - math.exp(-50.0 * pd)) / (1.0 - math.exp(-50.0))
    r = 0.12 * f_pd + 0.24 * (1.0 - f_pd)
    if sme_sales_hkd is not None:
        s = max(50.0, min(sme_sales_hkd / 1_000_000.0, 500.0))
        r -= 0.04 * (1.0 - (s - 50.0) / 450.0)
    if is_large_fi:
        r *= 1.25
    b = (0.11852 - 0.05478 * math.log(pd)) ** 2
    cond_pd = float(ndtr((float(ndtri(pd)) + math.sqrt(r) * float(ndtri(0.999))) / math.sqrt(1.0 - r)))
    return (lgd * cond_pd - pd * lgd) / (1.0 - 1.5 * b)


def _hand_retail_k(pd: float, lgd: float) -> float:
    cond_pd = float(ndtr((float(ndtri(pd)) + math.sqrt(0.15) * float(ndtri(0.999))) / math.sqrt(0.85)))
    return lgd * cond_pd - pd * lgd


def test_maturity_mismatch_three_rules(tmp_path: Path) -> None:
    """Verify all three f_MM rules: no mismatch / perpetual, vetoes (t_orig<1, call<=0.25), and scaling."""
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"

    _write_inputs(
        in_dir,
        dim_obligor=[
            {
                "obligor_id": "O1", "group_id": "G1", "obligor_type": "NON_FIN_CORP",
                "is_large_fi": False, "annual_sales_hkd": Decimal("1000000000.00"),
                "internal_grade": "B1", "pd_raw": Decimal("0.010000"),
                "ext_rating": "BBB", "is_default": False,
            },
        ],
        fact_facility=[
            # F1: 6 years maturity (2190 days > 5y cap 1825 days)
            {
                "facility_id": "F1", "obligor_id": "O1", "currency": "HKD",
                "drawn_bal": Decimal("1000000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "UCC", "seniority": "SENIOR",
                "maturity_date": date(2031, 12, 30),  # 2190 days from 2025-12-31
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
            # F2: 2 years maturity (730 days)
            {
                "facility_id": "F2", "obligor_id": "O1", "currency": "HKD",
                "drawn_bal": Decimal("500000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "UCC", "seniority": "SENIOR",
                "maturity_date": date(2027, 12, 31),  # 730 days
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
        ],
        dim_collateral=[
            # C1: Perpetual (both maturity_date and seller_call_date NULL) => f_MM = 1
            {
                "coll_id": "C1", "coll_type": "CASH", "currency": "HKD",
                "market_value": Decimal("100000.00"), "issue_date": date(2025, 1, 1),
                "maturity_date": None, "seller_call_date": None,
            },
            # C2: t_orig < 1y (issued 2025-10-31, matures 2026-08-31 => 304 days < 365; t_raw = 243d > 0.25y) => veto f_MM = 0
            {
                "coll_id": "C2", "coll_type": "CASH", "currency": "HKD",
                "market_value": Decimal("100000.00"), "issue_date": date(2025, 10, 31),
                "maturity_date": date(2026, 8, 31), "seller_call_date": None,
            },
            # C3: Seller call trap (matures 2029-12-31, call 2026-03-21 => 80d <= 0.25y) => veto f_MM = 0
            {
                "coll_id": "C3", "coll_type": "CASH", "currency": "HKD",
                "market_value": Decimal("100000.00"), "issue_date": date(2024, 12, 31),
                "maturity_date": date(2029, 12, 31), "seller_call_date": date(2026, 3, 21),
            },
            # C4: Partial mismatch with FX mismatch (USD vs HKD):
            #     eff_mat = 2027-12-31 (d_prot = 730), issue = 2024-12-31 (d_orig = 1095 >= 365)
            #     Against F1 (d_fac = 2190 -> T capped at 1825):
            #     f_MM = (4*730 - 365) / (4*1825 - 365) = 2555 / 6935 = 7/19 = 0.3684210526...
            #     m = 0.92 * 7/19 = 6.44/19 = 0.3389473684...
            {
                "coll_id": "C4", "coll_type": "CASH", "currency": "USD",
                "market_value": Decimal("10000.00"),  # 78,000 HKD
                "issue_date": date(2024, 12, 31),
                "maturity_date": date(2027, 12, 31), "seller_call_date": None,
            },
            # C5: t_raw >= T_raw against F2 (3y >= 2y) => f_MM = 1
            {
                "coll_id": "C5", "coll_type": "CASH", "currency": "HKD",
                "market_value": Decimal("200000.00"), "issue_date": date(2025, 1, 1),
                "maturity_date": date(2028, 12, 31), "seller_call_date": None,
            },
        ],
        map_fac_coll=[
            {"facility_id": "F1", "coll_id": "C1", "pledge_rank": 1},
            {"facility_id": "F1", "coll_id": "C2", "pledge_rank": 1},
            {"facility_id": "F1", "coll_id": "C3", "pledge_rank": 1},
            {"facility_id": "F1", "coll_id": "C4", "pledge_rank": 1},
            {"facility_id": "F2", "coll_id": "C5", "pledge_rank": 1},
        ],
    )

    golden.main(["--in", str(in_dir), "--out", str(out_dir)])

    alloc = {r["coll_id"]: r for r in _read_rows(out_dir / "out_alloc.parquet")}
    # C2 and C3 must be vetoed (E_S = 0, not output)
    assert set(alloc.keys()) == {"C1", "C4", "C5"}

    assert alloc["C1"]["f_mm"] == Decimal("1.0000000000")
    assert alloc["C1"]["m"] == Decimal("1.0000000000")
    assert alloc["C1"]["e_s"] == Decimal("100000.000000")

    assert alloc["C4"]["f_mm"] == Decimal("0.3684210526")
    assert alloc["C4"]["h_fx"] == Decimal("0.08")
    assert alloc["C4"]["m"] == Decimal("0.3389473684")
    # cap = floor_6(78000 * 0.3389473684) = floor_6(26437.8947352) = 26437.894735
    assert alloc["C4"]["e_s"] == Decimal("26437.894735")
    assert alloc["C4"]["consumed"] == Decimal("78000.000000")

    assert alloc["C5"]["f_mm"] == Decimal("1.0000000000")
    assert alloc["C5"]["e_s"] == Decimal("200000.000000")


def test_asymmetric_waterfall_deduction(tmp_path: Path) -> None:
    """Verify two-sided asymmetric pool deduction, ceil_6 consumption, and collateral conservation."""
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"

    _write_inputs(
        in_dir,
        dim_obligor=[
            {
                "obligor_id": "O1", "group_id": "G1", "obligor_type": "NON_FIN_CORP",
                "is_large_fi": False, "annual_sales_hkd": Decimal("1000000000.00"),
                "internal_grade": "B1", "pd_raw": Decimal("0.010000"),
                "ext_rating": "A", "is_default": False,
            },
        ],
        fact_facility=[
            # F1 (HKD, rank 1): EAD = 1,840,000.00 -> with USD RRE (m=0.92), consumes 2,000,000.00
            {
                "facility_id": "F1", "obligor_id": "O1", "currency": "HKD",
                "drawn_bal": Decimal("1840000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "UCC", "seniority": "SENIOR",
                "maturity_date": date(2027, 12, 31),
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
            # F2 (USD, rank 2): drawn = 400,000 USD -> 3,120,000 HKD; same ccy as C1 (m=1.00)
            {
                "facility_id": "F2", "obligor_id": "O1", "currency": "USD",
                "drawn_bal": Decimal("400000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "UCC", "seniority": "SENIOR",
                "maturity_date": date(2027, 12, 31),
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
            # F3 (HKD): EAD = 1,000.00 with USD CASH (m=0.92) -> tests ceil_6(1000/0.92) = 1086.956522
            {
                "facility_id": "F3", "obligor_id": "O1", "currency": "HKD",
                "drawn_bal": Decimal("1000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "UCC", "seniority": "SENIOR",
                "maturity_date": date(2027, 12, 31),
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
        ],
        dim_collateral=[
            # C1: USD RRE, MV = 1,000,000 USD = 7,800,000 HKD, H_c = 40% => V_init = 4,680,000.00
            {
                "coll_id": "C1", "coll_type": "RRE", "currency": "USD",
                "market_value": Decimal("1000000.00"), "issue_date": date(2024, 1, 1),
                "maturity_date": None, "seller_call_date": None,
            },
            # C2: USD CASH, MV = 1,000 USD = 7,800.00 HKD
            {
                "coll_id": "C2", "coll_type": "CASH", "currency": "USD",
                "market_value": Decimal("1000.00"), "issue_date": date(2024, 1, 1),
                "maturity_date": None, "seller_call_date": None,
            },
        ],
        map_fac_coll=[
            {"facility_id": "F2", "coll_id": "C1", "pledge_rank": 2},
            {"facility_id": "F1", "coll_id": "C1", "pledge_rank": 1},
            {"facility_id": "F3", "coll_id": "C2", "pledge_rank": 1},
        ],
    )

    golden.run(in_dir, out_dir, phase=1)

    alloc = {(r["coll_id"], r["facility_id"]): r for r in _read_rows(out_dir / "out_alloc.parquet")}
    assert alloc[("C1", "F1")]["e_s"] == Decimal("1840000.000000")
    assert alloc[("C1", "F1")]["consumed"] == Decimal("2000000.000000")
    # Remaining C1 pool = 4,680,000 - 2,000,000 = 2,680,000 < F2 EAD (3,120,000)
    assert alloc[("C1", "F2")]["e_s"] == Decimal("2680000.000000")
    assert alloc[("C1", "F2")]["consumed"] == Decimal("2680000.000000")
    assert alloc[("C1", "F1")]["consumed"] + alloc[("C1", "F2")]["consumed"] == Decimal("4680000.000000")

    # Non-terminating division ceil_6(1000 / 0.92) = 1086.956522
    assert alloc[("C2", "F3")]["e_s"] == Decimal("1000.000000")
    assert alloc[("C2", "F3")]["consumed"] == Decimal("1086.956522")

    fac = {r["facility_id"]: r for r in _read_rows(out_dir / "out_facility.parquet")}
    assert fac["F1"]["lgd_star"] == pytest.approx(0.20, rel=1e-12)
    expected_f2_lgd = (0.40 * 440_000.0 + 0.20 * 2_680_000.0) / 3_120_000.0
    assert fac["F2"]["lgd_star"] == pytest.approx(expected_f2_lgd, rel=1e-12)
    assert fac["F3"]["lgd_star"] == pytest.approx(0.0, abs=1e-12)


def test_guarantee_substitution(tmp_path: Path) -> None:
    """Verify guarantee substitution: accepted better guarantor, rejected worse/defaulted, and OWN LGD."""
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"

    _write_inputs(
        in_dir,
        dim_obligor=[
            # Borrower O_BORR: LARGE_CORP, PD=0.02, LGD_U=0.40
            {
                "obligor_id": "O_BORR", "group_id": "G1", "obligor_type": "NON_FIN_CORP",
                "is_large_fi": False, "annual_sales_hkd": Decimal("1000000000.00"),
                "internal_grade": "B3", "pd_raw": Decimal("0.020000"),
                "ext_rating": "BB", "is_default": False,
            },
            # Worse guarantor O_WORSE: PD=0.05
            {
                "obligor_id": "O_WORSE", "group_id": "G2", "obligor_type": "NON_FIN_CORP",
                "is_large_fi": False, "annual_sales_hkd": Decimal("1000000000.00"),
                "internal_grade": "B5", "pd_raw": Decimal("0.050000"),
                "ext_rating": "B", "is_default": False,
            },
            # Defaulted guarantor O_DEF
            {
                "obligor_id": "O_DEF", "group_id": "G3", "obligor_type": "BANK",
                "is_large_fi": False, "annual_sales_hkd": None,
                "internal_grade": "D", "pd_raw": Decimal("0.001000"),
                "ext_rating": "AAA", "is_default": True,
            },
            # Good guarantor O_BANK: BANK, PD=0.001, SENIOR LGD_U=0.45
            {
                "obligor_id": "O_BANK", "group_id": "G4", "obligor_type": "BANK",
                "is_large_fi": False, "annual_sales_hkd": None,
                "internal_grade": "A1", "pd_raw": Decimal("0.001000"),
                "ext_rating": "AA", "is_default": False,
            },
        ],
        fact_facility=[
            # F1: EAD = 1,000,000 HKD; C1 (CASH) covers 400,000 -> EAD_rem = 600,000
            {
                "facility_id": "F1", "obligor_id": "O_BORR", "currency": "HKD",
                "drawn_bal": Decimal("1000000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "UCC", "seniority": "SENIOR",
                "maturity_date": date(2028, 12, 31),
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
        ],
        dim_collateral=[
            {
                "coll_id": "C1", "coll_type": "CASH", "currency": "HKD",
                "market_value": Decimal("400000.00"), "issue_date": date(2025, 1, 1),
                "maturity_date": None, "seller_call_date": None,
            },
        ],
        map_fac_coll=[
            {"facility_id": "F1", "coll_id": "C1", "pledge_rank": 1},
        ],
        fact_guarantee=[
            # G1: worse guarantor -> rejected
            {
                "guar_id": "G1", "facility_id": "F1", "guarantor_id": "O_WORSE",
                "currency": "HKD", "guar_amount": Decimal("300000.00"),
                "issue_date": date(2025, 1, 1), "maturity_date": date(2029, 12, 31),
                "seller_call_date": None,
            },
            # G2: defaulted guarantor -> rejected
            {
                "guar_id": "G2", "facility_id": "F1", "guarantor_id": "O_DEF",
                "currency": "HKD", "guar_amount": Decimal("300000.00"),
                "issue_date": date(2025, 1, 1), "maturity_date": date(2029, 12, 31),
                "seller_call_date": None,
            },
            # G3: good bank guarantor in USD (100,000 USD = 780,000 HKD; H_fx=8%, m=0.92 => cap=717,600 > 600,000 -> wait, use 500,000 HKD equiv!)
            # Use 50,000 USD = 390,000 HKD; m = 0.92 => cap = 358,800.000000 <= 600,000
            {
                "guar_id": "G3", "facility_id": "F1", "guarantor_id": "O_BANK",
                "currency": "USD", "guar_amount": Decimal("50000.00"),
                "issue_date": date(2025, 1, 1), "maturity_date": date(2029, 12, 31),
                "seller_call_date": None,
            },
        ],
    )

    golden.run(in_dir, out_dir, phase=1)

    # All 3 guarantees appear in out_guar
    guars = {r["guar_id"]: r for r in _read_rows(out_dir / "out_guar.parquet")}
    assert set(guars.keys()) == {"G1", "G2", "G3"}
    assert guars["G1"]["covered"] == Decimal("0.000000")
    assert guars["G2"]["covered"] == Decimal("0.000000")
    assert guars["G3"]["h_fx"] == Decimal("0.08")
    assert guars["G3"]["m"] == Decimal("0.9200000000")
    assert guars["G3"]["covered"] == Decimal("358800.000000")

    # Portions: G3 (358,800) + OWN (641,200)
    portions = {r["portion_id"]: r for r in _read_rows(out_dir / "out_portion.parquet")}
    assert set(portions.keys()) == {"G3", "OWN"}

    p_g3 = portions["G3"]
    assert p_g3["asset_class"] == "BANK"
    assert p_g3["pd_band"] == "0.00-0.15%"
    assert p_g3["pd"] == pytest.approx(0.001, rel=1e-12)
    assert p_g3["lgd"] == pytest.approx(0.45, rel=1e-12)
    assert p_g3["ead"] == Decimal("358800.000000")
    exp_g3_rwa = _hand_firb_k(0.001, 0.45) * 12.5 * 358_800.0
    exp_g3_el = 0.001 * 0.45 * 358_800.0
    assert p_g3["irb_rwa"] == pytest.approx(exp_g3_rwa, rel=1e-10)
    assert p_g3["el"] == pytest.approx(exp_g3_el, rel=1e-10)

    p_own = portions["OWN"]
    # Final uncovered EAD_rem = 600,000 - 358,800 = 241,200; OWN EAD = 1,000,000 - 358,800 = 641,200
    exp_own_lgd = (0.40 * 241_200.0 + 0.00 * 400_000.0) / 641_200.0
    exp_own_rwa = _hand_firb_k(0.02, exp_own_lgd) * 12.5 * 641_200.0
    exp_own_el = 0.02 * exp_own_lgd * 641_200.0
    assert p_own["asset_class"] == "LARGE_CORP"
    assert p_own["pd_band"] == "0.75-2.50%"
    assert p_own["ead"] == Decimal("641200.000000")
    assert p_own["lgd"] == pytest.approx(exp_own_lgd, rel=1e-12)
    assert p_own["irb_rwa"] == pytest.approx(exp_own_rwa, rel=1e-10)
    assert p_own["el"] == pytest.approx(exp_own_el, rel=1e-10)

    # out_facility.lgd_star uses E_U INCLUDING guaranteed portion (600,000)
    fac = _read_rows(out_dir / "out_facility.parquet")[0]
    assert fac["lgd_star"] == pytest.approx((0.40 * 600_000.0) / 1_000_000.0, rel=1e-12)
    assert fac["irb_rwa"] == pytest.approx(exp_g3_rwa + exp_own_rwa, rel=1e-10)
    assert fac["el"] == pytest.approx(exp_g3_el + exp_own_el, rel=1e-10)

    # Report EAD conservation
    rpt = _read_rows(out_dir / "rpt_mabs3_iiic_summary.parquet")
    assert sum(r["ead"] for r in rpt) == Decimal("1000000.000000")


def test_retail_ltv_and_stc_cap(tmp_path: Path) -> None:
    """Verify multi-lien cumulative LTV (with peers), unhedged FX 105%*1.5 capped at 150%, and non-reg RRE."""
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"

    _write_inputs(
        in_dir,
        dim_property=[
            # P1: valuation = 10,000,000 (origination, reval_trigger=False)
            {
                "prop_id": "P1", "location_code": "HK",
                "origination_val_hkd": Decimal("10000000.00"),
                "current_val_hkd": Decimal("8000000.00"),
                "reval_trigger": False, "is_completed": True, "is_regulatory_rre": True,
            },
            # P2: valuation = 10,000,000 (current, reval_trigger=True)
            {
                "prop_id": "P2", "location_code": "HK",
                "origination_val_hkd": Decimal("12000000.00"),
                "current_val_hkd": Decimal("10000000.00"),
                "reval_trigger": True, "is_completed": True, "is_regulatory_rre": True,
            },
            # P3: non-regulatory RRE (75% base regardless of LTV)
            {
                "prop_id": "P3", "location_code": "NON_HK",
                "origination_val_hkd": Decimal("10000000.00"),
                "current_val_hkd": Decimal("10000000.00"),
                "reval_trigger": False, "is_completed": False, "is_regulatory_rre": False,
            },
        ],
        fact_retail_mortgage=[
            # R1: 1st lien on P1, 4.5M -> LTV = 45% -> 20%
            {
                "facility_id": "R1", "obligor_id": "RO1", "prop_id": "P1", "lien_rank": 1,
                "loan_currency": "HKD", "income_currency": "HKD",
                "is_fx_hedged": False, "is_ipre": False,
                "drawn_bal": Decimal("4500000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "ccf": Decimal("0.500000"),
                "pd_raw": Decimal("0.000100"),  # floored to 0.0005
                "lgd_raw": Decimal("0.030000"),  # floored to 0.05
                "el_be_rate": Decimal("0.000000"), "is_default": False,
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("1000.00"),
            },
            # R2: 2nd lien on P1, drawn 1M + undrawn 3.5M (ccf=0.40 -> EAD=2.4M, nominal=4.5M)
            # Cumulative LTV = (4.5M + 4.5M) / 10M = 90% -> 40%
            {
                "facility_id": "R2", "obligor_id": "RO1", "prop_id": "P1", "lien_rank": 2,
                "loan_currency": "HKD", "income_currency": "HKD",
                "is_fx_hedged": False, "is_ipre": False,
                "drawn_bal": Decimal("1000000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("3500000.00"), "ccf": Decimal("0.400000"),
                "pd_raw": Decimal("0.010000"), "lgd_raw": Decimal("0.200000"),
                "el_be_rate": Decimal("0.000000"), "is_default": False,
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
            # R3: JPY IPRE unhedged on P2, 210,000,000 JPY * 0.05 = 10,500,000 HKD => LTV = 105%
            # Base 105% * 1.5 = 157.5% -> capped at 150%!
            {
                "facility_id": "R3", "obligor_id": "RO2", "prop_id": "P2", "lien_rank": 1,
                "loan_currency": "JPY", "income_currency": "HKD",
                "is_fx_hedged": False, "is_ipre": True,
                "drawn_bal": Decimal("210000000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "ccf": Decimal("0.500000"),
                "pd_raw": Decimal("0.020000"), "lgd_raw": Decimal("0.250000"),
                "el_be_rate": Decimal("0.000000"), "is_default": False,
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
            # R4 & R5: Same lien_rank=1 peers on P3 (non-regulatory RRE, unhedged USD vs HKD)
            # Each 200,000 USD = 1,560,000 HKD => mutual numerator = 3,120,000, LTV = 0.312
            # Non-regulatory RRE => 75% * 1.5 = 112.5%
            {
                "facility_id": "R4", "obligor_id": "RO3", "prop_id": "P3", "lien_rank": 1,
                "loan_currency": "USD", "income_currency": "HKD",
                "is_fx_hedged": False, "is_ipre": False,
                "drawn_bal": Decimal("200000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "ccf": Decimal("0.500000"),
                "pd_raw": Decimal("0.005000"), "lgd_raw": Decimal("0.150000"),
                "el_be_rate": Decimal("0.000000"), "is_default": False,
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
            {
                "facility_id": "R5", "obligor_id": "RO3", "prop_id": "P3", "lien_rank": 1,
                "loan_currency": "USD", "income_currency": "HKD",
                "is_fx_hedged": True, "is_ipre": False,  # hedged -> no 1.5x => 75%
                "drawn_bal": Decimal("200000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "ccf": Decimal("0.500000"),
                "pd_raw": Decimal("0.005000"), "lgd_raw": Decimal("0.150000"),
                "el_be_rate": Decimal("0.000000"), "is_default": False,
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
        ],
    )

    golden.run(in_dir, out_dir, phase=1)

    ltv_rows = {r["facility_id"]: r for r in _read_rows(out_dir / "out_ltv.parquet")}
    assert ltv_rows["R1"]["numerator"] == Decimal("4500000.00")
    assert ltv_rows["R1"]["valuation"] == Decimal("10000000.00")
    assert ltv_rows["R2"]["numerator"] == Decimal("9000000.00")
    assert ltv_rows["R3"]["numerator"] == Decimal("10500000.00")
    assert ltv_rows["R3"]["valuation"] == Decimal("10000000.00")
    assert ltv_rows["R4"]["numerator"] == Decimal("3120000.00")
    assert ltv_rows["R5"]["numerator"] == Decimal("3120000.00")

    fac = {r["facility_id"]: r for r in _read_rows(out_dir / "out_facility.parquet")}
    assert fac["R1"]["ltv"] == Decimal("0.4500000000")
    assert fac["R1"]["stc_rw"] == Decimal("0.2000")
    assert fac["R1"]["stc_rwa"] == pytest.approx(900_000.0, rel=1e-12)
    assert fac["R1"]["pd_eff"] == pytest.approx(0.0005, rel=1e-12)
    assert fac["R1"]["lgd_star"] == pytest.approx(0.05, rel=1e-12)
    assert fac["R1"]["irb_rwa"] == pytest.approx(
        _hand_retail_k(0.0005, 0.05) * 12.5 * 4_500_000.0, rel=1e-10
    )

    assert fac["R2"]["ltv"] == Decimal("0.9000000000")
    assert fac["R2"]["ead"] == Decimal("2400000.00")
    assert fac["R2"]["stc_rw"] == Decimal("0.4000")
    assert fac["R2"]["stc_rwa"] == pytest.approx(960_000.0, rel=1e-12)

    assert fac["R3"]["ltv"] == Decimal("1.0500000000")
    assert fac["R3"]["stc_rw"] == Decimal("1.5000")
    assert fac["R3"]["stc_rwa"] == pytest.approx(15_750_000.0, rel=1e-12)

    assert fac["R4"]["stc_rw"] == Decimal("1.1250")
    assert fac["R5"]["stc_rw"] == Decimal("0.7500")


def test_defaulted_corp_and_retail(tmp_path: Path) -> None:
    """Verify defaulted corporate & retail IRB, STC 100%/150%, EL-EP reconcile, and Output Floor."""
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"

    _write_inputs(
        in_dir,
        dim_obligor=[
            {
                "obligor_id": "OD", "group_id": "GD", "obligor_type": "NON_FIN_CORP",
                "is_large_fi": False, "annual_sales_hkd": Decimal("100000000.00"),
                "internal_grade": "D", "pd_raw": Decimal("0.050000"),  # dirty pd_raw -> forced 1.0
                "ext_rating": "CCC", "is_default": True,
            },
            {
                "obligor_id": "OAAA", "group_id": "GAAA", "obligor_type": "SOV",
                "is_large_fi": False, "annual_sales_hkd": None,
                "internal_grade": "S1", "pd_raw": Decimal("0.000000"),
                "ext_rating": "AAA", "is_default": False,
            },
        ],
        fact_facility=[
            # F_DEF_100: spec_prov = 200,000 >= 20% * 1,000,000 => STC 100%; SUB LGD_U=0.75
            {
                "facility_id": "F_DEF_100", "obligor_id": "OD", "currency": "HKD",
                "drawn_bal": Decimal("900000.00"), "accrued_int": Decimal("100000.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "UCC", "seniority": "SUB",
                "maturity_date": date(2027, 12, 31),
                "specific_provision": Decimal("200000.00"), "general_provision": Decimal("0.00"),
            },
            # F_DEF_150: spec_prov = 199,999.99 < 20% * 1,000,000 => STC 150%; SENIOR NON_FIN LGD_U=0.40
            {
                "facility_id": "F_DEF_150", "obligor_id": "OD", "currency": "HKD",
                "drawn_bal": Decimal("1000000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "UCC", "seniority": "SENIOR",
                "maturity_date": date(2027, 12, 31),
                "specific_provision": Decimal("199999.99"), "general_provision": Decimal("10000.00"),
            },
        ],
        fact_guarantee=[
            # Even AAA sovereign guarantee must NOT substitute a defaulted borrower
            {
                "guar_id": "GD1", "facility_id": "F_DEF_100", "guarantor_id": "OAAA",
                "currency": "HKD", "guar_amount": Decimal("500000.00"),
                "issue_date": date(2025, 1, 1), "maturity_date": date(2029, 12, 31),
                "seller_call_date": None,
            },
        ],
        dim_property=[
            {
                "prop_id": "PD1", "location_code": "HK",
                "origination_val_hkd": Decimal("5000000.00"),
                "current_val_hkd": Decimal("5000000.00"),
                "reval_trigger": False, "is_completed": True, "is_regulatory_rre": True,
            },
        ],
        fact_retail_mortgage=[
            # Non-IPRE defaulted retail with unhedged USD -> STC 100% (no FX mult)
            {
                "facility_id": "RD1", "obligor_id": "ROD1", "prop_id": "PD1", "lien_rank": 1,
                "loan_currency": "USD", "income_currency": "HKD",
                "is_fx_hedged": False, "is_ipre": False,
                "drawn_bal": Decimal("100000.00"),  # 780,000 HKD
                "accrued_int": Decimal("0.00"), "undrawn_limit": Decimal("0.00"),
                "ccf": Decimal("0.500000"), "pd_raw": Decimal("0.100000"),
                "lgd_raw": Decimal("0.300000"), "el_be_rate": Decimal("0.220000"),
                "is_default": True,
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
            # IPRE defaulted retail with <20% spec prov & unhedged USD -> STC 150% (no FX mult)
            {
                "facility_id": "RD2", "obligor_id": "ROD2", "prop_id": "PD1", "lien_rank": 2,
                "loan_currency": "USD", "income_currency": "HKD",
                "is_fx_hedged": False, "is_ipre": True,
                "drawn_bal": Decimal("100000.00"),  # 780,000 HKD
                "accrued_int": Decimal("0.00"), "undrawn_limit": Decimal("0.00"),
                "ccf": Decimal("0.500000"), "pd_raw": Decimal("0.100000"),
                "lgd_raw": Decimal("0.200000"), "el_be_rate": Decimal("0.250000"),  # K = max(0, 0.20 - 0.25) = 0
                "is_default": True,
                "specific_provision": Decimal("10000.00"),  # 78,000 HKD = 10% < 20%
                "general_provision": Decimal("0.00"),
            },
        ],
    )

    golden.run(in_dir, out_dir, phase=1)

    fac = {r["facility_id"]: r for r in _read_rows(out_dir / "out_facility.parquet")}
    assert fac["F_DEF_100"]["asset_class"] == "DEFAULTED"
    assert fac["F_DEF_100"]["pd_eff"] == pytest.approx(1.0)
    assert fac["F_DEF_100"]["irb_rwa"] == pytest.approx(0.0)
    assert fac["F_DEF_100"]["el"] == pytest.approx(750_000.0)
    assert fac["F_DEF_100"]["stc_rw"] == Decimal("1.0000")

    assert fac["F_DEF_150"]["irb_rwa"] == pytest.approx(0.0)
    assert fac["F_DEF_150"]["el"] == pytest.approx(400_000.0)
    assert fac["F_DEF_150"]["stc_rw"] == Decimal("1.5000")

    # Guarantee not accepted
    guar = _read_rows(out_dir / "out_guar.parquet")[0]
    assert guar["covered"] == Decimal("0.000000")

    # Retail defaulted
    assert fac["RD1"]["asset_class"] == "RETAIL_RESIDENTIAL_MORTGAGE"
    assert fac["RD1"]["pd_eff"] == pytest.approx(1.0)
    assert fac["RD1"]["stc_rw"] == Decimal("1.0000")
    # K = 0.30 - 0.22 = 0.08 -> RWA = 0.08 * 12.5 * 780,000 = 780,000; EL = 0.22 * 780,000 = 171,600
    assert fac["RD1"]["irb_rwa"] == pytest.approx(780_000.0)
    assert fac["RD1"]["el"] == pytest.approx(171_600.0)

    assert fac["RD2"]["stc_rw"] == Decimal("1.5000")
    assert fac["RD2"]["irb_rwa"] == pytest.approx(0.0)
    assert fac["RD2"]["el"] == pytest.approx(195_000.0)

    # Output floor check:
    # IRB RWA = 780,000; STC RWA = 1,000,000 + 1,500,000 + 780,000 + 1,170,000 = 4,450,000
    # Floor = 0.725 * 4,450,000 = 3,226,250.00; Addon = 2,446,250.00
    floor = _read_rows(out_dir / "rpt_output_floor_check.parquet")[0]
    assert floor["irb_rwa"] == Decimal("780000.00")
    assert floor["stc_rwa"] == Decimal("4450000.00")
    assert floor["floor_rwa"] == Decimal("3226250.00")
    assert floor["floor_addon"] == Decimal("2446250.00")
    assert floor["final_rwa"] == Decimal("3226250.00")

    # EL-EP Reconcile:
    # Total EL = 750,000 + 400,000 + 171,600 + 195,000 = 1,516,600.00
    # Total EP = 200,000 + 199,999.99 + 10,000 + 78,000 = 487,999.99
    # Shortfall = 1,028,600.01
    elep = _read_rows(out_dir / "rpt_el_ep_reconcile.parquet")[0]
    assert elep["total_el"] == Decimal("1516600.00")
    assert elep["total_ep"] == Decimal("487999.99")
    assert elep["shortfall"] == Decimal("1028600.01")
    assert elep["excess"] == Decimal("0.00")


def test_sovereign_pd_zero_and_phase2(tmp_path: Path) -> None:
    """Verify Sovereign PD = 0 (no floor, K=0, EL=0), SME vs LARGE_CORP, and Phase 2 changes."""
    in_dir = tmp_path / "in"
    out_p1 = tmp_path / "out_p1"
    out_p2 = tmp_path / "out_p2"

    _write_inputs(
        in_dir,
        dim_obligor=[
            # Sovereign PD = 0
            {
                "obligor_id": "O_SOV0", "group_id": "GS", "obligor_type": "SOV",
                "is_large_fi": False, "annual_sales_hkd": None,
                "internal_grade": "S0", "pd_raw": Decimal("0.000000"),
                "ext_rating": "AAA", "is_default": False,
            },
            # Sovereign PD = 0.0001 (below 0.05% floor, NOT floored for SOV)
            {
                "obligor_id": "O_SOV1", "group_id": "GS", "obligor_type": "SOV",
                "is_large_fi": False, "annual_sales_hkd": None,
                "internal_grade": "S1", "pd_raw": Decimal("0.000100"),
                "ext_rating": "AA", "is_default": False,
            },
            # SME NON_FIN_CORP (sales = 200M HKD)
            {
                "obligor_id": "O_SME", "group_id": "G1", "obligor_type": "NON_FIN_CORP",
                "is_large_fi": False, "annual_sales_hkd": Decimal("200000000.00"),
                "internal_grade": "M1", "pd_raw": Decimal("0.010000"),
                "ext_rating": None, "is_default": False,
            },
            # NON_FIN_CORP with negative sales => LARGE_CORP (not SME!)
            {
                "obligor_id": "O_NEG", "group_id": "G2", "obligor_type": "NON_FIN_CORP",
                "is_large_fi": False, "annual_sales_hkd": Decimal("-50.00"),
                "internal_grade": "L1", "pd_raw": Decimal("0.010000"),
                "ext_rating": None, "is_default": False,
            },
        ],
        fact_facility=[
            {
                "facility_id": "F_SOV0", "obligor_id": "O_SOV0", "currency": "HKD",
                "drawn_bal": Decimal("5000000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "UCC", "seniority": "SENIOR",
                "maturity_date": date(2028, 12, 31),
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
            {
                "facility_id": "F_SOV1", "obligor_id": "O_SOV1", "currency": "HKD",
                "drawn_bal": Decimal("1000000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "UCC", "seniority": "SENIOR",
                "maturity_date": date(2028, 12, 31),
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
            {
                "facility_id": "F_SME", "obligor_id": "O_SME", "currency": "HKD",
                "drawn_bal": Decimal("1000000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "IRREVOCABLE", "seniority": "SENIOR",
                "maturity_date": date(2028, 12, 31),
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
            {
                "facility_id": "F_NEG", "obligor_id": "O_NEG", "currency": "HKD",
                "drawn_bal": Decimal("1000000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "DIRECT_SUB", "seniority": "SENIOR",
                "maturity_date": date(2028, 12, 31),
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
        ],
    )

    golden.run(in_dir, out_p1, phase=1)
    fac1 = {r["facility_id"]: r for r in _read_rows(out_p1 / "out_facility.parquet")}

    assert fac1["F_SOV0"]["asset_class"] == "SOVEREIGN"
    assert fac1["F_SOV0"]["pd_eff"] == 0.0
    assert fac1["F_SOV0"]["irb_rwa"] == 0.0
    assert fac1["F_SOV0"]["el"] == 0.0
    assert fac1["F_SOV0"]["stc_rw"] == Decimal("0.0000")
    assert fac1["F_SOV0"]["stc_rwa"] == 0.0

    assert fac1["F_SOV1"]["pd_eff"] == pytest.approx(0.0001, rel=1e-12)
    assert fac1["F_SOV1"]["irb_rwa"] == pytest.approx(
        _hand_firb_k(0.0001, 0.45) * 12.5 * 1_000_000.0, rel=1e-10
    )

    assert fac1["F_SME"]["asset_class"] == "SME_CORP"
    assert fac1["F_SME"]["stc_rw"] == Decimal("0.8500")
    assert fac1["F_SME"]["lgd_star"] == pytest.approx(0.40, rel=1e-12)
    assert fac1["F_SME"]["irb_rwa"] == pytest.approx(
        _hand_firb_k(0.01, 0.40, sme_sales_hkd=200_000_000.0) * 12.5 * 1_000_000.0,
        rel=1e-10,
    )

    assert fac1["F_NEG"]["asset_class"] == "LARGE_CORP"
    assert fac1["F_NEG"]["stc_rw"] == Decimal("1.0000")
    assert fac1["F_NEG"]["irb_rwa"] == pytest.approx(
        _hand_firb_k(0.01, 0.40) * 12.5 * 1_000_000.0, rel=1e-10
    )

    # Phase 2: NON_FIN_CORP SENIOR LGD_U = 42% + OTHER_PHYSICAL collateral (H_c=40%, LGD_S=25%)
    in_p2 = tmp_path / "in_p2"
    _write_inputs(
        in_p2,
        dim_obligor=[
            {
                "obligor_id": "O_CORP", "group_id": "G1", "obligor_type": "NON_FIN_CORP",
                "is_large_fi": False, "annual_sales_hkd": Decimal("1000000000.00"),
                "internal_grade": "B1", "pd_raw": Decimal("0.010000"),
                "ext_rating": "A", "is_default": False,
            },
        ],
        fact_facility=[
            {
                "facility_id": "F_P2", "obligor_id": "O_CORP", "currency": "HKD",
                "drawn_bal": Decimal("1000000.00"), "accrued_int": Decimal("0.00"),
                "undrawn_limit": Decimal("0.00"), "obs_type": "UCC", "seniority": "SENIOR",
                "maturity_date": date(2028, 12, 31),
                "specific_provision": Decimal("0.00"), "general_provision": Decimal("0.00"),
            },
        ],
        dim_collateral=[
            # OTHER_PHYSICAL: MV = 1,000,000, H_c = 40% => V_init = 600,000; LGD_S = 25%
            {
                "coll_id": "C_OP", "coll_type": "OTHER_PHYSICAL", "currency": "HKD",
                "market_value": Decimal("1000000.00"), "issue_date": date(2024, 1, 1),
                "maturity_date": None, "seller_call_date": None,
            },
        ],
        map_fac_coll=[
            {"facility_id": "F_P2", "coll_id": "C_OP", "pledge_rank": 1},
        ],
    )

    golden.run(in_p2, out_p2, phase=2)
    fac2 = _read_rows(out_p2 / "out_facility.parquet")[0]
    # LGD* = (0.42 * 400,000 + 0.25 * 600,000) / 1,000,000 = 0.318
    assert fac2["lgd_star"] == pytest.approx(0.318, rel=1e-12)
    assert fac2["irb_rwa"] == pytest.approx(
        _hand_firb_k(0.01, 0.318) * 12.5 * 1_000_000.0, rel=1e-10
    )
