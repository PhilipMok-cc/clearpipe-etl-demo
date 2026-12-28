#!/usr/bin/env python3
"""Works the month out a second time, without ClearPipe, and compares every loan and every total.

    python3 tools/check_results.py 2026-10-30 [--program clearpipe] [--customers FILE]

It reads the files in data/in and the tables in rules/ itself, uses exact fractions for money and only
the standard library of Python. Nothing is taken from the pipelines, so a mistake would have to be made
twice, in two languages, to go unnoticed. Run it in the project folder.
"""

import argparse
import csv
import io
import json
import math
import re
import subprocess
import sys
import zipfile
from collections import defaultdict
from datetime import date
from fractions import Fraction as F
from pathlib import Path
from statistics import NormalDist
from xml.etree import ElementTree

NORMAL = NormalDist()
Z999 = NORMAL.inv_cdf(0.999)


def cdf(x):
    return math.erfc(-x / math.sqrt(2)) / 2


def rounded(x, places=2):
    """Half away from zero; no amount here is below zero."""
    n = 10 ** places
    return F(math.floor(x * n + F(1, 2)), n)


def cut_off(x, places=6):
    n = 10 ** places
    return F(math.floor(x * n), n)


def rows(path):
    with open(path, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def day(s):
    return date.fromisoformat(s) if s else None


def read_loans(path):
    """The fixed-width file, cut by byte position because Chinese characters take two bytes."""
    out = []
    for line in path.read_bytes().split(b"\r\n"):
        if line[:1] == b"D":
            at, x = 1, {}
            for name, width in [("loan_id", 10), ("customer_id", 10), ("name", 26), ("currency", 3), ("drawn", 15), ("accrued_interest", 13),
                                ("undrawn", 15), ("undrawn_type", 12), ("seniority", 12), ("maturity_date", 8), ("specific", 13), ("general", 13)]:
                x[name] = line[at:at + width].decode("big5").strip()
                at += width
            for name in ("drawn", "accrued_interest", "undrawn", "specific", "general"):
                x[name] = F(int(x[name]), 100)
            m = x["maturity_date"]
            x["maturity_date"] = date(int(m[:4]), int(m[4:6]), int(m[6:]))
            out.append(x)
    return out


def pd_band(pd):
    if pd >= 1:
        return "In default"
    for up_to, name in [(0.0015, "0.00-0.15%"), (0.0025, "0.15-0.25%"), (0.005, "0.25-0.50%"), (0.0075, "0.50-0.75%"),
                        (0.025, "0.75-2.50%"), (0.1, "2.50-10.00%")]:
        if pd < F(str(up_to)):
            return name
    return "10.00-100.00%"


def company_capital(pd, sales, large):
    """Capital for one dollar of loss: Basel III, a maturity of 2.5 years."""
    if pd in (0, 1):
        return 0.0
    p = float(pd)
    w = (1 - math.exp(-50 * p)) / (1 - math.exp(-50))
    r = 0.12 * w + 0.24 * (1 - w)
    if sales is not None:
        r -= 0.04 * (1 - (min(max(float(sales) / 1e6, 50.0), 500.0) - 50) / 450)
    if large:
        r *= 1.25
    b = (0.11852 - 0.05478 * math.log(p)) ** 2
    return (cdf((NORMAL.inv_cdf(p) + math.sqrt(r) * Z999) / math.sqrt(1 - r)) - p) / (1 - 1.5 * b)


def share(today, loan_end, start, ends, same_currency):
    """How much of a cover counts, given when the loan and the cover end."""
    cut = F(1) if same_currency else F(92, 100)
    ends = [e for e in ends if e]
    if not ends or min(ends) >= loan_end:
        return cut
    end = min(ends)
    left = F((end - today).days, 365)
    if (end - start).days < 365 or left <= F(1, 4):
        return F(0)
    loan = min(F(5), F((loan_end - today).days, 365))
    return rounded(cut * (min(left, loan) - F(1, 4)) / (loan - F(1, 4)), 10)


def work_out(day_, folder, customers_file=None):
    today, d, src = date.fromisoformat(day_), day_.replace("-", ""), folder / "data/in"
    rate = {x["currency"]: F(x["hkd"]) for x in json.loads((src / f"rates_{d}.json").read_text(encoding="utf-8"))["rates"]}
    loss = {(x["customer_type"], x["seniority"]): F(x["lgd_unsecured"]) for x in rows(folder / "rules/unsecured_loss.csv")}
    factor = {x["undrawn_type"]: F(x["conversion_factor"]) for x in rows(folder / "rules/conversion_factors.csv")}
    kinds = {x["collateral_type"]: (F(x["haircut"]), F(x["lgd_secured"])) for x in rows(folder / "rules/collateral_types.csv")}
    weights = {(x["weight_class"], x["rating"]): F(x["risk_weight"]) for x in rows(folder / "rules/risk_weights.csv")}

    def hkd(amount, currency):
        return rounded(F(amount) * rate[currency])

    people = {}
    for x in rows(customers_file or src / f"customers_{d}.csv"):
        kind, bad = x["customer_type"], x["in_default"] == "true"
        sales = F(x["annual_sales_hkd"] or 0)
        small = kind == "NON_FIN_CORP" and 0 < sales <= 500_000_000 and not bad
        pd = F(1) if bad else F(x["pd"]) if kind == "SOV" else max(F(x["pd"]), F("0.0005"))
        people[x["customer_id"]] = {
            "kind": kind, "bad": bad, "pd": pd, "capital": company_capital(pd, sales if small else None, x["large_financial"] == "true"),
            "class": "In default" if bad else {"SOV": "Government", "BANK": "Bank"}.get(kind, "Small or medium company" if small else "Large company"),
            "weight": weights[{"SOV": "SOV", "BANK": "BANK"}.get(kind, "SME" if small else "CORP"), x["rating"] or "NR"],
        }

    loans = {}
    for x in read_loans(src / f"loans_{d}.dat"):
        c, cur = people[x["customer_id"]], x["currency"]
        owed = hkd(x["drawn"], cur) + hkd(x["accrued_interest"], cur)
        specific = hkd(x["specific"], cur)
        w = c["weight"] if not c["bad"] else F(1) if owed and specific >= owed / 5 else F(3, 2)
        exposure = owed + rounded(hkd(x["undrawn"], cur) * factor[x["undrawn_type"]])
        loans[x["loan_id"]] = {"c": c, "cur": cur, "end": x["maturity_date"], "lgd": loss[c["kind"], x["seniority"]], "exposure": exposure,
                               "open": exposure, "secured_loss": F(0), "guaranteed": F(0), "weight": w, "allowance": specific + hkd(x["general"], cur)}

    # The five grades. `drawn` and what was set aside are compared in the currency of the loan.
    owed = {x["loan_id"]: x for x in read_loans(src / f"loans_{d}.dat")}
    grades = {}
    for x in rows(src / f"conduct_{d}.csv"):
        loan, late = owed[x["loan_id"]], int(x["days_late"])
        g = 1 if late <= 30 else 2 if late <= 90 else 3 if late <= 180 else 4
        if g < 3 and x["last_grade"] in ("Substandard", "Doubtful", "Loss") and int(x["months_on_time"]) < 6:
            g = 3
        if loan["drawn"] and loan["specific"] / loan["drawn"] >= F(9, 10):
            g = 5
        grades[x["loan_id"],] = {"grade": ["Pass", "Special mention", "Substandard", "Doubtful", "Loss"][g - 1]}

    # Collateral: in the order of its number, then rank, then loan number.
    things, used = {}, {}
    for x in rows(src / f"collateral_{d}.csv"):
        haircut, lgd = kinds[x["collateral_type"]]
        things[x["collateral_id"]] = [rounded(hkd(x["market_value"], x["currency"]) * (1 - haircut)), lgd, x]
    for p in sorted(rows(src / f"pledges_{d}.csv"), key=lambda p: (p["collateral_id"], int(p["rank"]), p["loan_id"])):
        thing, loan = things[p["collateral_id"]], loans[p["loan_id"]]
        value, lgd, x = thing
        s = share(today, loan["end"], day(x["start_date"]), [day(x["maturity_date"]), day(x["early_end_date"])], x["currency"] == loan["cur"])
        most = cut_off(value * s)
        covered = min(loan["open"], most)
        if covered <= 0:
            continue
        taken = value if most <= loan["open"] else min(value, F(math.ceil(covered / s * 10**6), 10**6))
        thing[0] -= taken
        loan["open"] -= covered
        loan["secured_loss"] += covered * lgd
        used[p["collateral_id"], p["loan_id"]] = {"covered": covered, "value_used": taken}

    parts = {}

    def part(loan_id, name, c, exposure, lost):
        parts[loan_id, name] = {"asset_class": c["class"], "pd_band": pd_band(c["pd"]), "exposure": exposure, "pd": c["pd"], "loss": lost,
                                "expected_loss": float(lost * c["pd"]), "rwa": float(lost) * c["capital"] * 12.5}

    guarantees = {}
    for g in sorted(rows(src / f"guarantees_{d}.csv"), key=lambda g: g["guarantee_id"]):
        loan, by = loans[g["loan_id"]], people[g["guarantor_id"]]
        lgd = loss[by["kind"], "SENIOR"]
        better = by["capital"] * float(lgd) < loan["c"]["capital"] * float(loan["lgd"])
        covered = F(0)
        if better and not by["bad"] and not loan["c"]["bad"]:
            s = share(today, loan["end"], day(g["start_date"]), [day(g["maturity_date"]), day(g["early_end_date"])], g["currency"] == loan["cur"])
            covered = min(loan["open"], cut_off(hkd(g["amount"], g["currency"]) * s))
        guarantees[g["guarantee_id"],] = {"covered": covered}
        if covered:
            loan["open"] -= covered
            loan["guaranteed"] += covered
            part(g["loan_id"], g["guarantee_id"], by, covered, covered * lgd)
    for i, x in loans.items():
        if x["exposure"] > x["guaranteed"]:
            part(i, "Own", x["c"], x["exposure"] - x["guaranteed"], x["open"] * x["lgd"] + x["secured_loss"])

    # Home loans.
    homes = {x["property_id"]: x for x in rows(src / f"properties_{d}.csv")}
    against = defaultdict(list)
    mortgages = rows(src / f"mortgages_{d}.csv")
    for x in mortgages:
        cur = x["currency"]
        x["owed"] = hkd(x["drawn"], cur) + hkd(x["accrued_interest"], cur)
        x["more"] = hkd(x["undrawn"], cur)
        against[x["property_id"]].append((int(x["lien"]), x["owed"] + x["more"]))
    home_loans = {}
    for x in mortgages:
        home, bad, rented = homes[x["property_id"]], x["in_default"] == "true", x["rented_out"] == "true"
        value = F(home["value_now_hkd"] if home["use_value_now"] == "true" else home["value_at_start_hkd"])
        ltv = sum(a for lien, a in against[x["property_id"]] if lien <= int(x["lien"])) / value
        specific = hkd(x["specific_allowance"], x["currency"])
        exposure = x["owed"] + rounded(x["more"] * F(x["conversion_factor"]))
        lgd, best = max(F(x["lgd"]), F("0.05")), F(x["expected_loss_rate"])
        if bad:
            pd, capital, lost = F(1), float(max(lgd - best, 0)), best
            w = F(3, 2) if rented and not (x["owed"] and specific >= x["owed"] / 5) else F(1)
        else:
            pd = max(F(x["pd"]), F("0.0005"))
            p = float(pd)
            capital = float(lgd) * (cdf((NORMAL.inv_cdf(p) + math.sqrt(0.15) * Z999) / math.sqrt(0.85)) - p)
            lost = pd * lgd
            table = [30, 35, 45, 60, 75, 105] if rented else [20, 25, 30, 40, 50, 70]
            w = F(table[sum(ltv > F(step, 100) for step in (50, 60, 80, 90, 100))], 100) if home["meets_requirements"] == "true" else F(3, 4)
            if x["currency"] != x["income_currency"] and x["fx_hedged"] != "true":
                w = min(w * F(3, 2), F(3, 2))
        home_loans[x["mortgage_id"],] = {
            "asset_class": "Home loan", "pd_band": pd_band(pd), "ltv": rounded(ltv, 10), "exposure": exposure, "pd": pd, "loss": exposure * lgd,
            "expected_loss": float(exposure * lost), "rwa": float(exposure) * capital * 12.5, "standard_weight": w, "standard_rwa": w * exposure,
            "allowance": specific + hkd(x["general_allowance"], x["currency"])}

    loan_rows = {(i,): {"exposure": x["exposure"], "standard_weight": x["weight"], "standard_rwa": x["weight"] * x["exposure"],
                        "allowance": x["allowance"], "asset_class": x["c"]["class"]} for i, x in loans.items()}
    return {"loan_exposure": loan_rows, "collateral_use": used, "guarantee_use": guarantees, "loan_part": parts, "mortgage_result": home_loans, "loan_grade": grades}


def report(r):
    """The three sheets with figures, from the results above."""
    cells, standard = defaultdict(lambda: [F(0), F(0), F(0), 0.0, 0.0]), defaultdict(lambda: [F(0), F(0)])
    for x in [*r["loan_part"].values(), *r["mortgage_result"].values()]:
        for i, v in enumerate([x["exposure"], x["exposure"] * x["pd"], x["loss"], x["expected_loss"], x["rwa"]]):
            cells[x["asset_class"], x["pd_band"]][i] += v
    both = [*r["loan_exposure"].values(), *r["mortgage_result"].values()]
    for x in both:
        standard[x["asset_class"], x["standard_weight"]][0] += x["exposure"]
        standard[x["asset_class"], x["standard_weight"]][1] += x["standard_rwa"]
    internal, weighed = sum(c[4] for c in cells.values()), float(sum(s[1] for s in standard.values()))
    lost, kept, least = sum(c[3] for c in cells.values()), float(sum(x["allowance"] for x in both)), weighed * 0.725
    by_grade = defaultdict(lambda: [0, F(0), F(0)])
    for k, x in r["loan_grade"].items():
        for i, v in enumerate([1, r["loan_exposure"][k]["exposure"], r["loan_exposure"][k]["allowance"]]):
            by_grade[x["grade"],][i] += v
    return {
        "Loan grades": by_grade,
        "Summary": {(float(i),): [v] for i, v in enumerate([internal, weighed, least, max(least - internal, 0), max(least, internal), lost, kept,
                                                            max(lost - kept, 0), max(kept - lost, 0)], 1)},
        "Internal ratings": {k: [c[0], c[1] / c[0], c[2] / c[0], c[3], c[4]] for k, c in cells.items() if c[0]},
        "Standardised": {(k, float(w)): s for (k, w), s in standard.items()},
    }


def read_excel(path):
    """The cells of each sheet; just enough of the format for the report."""
    ns = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    out = {}
    with zipfile.ZipFile(path) as z:
        shared = []
        if "xl/sharedStrings.xml" in z.namelist():
            shared = ["".join(t.text or "" for t in s.iter(f"{{{ns['m']}}}t")) for s in ElementTree.fromstring(z.read("xl/sharedStrings.xml"))]
        names = [s.get("name") for s in ElementTree.fromstring(z.read("xl/workbook.xml")).find("m:sheets", ns)]
        for i, name in enumerate(names, 1):
            out[name] = []
            for row in ElementTree.fromstring(z.read(f"xl/worksheets/sheet{i}.xml")).iter(f"{{{ns['m']}}}row"):
                line = []
                for c in row:
                    text = "".join(t.text or "" for t in c.iter() if t.tag.endswith(("}v", "}t")))
                    line.append(shared[int(text)] if c.get("t") == "s" else text if c.get("t") in ("inlineStr", "str") else float(text) if text else None)
                out[name].append(line)
    return out


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("day")
    a.add_argument("--program", default="clearpipe")
    a.add_argument("--customers", type=Path, help="use this customer file, for a month that was corrected")
    a = a.parse_args()
    here, wrong, checked = Path("."), [], 0
    want = work_out(a.day, here, a.customers)

    def same(where, got, expected):
        nonlocal checked
        checked += 1
        if isinstance(expected, str):
            ok = got == expected
        elif isinstance(expected, F):
            ok = F(got) == expected  # money is exact to the last digit
        else:
            ok = math.isclose(float(got), expected, rel_tol=1e-11, abs_tol=0.000001)
        if not ok:
            wrong.append(f"{where}: ClearPipe has {got}, this check has {float(expected) if isinstance(expected, F) else expected}")

    keys = {"loan_exposure": ["loan_id"], "collateral_use": ["collateral_id", "loan_id"], "guarantee_use": ["guarantee_id"],
            "loan_part": ["loan_id", "part"], "mortgage_result": ["mortgage_id"], "loan_grade": ["loan_id"]}
    for name, expected in want.items():
        sql = f"SELECT * FROM risk.{name} WHERE _biz_date = '{a.day}'"
        out = subprocess.run([a.program, "query", sql], capture_output=True, encoding="utf-8")
        if out.returncode:
            sys.exit(out.stderr)
        got = {tuple(x[k] for k in keys[name]): x for x in csv.DictReader(io.StringIO(out.stdout))}
        for k in sorted(set(got) ^ set(expected)):
            wrong.append(f"{name} {k}: only {'ClearPipe' if k in got else 'this check'} has it")
        for k in set(got) & set(expected):
            for column, v in expected[k].items():
                same(f"{name} {k} {column}", got[k]["loss_if_default" if column == "loss" else column], v)
        print(f"{name}: {len(expected)} rows")

    book = read_excel(here / f"data/out/credit_risk_{a.day.replace('-', '')}.xlsx")
    for name, expected in report(want).items():
        n = 1 if name in ("Summary", "Loan grades") else 2
        got = {tuple(x[:n]): x[2 if name == "Summary" else n:] for x in book[name][1:]}
        if set(got) != set(expected):
            wrong.append(f"sheet {name}: other rows than expected: {sorted(map(str, set(got) ^ set(expected)))}")
        for k in set(got) & set(expected):
            # The sheets are rounded: amounts to the cent, averages to eight places.
            for column, (g, v) in enumerate(zip(got[k], expected[k])):
                checked += 1
                if abs(g - float(v)) > (6e-9 if name == "Internal ratings" and column in (1, 2) else 0.0051 + 1e-13 * abs(g)):
                    wrong.append(f"sheet {name} {k}: ClearPipe has {g}, this check has {float(v)}")
        print(f"sheet {name}: {len(expected)} rows")
    for w in wrong[:20]:
        print("DIFFERENT", w)
    print(f"{checked} figures compared, {len(wrong)} different")
    sys.exit(bool(wrong))


if __name__ == "__main__":
    main()
