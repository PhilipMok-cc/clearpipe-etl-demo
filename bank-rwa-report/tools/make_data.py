#!/usr/bin/env python3
"""Makes the files of the example "A simulated bank's RWA report". Everything is invented.

    python3 tools/make_data.py [--loans 800] [--seed 20261030] [--out data]

The same seed always gives the same files. The number of loans sets the size of all other files.
Only the standard library is used. `data/in` gets the files as they first arrive; `data/later` gets
the corrected files that the story asks for.
"""

import argparse
import csv
import json
import random
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

MONTHS = [date(2026, 10, 30), date(2026, 11, 30)]
CENT = Decimal("0.01")
RATES = {
    MONTHS[0]: {"HKD": "1", "USD": "7.8", "CNY": "1.0935", "EUR": "8.4712", "JPY": "0.05127", "GBP": "9.9325"},
    MONTHS[1]: {"HKD": "1", "USD": "7.79", "CNY": "1.0988", "EUR": "8.5206", "JPY": "0.05203", "GBP": "9.8710"},
}
CURRENCIES = ["HKD"] * 10 + ["USD"] * 5 + ["CNY"] * 3 + ["EUR", "JPY", "GBP"]
GRADES = [  # internal grade, probability of default, usual outside rating
    ("G01", "0.000300", "AAA"), ("G02", "0.000500", "AA"), ("G03", "0.000900", "A+"), ("G04", "0.001500", "A-"),
    ("G05", "0.002500", "BBB+"), ("G06", "0.005000", "BBB-"), ("G07", "0.009500", "BB+"), ("G08", "0.021000", "BB-"),
    ("G09", "0.048000", "B+"), ("G10", "0.110000", "B-"), ("G11", "0.230000", "CCC"),
]
# "例子" means "example": nobody should take these for real companies.
TRADES = [("Example Trading", "例子貿易"), ("Example Logistics", "例子物流"), ("Example Textiles", "例子紡織"),
          ("Example Builders", "例子建築"), ("Example Foods", "例子食品"), ("Example Printing", "例子印刷")]


def money(x):
    return Decimal(x).quantize(CENT, ROUND_HALF_UP)


class Maker:
    def __init__(self, loans, seed):
        self.r = random.Random(seed)
        self.n = loans
        self.first = MONTHS[0]
        self.customers = [self.customer(i) for i in range(1, max(40, loans // 2) + 1)]
        self.loans = [self.loan(i) for i in range(1, loans + 1)]
        self.collateral = [self.security(i) for i in range(1, max(20, loans * 2 // 5) + 1)]
        self.pledges = self.pledge()
        self.strong = [c for c in self.customers if c["customer_type"] in ("BANK", "SOV")] or self.customers
        self.guarantees = [self.guarantee(i) for i in range(1, max(10, loans // 8) + 1)]
        self.properties = [self.property(i) for i in range(1, max(20, loans * 2 // 5) + 1)]
        self.mortgages = self.mortgage()
        self.conduct = self.payments({})

    # ---- the first month ----

    def day(self, low, high):
        """A date between `low` and `high` days from the first reporting date."""
        return self.first + timedelta(days=self.r.randint(low, high))

    def amount(self, low, high, currency="HKD"):
        """An amount worth `low` to `high` Hong Kong dollars, small ones more often than large ones."""
        hkd = low * (high / low) ** self.r.random()
        return money(Decimal(hkd) / Decimal(RATES[self.first][currency]))

    def customer(self, i):
        r = self.r
        kind = r.choices(["NON_FIN_CORP", "FIN_CORP", "BANK", "SOV"], [80, 8, 9, 3])[0]
        low, high = {"SOV": (0, 4), "BANK": (0, 7)}.get(kind, (1, 10))
        g = min(high, max(low, round(r.gauss((low + high) / 2, 2))))
        grade, pd, rating = GRADES[g]
        sales = None
        if kind == "NON_FIN_CORP" and r.random() < 0.95:
            sales = r.choice([money(500_000_000), money(500_000_001), money(0)]) if r.random() < 0.03 else self.amount(8e6, 9e9)
        if kind == "SOV" and r.random() < 0.5:
            pd = "0.000000"
        return {
            "customer_id": f"C{i:06}", "customer_type": kind,
            "large_financial": kind in ("BANK", "FIN_CORP") and r.random() < 0.3,
            "annual_sales_hkd": sales, "grade": grade, "pd": Decimal(pd),
            "rating": rating if r.random() < (0.35 if kind == "NON_FIN_CORP" else 0.9) else (None if r.random() < 0.5 else "NR"),
            "in_default": kind != "SOV" and r.random() < 0.035,
        }

    def loan(self, i):
        r = self.r
        c, cur = r.choice(self.customers), r.choice(CURRENCIES)
        drawn = Decimal("0.00") if r.random() < 0.04 else self.amount(3e5, 2.5e8, cur)
        kind = r.choice(["CANCELLABLE", "COMMITTED", "GUARANTEE"])
        share = r.choice([0.1, 0.25, 0.4, 0.95]) if c["in_default"] else r.choice([0, 0, 0, 0.02])
        number = int(c["customer_id"][1:])
        english, chinese = TRADES[number // 2 % len(TRADES)]
        return {
            "loan_id": f"L{i:07}", "customer_id": c["customer_id"],
            "customer_name": f"{chinese} {number}" if number % 2 else f"{english} {number}",
            "currency": cur, "drawn": drawn, "accrued_interest": money(drawn * r.randint(0, 60) / 10_000),
            "undrawn": Decimal("0.00") if r.random() < 0.45 else self.amount(1e5, 6e7, cur),
            "undrawn_type": kind, "seniority": "SUBORDINATED" if r.random() < 0.06 else "SENIOR",
            "maturity_date": self.day(40, 3300),
            "specific_allowance": money(drawn * Decimal(str(share))),
            "general_allowance": money(drawn * r.randint(5, 90) / 10_000),
        }

    def cover_dates(self, always_ends):
        """When the cover began, when it ends, and whether the other side may end it early."""
        r = self.r
        start = self.day(-1500, -20)
        end = self.day(-10, 3600) if always_ends or r.random() < 0.8 else None
        early = self.day(20, 1500) if r.random() < 0.08 else None
        return {"start_date": start, "maturity_date": end, "early_end_date": early}

    def security(self, i):
        kind, cur = self.r.choice(["CASH", "SHARES", "HOMES", "OFFICES"]), self.r.choice(CURRENCIES)
        return {"collateral_id": f"S{i:06}", "collateral_type": kind, "currency": cur,
                "market_value": self.amount(5e5, 3e8, cur), **self.cover_dates(False)}

    def pledge(self):
        """Most collateral backs several loans, and many loans have several pieces of collateral."""
        out = []
        for s in self.collateral:
            loans = self.r.sample(self.loans, min(len(self.loans), self.r.choice([1, 1, 2, 3, 4, 6, 9])))
            for rank, x in enumerate(loans, 1):
                # Two loans may share a rank; then the lower loan number comes first.
                out.append({"collateral_id": s["collateral_id"], "loan_id": x["loan_id"], "rank": rank - (rank == 3)})
        self.r.shuffle(out)
        return out

    def guarantee(self, i):
        loan = self.loans[self.r.randrange(max(5, self.n // 6))]
        by = self.r.choice(self.strong if self.r.random() < 0.7 else self.customers)
        cur = loan["currency"] if self.r.random() < 0.7 else self.r.choice(CURRENCIES)
        return {"guarantee_id": f"G{i:06}", "loan_id": loan["loan_id"], "guarantor_id": by["customer_id"], "currency": cur,
                "amount": self.amount(3e5, 9e7, cur), **self.cover_dates(True)}

    def property(self, i):
        value = money(self.r.randint(25, 400) * 100_000)
        return {"property_id": f"P{i:06}", "value_at_start_hkd": value,
                "value_now_hkd": money(value * self.r.randint(70, 120) / 100),
                "use_value_now": self.r.random() < 0.25, "meets_requirements": self.r.random() < 0.93}

    def mortgage(self):
        r, out = self.r, []
        for p in self.properties:
            value = p["value_now_hkd"] if p["use_value_now"] else p["value_at_start_hkd"]
            for lien in range(1, r.choice([1, 1, 1, 1, 1, 2, 2, 3]) + 1):
                cur = "HKD" if r.random() < 0.9 else r.choice(["USD", "CNY", "JPY"])
                exact = cur == "HKD" and lien == 1 and r.random() < 0.12
                share = Decimal(r.choice([50, 60, 80, 90])) / 100 if exact else Decimal(r.randint(15, 95)) / 100 / lien
                drawn = money(value * share / Decimal(RATES[self.first][cur]))
                bad = r.random() < 0.03
                out.append({
                    "mortgage_id": f"M{len(out) + 1:07}", "property_id": p["property_id"], "lien": 1 if lien == 2 and r.random() < 0.2 else lien,
                    "currency": cur, "income_currency": "HKD" if r.random() < 0.95 else "USD",
                    "fx_hedged": cur != "HKD" and r.random() < 0.3, "rented_out": r.random() < 0.18,
                    "drawn": drawn, "accrued_interest": Decimal("0.00") if exact else money(drawn * r.randint(0, 40) / 10_000),
                    "undrawn": Decimal("0.00") if exact or r.random() < 0.85 else money(drawn / 5), "conversion_factor": Decimal("0.4000"),
                    "pd": Decimal(r.randint(2, 400)) / 10_000, "lgd": Decimal(r.randint(2, 35)) / 100,
                    "expected_loss_rate": Decimal(r.randint(1, 30)) / 100 if bad else Decimal("0.00"), "in_default": bad,
                    "specific_allowance": money(drawn * r.choice([10, 25]) / 100) if bad else Decimal("0.00"),
                    "general_allowance": money(drawn * r.randint(2, 40) / 10_000),
                })
        return out

    def payments(self, before):
        """How well each loan was paid back. `before` has last month's grade of each loan, once there is one."""
        r, out = self.r, []
        bad = {c["customer_id"] for c in self.customers if c["in_default"]}
        for x in self.loans:
            if x["customer_id"] in bad:
                late = r.choice([0, 0, 95, 120, 170, 200, 400])
                last = before.get(x["loan_id"]) or r.choice(["Substandard", "Substandard", "Doubtful"])
            else:
                late = r.choice([31, 45, 90]) if r.random() < 0.04 else r.choice([0, 0, 0, 0, 5, 12])
                last = before.get(x["loan_id"]) or "Pass"
            out.append({"loan_id": x["loan_id"], "last_grade": last, "days_late": late,
                        "months_on_time": 0 if late else r.randint(1, 5) if x["customer_id"] in bad else r.randint(6, 60)})
        return out

    def grade(self, x, loan):
        """The grade that the month before ends with; the next file brings it along."""
        late = x["days_late"]
        if loan["drawn"] and loan["specific_allowance"] >= loan["drawn"] * 9 / 10:
            return "Loss"
        if late > 90:
            return "Doubtful" if late > 180 else "Substandard"
        if x["last_grade"] in ("Substandard", "Doubtful", "Loss") and x["months_on_time"] < 6:
            return "Substandard"
        return "Special mention" if late > 30 else "Pass"

    # ---- the next month ----

    def next_month(self):
        r = self.r
        loans = {x["loan_id"]: x for x in self.loans}
        grades = {x["loan_id"]: self.grade(x, loans[x["loan_id"]]) for x in self.conduct}
        for c in r.sample(self.customers, 20):
            grade, pd, rating = r.choice(GRADES[3:10])
            if c["customer_type"] != "SOV":
                c.update(grade=grade, pd=Decimal(pd), rating=rating)
        gone = {x["loan_id"] for x in r.sample(self.loans, max(3, self.n // 100))}
        self.loans = [x for x in self.loans if x["loan_id"] not in gone]
        self.pledges = [x for x in self.pledges if x["loan_id"] not in gone]
        self.guarantees = [x for x in self.guarantees if x["loan_id"] not in gone]
        self.loans += [self.loan(self.n + i) for i in range(1, max(5, self.n // 60) + 1)]
        for x in self.loans:
            if r.random() < 0.6:
                x["drawn"] = money(x["drawn"] * r.randint(930, 1040) / 1000)
            x["accrued_interest"] = money(x["drawn"] * r.randint(0, 60) / 10_000)
        for x in self.collateral:
            if x["collateral_type"] != "CASH":
                x["market_value"] = money(x["market_value"] * r.randint(950, 1040) / 1000)
        for x in self.properties:
            x["value_now_hkd"] = money(x["value_now_hkd"] * r.randint(985, 1010) / 1000)
        for x in self.mortgages:
            x["drawn"] = money(x["drawn"] * Decimal("0.9965"))
        self.conduct = self.payments(grades)


# ---- the files ----

def text(v):
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def write_csv(path, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(rows[0])
        w.writerows([text(v) for v in x.values()] for x in rows)
    arrived(path)


def arrived(path):
    """An empty .done file next to a file says that it is complete."""
    Path(f"{path}.done").touch()


def write_loans(path, day, rows, wrong=()):
    """Fixed-width lines in Big5, as an old core banking system would write them: header, loans, trailer."""
    def digits(v, n):
        return str(int(v * 100)).rjust(n, "0")

    lines = [f"H{day:%Y%m%d}CORELOAN".encode()]
    for i, x in enumerate(rows):
        lines.append(b"D" + x["loan_id"].ljust(10).encode() + x["customer_id"].ljust(10).encode()
                     + x["customer_name"].encode("big5").ljust(26) + wrong.get(i, x["currency"]).encode()
                     + (digits(x["drawn"], 15) + digits(x["accrued_interest"], 13) + digits(x["undrawn"], 15)
                        + x["undrawn_type"].ljust(12) + x["seniority"].ljust(12) + f"{x['maturity_date']:%Y%m%d}"
                        + digits(x["specific_allowance"], 13) + digits(x["general_allowance"], 13)).encode())
    lines.append(f"T{len(rows):09}{digits(sum(x['drawn'] for x in rows), 17)}".encode())
    path.write_bytes(b"\r\n".join(lines) + b"\r\n")
    arrived(path)


def ledger(rows):
    total = {}
    for x in rows:
        total[x["currency"]] = total.get(x["currency"], Decimal(0)) + x["drawn"]
    return [{"account": "1300-LOANS", "currency": c, "balance": v} for c, v in sorted(total.items())]


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--loans", type=int, default=800)
    a.add_argument("--seed", type=int, default=20261030)
    a.add_argument("--out", type=Path, default=Path(__file__).resolve().parent.parent / "data")
    a = a.parse_args()
    now, later = a.out / "in", a.out / "later"
    now.mkdir(parents=True, exist_ok=True)
    later.mkdir(parents=True, exist_ok=True)
    m = Maker(a.loans, a.seed)
    for k, day in enumerate(MONTHS):
        if k:
            m.next_month()
        d = f"{day:%Y%m%d}"
        first_try = {}
        if k:
            # The story: three loans arrive with a currency that does not exist, and the ledger is wrong by a million.
            first_try = {4: "ZZZ", 17: "ZZZ", 230 % len(m.loans): "HKO"}
            write_loans(later / f"loans_{d}.dat", day, m.loans, {})
            write_csv(later / f"ledger_{d}.csv", ledger(m.loans))
        write_loans(now / f"loans_{d}.dat", day, m.loans, first_try)
        book = ledger(m.loans)
        if k:
            for x in book:
                if x["currency"] == "CNY":
                    x["balance"] += 1_000_000
        write_csv(now / f"ledger_{d}.csv", book)
        write_csv(now / f"customers_{d}.csv", m.customers)
        if not k:
            # Arrives in December: two customers were given a worse rating in October already.
            fixed = [dict(x) for x in m.customers]
            for x in [x for x in fixed if x["customer_type"] == "NON_FIN_CORP" and not x["in_default"]][:2]:
                x.update(grade="G10", pd=Decimal("0.110000"), rating="B-")
            write_csv(later / f"customers_{d}.csv", fixed)
        for name in ("collateral", "pledges", "guarantees", "properties", "mortgages", "conduct"):
            write_csv(now / f"{name}_{d}.csv", getattr(m, name))
        path = now / f"rates_{d}.json"
        path.write_bytes((json.dumps({"date": str(day), "rates": [{"currency": c, "hkd": v} for c, v in RATES[day].items()]}, indent=1) + "\n").encode())
        arrived(path)
    print(f"{len(m.loans)} loans, {len(m.customers)} customers, {len(m.mortgages)} mortgages in {now} and {later}")


if __name__ == "__main__":
    main()
