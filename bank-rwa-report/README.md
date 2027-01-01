# A simulated bank's RWA report

Banks must hold capital against the risk in their loans. This example works out the risk side for a simulated
bank: it checks the loan files, grades each loan, applies the collateral, and calculates risk-weighted assets
(RWA). That is the credit-risk part of the capital ratio. **It does not calculate the capital ratio (CAR) itself**:
there is no capital base, no market risk and no operational risk in it, and it does not fill in the return MA(BS)3.

The files of an example bank, as at the last business day of a month, go in,
and the credit-risk figures of a regulatory report come out in Excel. On the way a file arrives with bad
rows, the ledger does not agree, and a correction for the month before turns up late.

It **simulates** how a bank in Hong Kong gets from its loan data to the credit-risk figures of a regulatory report:
risk-weighted amounts by internal ratings and by the standardised approach, the output floor, expected loss against
provisions, and the five grades of loans. It is based on the Banking (Capital) Rules (Cap. 155L), the return MA(BS)3 and
the loan classification guideline of the HKMA. [REGULATIONS.md](../REGULATIONS.md) names the rule behind each part and
lists what is simplified, different or missing.

All data is generated. This is not a reporting tool, and its output must not be used for real reporting. It is not
regulatory advice, and it is not endorsed by or connected with the HKMA or any bank.

```mermaid
flowchart LR
    A["Loans<br/>fixed-width, Big5"] --> L[load_loans]
    G["Ledger, rates"] --> L
    C["Customers"] --> S["load_customers<br/>keeps history"]
    O["Collateral, guarantees,<br/>mortgages"] --> P[load_security]
    L --> E[rwa_1_exposure]
    S --> E
    L --> K["grade_loans<br/>state machine"]
    E --> W["rwa_2_protection<br/>waterfall"]
    P --> W
    W --> R[rwa_3_loans]
    P --> M[rwa_4_mortgages]
    R --> X["rwa_5_report<br/>Excel, six sheets"]
    M --> X
    K --> X
```

## Run it

You need ClearPipe ETL 0.1.0 or newer, with `clearpipe` in the `PATH`. Open a terminal in this folder. Each run takes about a second. On Windows use PowerShell, and `python` where this
page says `python3`.

**1. October goes well.**

```bash
clearpipe schedule start rwa_report --date 2026-10-30
```

Open `data/out/credit_risk_20261030.xlsx`.

**2. November stops.** Three loans have a currency that does not exist. The message names the rows, no
loan is loaded, and the report for October is still there.

```bash
clearpipe schedule start rwa_report --date 2026-11-30
```

**3. The corrected loan file arrives, and the ledger does not agree.** Only the step that failed runs
again. This time the yuan loans and the ledger are one million apart, and again nothing is published.

```bash
cp data/later/loans_20261130.dat data/in/
clearpipe schedule resume rwa_report --date 2026-11-30
```

**4. The corrected ledger arrives.** The rest of the report runs.

```bash
cp data/later/ledger_20261130.csv data/in/
clearpipe schedule resume rwa_report --date 2026-11-30
```

**5. A correction for October turns up in December.** Two customers were a worse risk than the first
file said. October is worked out again, and the history of these customers has the right dates.

```bash
cp data/later/customers_20261030.csv data/in/
clearpipe schedule start rwa_report --date 2026-10-30 --redo
clearpipe query -t history=data/history/customer "SELECT customer_id, grade, valid_from, valid_to FROM history WHERE customer_id IN ('C000001', 'C000002') ORDER BY 1, 3"
```

### The same in the browser

```bash
clearpipe ui
```

Choose **Monitor**, then **rwa_report**, and pick the month with the arrows. **Start**, **Resume** and **Run this day
again** do what the commands above do. A job that stops turns red; the message is on the right. Copy the corrected
files into `data/in` as above.

## Look inside

- **Follow a figure to its loans.** One line of the sheet *Internal ratings*, loan by loan:

  ```bash
  clearpipe query "SELECT loan_id, part, round(exposure, 2) AS exposure, round(rwa, 2) AS rwa FROM risk.loan_part WHERE _biz_date = '2026-10-30' AND asset_class = 'Bank' AND pd_band = '0.50-0.75%' ORDER BY rwa DESC"
  ```

- **See where every column comes from.** `clearpipe dictionary` writes `data_dictionary.md` and `data_dictionary.xlsx`.
- **Ask for one loan.** The rules for the five grades are written once, for the report and for other systems:

  ```bash
  clearpipe service call grade_loan data/api/loan.json
  ```

- **Names stay hidden.** The names in the loan file are marked as personal data, so a query shows codes. Half
  of them are in Chinese, in the old Big5 encoding. 例子 means "example".

## Are the figures right?

`tools/check_results.py` works out the whole month again in plain Python, without ClearPipe, and compares
every loan and every total. Amounts of money must be equal to the cent or better.

```bash
python3 tools/check_results.py 2026-10-30
```

`tools/play.py` runs everything on this page in a copy of the folder and checks the result after each step.
`tools/make_data.py --loans 200000` makes a larger bank.
