# 1a. Loans, exchange rates and the ledger

Reads the fixed-width loan file of the core system and compares it with the general ledger, currency
by currency. If they differ, nothing is published and the report stops here.

~~~~toml pipeline
id = "load_loans"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

## Sources

The format file describes the columns, the header and the trailer. One bad line rejects the file.

~~~~toml node
id = "src_loan"
type = "source.file"
uri = "data/in/loans_${param.biz_date}.dat"
format_file = "formats/loans.format.md"
~~~~

~~~~toml node
id = "src_ledger"
type = "source.file"
uri = "data/in/ledger_${param.biz_date}.csv"

[schema]
account = "string!"
currency = "string!"
balance = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "src_rate"
type = "source.file"
uri = "data/in/rates_${param.biz_date}.json"
rows = "rates"

[columns]
currency = "string!"
hkd = "decimal(18, 8)!"  # Hong Kong dollars for one unit
~~~~

## Datasets for the next steps

~~~~toml node
id = "snk_rate"
type = "sink.file"
input = "src_rate"
dataset = "risk.rate"
~~~~

~~~~toml node
id = "snk_loan"
type = "sink.file"
input = "src_loan.loan"
dataset = "risk.loan"
~~~~

## Loans against the ledger

~~~~toml node
id = "tr_loan_total"
type = "transform.aggregate"
input = "src_loan.loan"
group_by = ["currency"]

[results]
loans = "count(*)"
loan_total = "sum(drawn)"
~~~~

~~~~toml node
id = "tr_ledger_check"
type = "transform.sql"
sql = '''
  SELECT
    COALESCE(g.currency, l.currency) AS currency,
    COALESCE(l.loans, 0) AS loans,
    CAST(COALESCE(l.loan_total, 0) AS decimal(18, 2)) AS loan_file,
    CAST(COALESCE(g.balance, 0) AS decimal(18, 2)) AS ledger,
    CAST(COALESCE(l.loan_total, 0) - COALESCE(g.balance, 0) AS decimal(18, 2)) AS difference
  FROM ledger g
  FULL JOIN loan l ON g.currency = l.currency
'''

[inputs]
ledger = "src_ledger"
loan = "tr_loan_total"
~~~~

~~~~toml node
id = "snk_ledger_check"
type = "sink.file"
input = "tr_ledger_check"
dataset = "risk.ledger_check"
~~~~

~~~~toml test
id = "loans_equal_ledger"
type = "contract"
assert = "src_ledger.GROUP_BY(currency).SUM(balance) == snk_loan.GROUP_BY(currency).SUM(drawn)"
~~~~

## Test

A currency that only the ledger has must show up too.

~~~~toml test
id = "one_side_only"
target = "tr_ledger_check"
~~~~

#### Input: `one_side_only.ledger`

| account | currency | balance |
| :--- | :--- | ---: |
| 1300-LOANS | HKD | 100.00 |
| 1300-LOANS | USD | 7.00 |

#### Input: `one_side_only.loan`

| currency | loans | loan_total |
| :--- | ---: | ---: |
| HKD | 2 | 90.00 |

#### Expect: `one_side_only.out`

| currency | loans | loan_file | ledger | difference |
| :--- | ---: | ---: | ---: | ---: |
| HKD | 2 | 90.00 | 100.00 | -10.00 |
| USD | 0 | 0.00 | 7.00 | -7.00 |
