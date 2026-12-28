# 3. The report

Adds up both books and writes one Excel file with six sheets.

~~~~toml pipeline
id = "rwa_5_report"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
output_floor = { type = "decimal(9, 6)", default = "0.725000" }  # Least share of the standardised result
~~~~

## Sources

~~~~toml node
id = "src_part"
type = "source.file"
dataset = "risk.loan_part"
~~~~

~~~~toml node
id = "src_loan"
type = "source.file"
dataset = "risk.loan_exposure"
~~~~

~~~~toml node
id = "src_mortgage"
type = "source.file"
dataset = "risk.mortgage_result"
~~~~

~~~~toml node
id = "src_grade"
type = "source.file"
dataset = "risk.loan_grade"
~~~~

~~~~toml node
id = "src_ledger_check"
type = "source.file"
dataset = "risk.ledger_check"
~~~~

~~~~toml node
id = "src_about"
type = "source.file"
uri = "rules/about_the_report.csv"

[schema]
topic = "string!"
text = "string!"
~~~~

## Sheet "Internal ratings": by who has to pay and how risky they are

~~~~toml node
id = "tr_internal"
type = "transform.sql"
sql = '''
  SELECT asset_class, pd_band,
    SUM(exposure) AS exposure,
    SUM(exposure * pd) AS pd_exposure,
    SUM(loss_if_default) AS loss_if_default,
    SUM(expected_loss) AS expected_loss,
    SUM(rwa) AS rwa
  FROM (
    SELECT asset_class, pd_band, pd, exposure, loss_if_default, expected_loss, rwa FROM part
    UNION ALL
    SELECT asset_class, pd_band, pd, exposure, loss_if_default, expected_loss, rwa FROM mortgage
  )
  GROUP BY asset_class, pd_band
'''

[inputs]
part = "src_part"
mortgage = "src_mortgage"
~~~~

Excel keeps 15 digits, so averages are rounded to eight places here.

~~~~toml node
id = "tr_internal_sheet"
type = "transform.sql"
sql = '''
  SELECT asset_class, pd_band,
    CAST(ROUND_HALF_UP(exposure, 2) AS decimal(18, 2)) AS exposure,
    CAST(ROUND_HALF_UP(TO_FLOAT(pd_exposure) / exposure, 8) AS decimal(9, 8)) AS average_pd,
    CAST(ROUND_HALF_UP(TO_FLOAT(loss_if_default) / exposure, 8) AS decimal(9, 8)) AS average_lgd,
    CAST(ROUND_HALF_UP(expected_loss, 2) AS decimal(18, 2)) AS expected_loss,
    CAST(ROUND_HALF_UP(rwa, 2) AS decimal(18, 2)) AS rwa
  FROM internal
  WHERE exposure > 0
  ORDER BY asset_class, average_pd
'''

[inputs]
internal = "tr_internal"
~~~~

## Sheet "Standardised": by risk weight

~~~~toml node
id = "tr_standard"
type = "transform.sql"
sql = '''
  SELECT asset_class, standard_weight AS risk_weight,
    CAST(SUM(exposure) AS decimal(18, 2)) AS exposure,
    CAST(ROUND_HALF_UP(SUM(standard_rwa), 2) AS decimal(18, 2)) AS rwa
  FROM (
    SELECT asset_class, standard_weight, exposure, standard_rwa FROM loan
    UNION ALL
    SELECT asset_class, standard_weight, exposure, standard_rwa FROM mortgage
  )
  GROUP BY asset_class, standard_weight
  ORDER BY asset_class, risk_weight
'''

[inputs]
loan = "src_loan"
mortgage = "src_mortgage"
~~~~

## Sheet "Summary"

The result of the bank's own model may not be lower than 72.5% of the standardised result. What the bank
expects to lose is compared with what it has set aside.

~~~~toml node
id = "tr_total"
type = "transform.sql"
sql = '''
  SELECT i.rwa AS internal, s.rwa AS standard, s.rwa * $output_floor AS least, i.expected_loss, s.allowance
  FROM (SELECT SUM(rwa) AS rwa, SUM(expected_loss) AS expected_loss FROM internal) i
  CROSS JOIN (
    SELECT SUM(standard_rwa) AS rwa, SUM(allowance) AS allowance
    FROM (SELECT standard_rwa, allowance FROM loan UNION ALL SELECT standard_rwa, allowance FROM mortgage)
  ) s
'''

[inputs]
internal = "tr_internal"
loan = "src_loan"
mortgage = "src_mortgage"
~~~~

~~~~toml node
id = "tr_summary"
type = "transform.sql"
sql = '''
  SELECT line, item, CAST(ROUND_HALF_UP(hkd, 2) AS decimal(18, 2)) AS hkd
  FROM (
    SELECT 1 AS line, 'Risk-weighted amount, internal ratings' AS item, internal AS hkd FROM total
    UNION ALL SELECT 2, 'Risk-weighted amount, standardised', standard FROM total
    UNION ALL SELECT 3, 'Least allowed, a share of line 2', least FROM total
    UNION ALL SELECT 4, 'Added to reach the least allowed', GREATEST(least - internal, 0) FROM total
    UNION ALL SELECT 5, 'Risk-weighted amount after the floor', GREATEST(least, internal) FROM total
    UNION ALL SELECT 6, 'Expected loss', expected_loss FROM total
    UNION ALL SELECT 7, 'Set aside for losses', allowance FROM total
    UNION ALL SELECT 8, 'Set aside too little', GREATEST(expected_loss - allowance, 0) FROM total
    UNION ALL SELECT 9, 'Set aside more than expected', GREATEST(allowance - expected_loss, 0) FROM total
  )
  ORDER BY line
'''

[inputs]
total = "tr_total"
~~~~

## Sheet "Loan grades"

~~~~toml node
id = "tr_grade_sheet"
type = "transform.sql"
sql = '''
  SELECT g.grade, COUNT(*) AS loans, CAST(SUM(l.exposure) AS decimal(18, 2)) AS exposure, CAST(SUM(l.allowance) AS decimal(18, 2)) AS set_aside
  FROM grade g JOIN loan l ON l.loan_id = g.loan_id
  GROUP BY g.grade
  ORDER BY CASE g.grade WHEN 'Pass' THEN 1 WHEN 'Special mention' THEN 2 WHEN 'Substandard' THEN 3 WHEN 'Doubtful' THEN 4 ELSE 5 END
'''

[inputs]
grade = "src_grade"
loan = "src_loan"
~~~~

## The Excel file

~~~~toml node
id = "tr_ledger_sheet"
type = "transform.sql"
sql = "SELECT * FROM ledger ORDER BY currency"

[inputs]
ledger = "src_ledger_check"
~~~~

~~~~toml node
id = "snk_report"
type = "sink.file"
input = "tr_summary"
uri = "data/out/credit_risk_${param.biz_date}.xlsx"
sheet = "Summary"

[more_sheets]
"Internal ratings" = "tr_internal_sheet"
"Standardised" = "tr_standard"
"Loan grades" = "tr_grade_sheet"
"Loans and ledger" = "tr_ledger_sheet"
"About" = "src_about"
~~~~

Both ways of adding up must cover the same exposure, or the report is not written.

~~~~toml node
id = "tr_exposure_check"
type = "transform.sql"
sql = '''
  SELECT 'HKD' AS currency, CAST(SUM(exposure) AS decimal(24, 6)) AS exposure FROM internal
'''

[inputs]
internal = "tr_internal"
~~~~

~~~~toml node
id = "tr_exposure_all"
type = "transform.sql"
sql = '''
  SELECT 'HKD' AS currency, CAST(SUM(exposure) AS decimal(24, 6)) AS exposure FROM standard
'''

[inputs]
standard = "tr_standard"
~~~~

~~~~toml test
id = "same_exposure_both_ways"
type = "contract"
assert = "tr_exposure_check.GROUP_BY(currency).SUM(exposure) == tr_exposure_all.GROUP_BY(currency).SUM(exposure)"
~~~~

## Test

Line 3 is 72.5% of 2,000, more than line 1, so 450 is added.

~~~~toml test
id = "floor_applies"
target = "tr_summary"
~~~~

#### Input: `floor_applies.total`

| internal | standard | least | expected_loss | allowance |
| ---: | ---: | ---: | ---: | ---: |
| 1000.00 | 2000.00 | 1450.00 | 30.00 | 20.00 |

#### Expect: `floor_applies.out`

| line | item | hkd |
| ---: | :--- | ---: |
| 1 | Risk-weighted amount, internal ratings | 1000.00 |
| 2 | Risk-weighted amount, standardised | 2000.00 |
| 3 | Least allowed, a share of line 2 | 1450.00 |
| 4 | Added to reach the least allowed | 450.00 |
| 5 | Risk-weighted amount after the floor | 1450.00 |
| 6 | Expected loss | 30.00 |
| 7 | Set aside for losses | 20.00 |
| 8 | Set aside too little | 10.00 |
| 9 | Set aside more than expected | 0.00 |
