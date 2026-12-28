# 2c. Capital for company loans

Splits every loan into the parts that guarantors stand for and the part that is left with the
customer. Each part uses the risk of whoever would have to pay.

~~~~toml pipeline
id = "rwa_3_loans"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

## Sources

~~~~toml node
id = "src_loan"
type = "source.file"
dataset = "risk.loan_exposure"
~~~~

~~~~toml node
id = "src_customer"
type = "source.file"
dataset = "risk.customer_risk"
~~~~

~~~~toml node
id = "src_collateral_use"
type = "source.file"
dataset = "risk.collateral_use"
~~~~

~~~~toml node
id = "src_guarantee_use"
type = "source.file"
dataset = "risk.guarantee_use"
~~~~

## The guaranteed parts

~~~~toml node
id = "lk_guarantor"
type = "transform.lookup"
main = "src_guarantee_use"
ref = "src_customer"
keys = ["guarantor_id = customer_id"]
select = ["asset_class", "pd", "pd_band", "capital_per_loss", "lgd_senior"]
on_miss = "fail_job"
~~~~

~~~~toml node
id = "tr_guaranteed"
type = "transform.map"
input = "lk_guarantor"

[outputs.part]
when = "covered > 0"

[outputs.nothing]
otherwise = true
~~~~

#### Mapping: `tr_guaranteed.part`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `loan_id` | `string` | `loan_id` | |
| `part` | `string` | `guarantee_id` | |
| `debtor_id` | `string` | `guarantor_id` | Who has to pay |
| `asset_class` | `string` | `asset_class` | |
| `pd` | `decimal(9, 6)` | `pd` | |
| `pd_band` | `string` | `pd_band` | |
| `capital_per_loss` | `decimal(20, 16)` | `capital_per_loss` | |
| `exposure` | `decimal(18, 6)` | `covered` | |
| `loss_if_default` | `decimal(24, 12)` | `covered * lgd_senior` | |

#### Mapping: `tr_guaranteed.nothing`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `guarantee_id` | `string` | `guarantee_id` | |

## The customer's own part

~~~~toml node
id = "tr_own"
type = "transform.sql"
sql = '''
  SELECT
    l.loan_id,
    'Own' AS part,
    l.customer_id AS debtor_id,
    l.asset_class,
    l.pd,
    l.pd_band,
    l.capital_per_loss,
    CAST(l.exposure - COALESCE(g.covered, 0) AS decimal(18, 6)) AS exposure,
    CAST((l.exposure - COALESCE(c.covered, 0) - COALESCE(g.covered, 0)) * l.lgd_unsecured + COALESCE(c.loss, 0) AS decimal(24, 12)) AS loss_if_default
  FROM loan l
  LEFT JOIN (SELECT loan_id, SUM(covered) AS covered, SUM(covered * lgd_secured) AS loss FROM collateral GROUP BY loan_id) c ON c.loan_id = l.loan_id
  LEFT JOIN (SELECT loan_id, SUM(covered) AS covered FROM guarantee GROUP BY loan_id) g ON g.loan_id = l.loan_id
  WHERE l.exposure > COALESCE(g.covered, 0)
'''

[inputs]
loan = "src_loan"
collateral = "src_collateral_use"
guarantee = "src_guarantee_use"
~~~~

## Both together

~~~~toml node
id = "un_part"
type = "transform.union"
inputs = ["tr_own", "tr_guaranteed.part"]
mode = "all"
~~~~

~~~~toml node
id = "tr_part"
type = "transform.map"
input = "un_part"

[outputs.main]
otherwise = true
~~~~

#### Mapping: `tr_part.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `loan_id` | `string` | `loan_id` | |
| `part` | `string` | `part` | `Own`, or the guarantee |
| `debtor_id` | `string` | `debtor_id` | |
| `asset_class` | `string` | `asset_class` | |
| `pd` | `decimal(9, 6)` | `pd` | |
| `pd_band` | `string` | `pd_band` | |
| `exposure` | `decimal(18, 6)` | `exposure` | |
| `loss_if_default` | `decimal(24, 12)` | `loss_if_default` | |
| `expected_loss` | `decimal(24, 10)` | `TO_FLOAT(loss_if_default) * pd` | |
| `rwa` | `decimal(24, 10)` | `TO_FLOAT(loss_if_default) * capital_per_loss * 12.5` | Risk-weighted amount |

~~~~toml node
id = "snk_part"
type = "sink.file"
input = "tr_part.main"
dataset = "risk.loan_part"
~~~~

~~~~toml test
id = "parts_make_the_loan"
type = "contract"
assert = "src_loan.GROUP_BY(loan_id).SUM(exposure) == snk_part.GROUP_BY(loan_id).SUM(exposure)"
~~~~

## Test

A loan of 1,000: 400 is backed by a building, a bank stands for 100, and 500 is open.
Own part: 500 x 40% + 400 x 20% = 280 would be lost. Bank part: 100 x 45% = 45.

~~~~toml test
id = "one_loan"
type = "flow"

[params]
biz_date = "2026-10-30"
~~~~

#### Input: `one_loan.src_loan`

| loan_id | customer_id | currency | maturity_date | asset_class | pd | pd_band | in_default | capital_per_loss | lgd_unsecured | exposure | allowance | standard_weight | standard_rwa |
| :--- | :--- | :--- | :--- | :--- | ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| L1 | C1 | HKD | 2030-01-01 | Large company | 0.010000 | 0.75-2.50% | false | 0.2000000000000000 | 0.400000 | 1000.00 | 0.00 | 1.0000 | 1000.000000 |

#### Input: `one_loan.src_customer`

| customer_id | customer_type | asset_class | pd | pd_band | in_default | capital_per_loss | lgd_senior | weight_as_guarantor | standard_weight |
| :--- | :--- | :--- | ---: | :--- | :--- | ---: | ---: | ---: | ---: |
| B1 | BANK | Bank | 0.001000 | 0.00-0.15% | false | 0.0800000000000000 | 0.450000 | 0.45000000000000 | 0.2000 |

#### Input: `one_loan.src_collateral_use`

| collateral_id | loan_id | rank | usable_share | lgd_secured | covered | value_used |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| S1 | L1 | 1 | 1.0000000000 | 0.200000 | 400.000000 | 400.000000 |

#### Input: `one_loan.src_guarantee_use`

| guarantee_id | loan_id | guarantor_id | usable_share | helps | covered |
| :--- | :--- | :--- | ---: | :--- | ---: |
| G1 | L1 | B1 | 1.0000000000 | true | 100.000000 |

#### Expect: `one_loan.snk_part`

| loan_id | part | debtor_id | asset_class | pd | pd_band | exposure | loss_if_default | expected_loss | rwa |
| :--- | :--- | :--- | :--- | ---: | :--- | ---: | ---: | ---: | ---: |
| L1 | Own | C1 | Large company | 0.010000 | 0.75-2.50% | 900.000000 | 280.000000000000 | 2.8000000000 | 700.0000000000 |
| L1 | G1 | B1 | Bank | 0.001000 | 0.00-0.15% | 100.000000 | 45.000000000000 | 0.0450000000 | 45.0000000000 |
