# 2a. What each company loan is worth, and how risky its customer is

Turns every loan into Hong Kong dollars, adds the part that may still be drawn, and works out the
capital a customer needs for each dollar that would be lost.

~~~~toml pipeline
id = "rwa_1_exposure"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
pd_floor = { type = "decimal(9, 6)", default = "0.000500" }  # Lowest chance of default
sme_sales_limit = { type = "decimal(18, 2)", default = "500000000.00" }  # Largest yearly sales of a small or medium company
~~~~

## The formula

The formula of Basel III for companies, banks and governments, with a maturity of 2.5 years. `sales_m`
is the yearly sales in millions for a small or medium company, and empty for all others.

~~~~toml fn
name = "correlation"
params = [
  { name = "pd", type = "decimal(9, 6)" },
  { name = "sales_m", type = "decimal(18, 8)" },
  { name = "large_financial", type = "boolean" },
]
returns = "decimal(20, 16)"
body = '''
  (0.24 - 0.12 * (1 - EXP(-50 * TO_FLOAT(pd))) / (1 - EXP(-50))
    - CASE WHEN sales_m IS NULL THEN 0 ELSE 0.04 * (1 - (LEAST(GREATEST(TO_FLOAT(sales_m), 50), 500) - 50) / 450) END)
  * CASE WHEN large_financial THEN 1.25 ELSE 1 END
'''
~~~~

~~~~toml fn
name = "capital_per_loss"
params = [
  { name = "pd", type = "decimal(9, 6)" },
  { name = "corr", type = "decimal(20, 16)" },
]
returns = "decimal(20, 16)"
body = '''
  CASE WHEN pd <= 0 OR pd >= 1 THEN 0
    ELSE (NORM_CDF((NORM_INV(TO_FLOAT(pd)) + SQRT(TO_FLOAT(corr)) * NORM_INV(0.999)) / SQRT(1 - TO_FLOAT(corr))) - TO_FLOAT(pd))
      / (1 - 1.5 * POWER(0.11852 - 0.05478 * LN(TO_FLOAT(pd)), 2))
  END
'''
~~~~

## Sources

~~~~toml node
id = "src_customer"
type = "source.file"
dataset = "risk.customer"
~~~~

~~~~toml node
id = "src_loan"
type = "source.file"
dataset = "risk.loan"
~~~~

~~~~toml node
id = "src_rate"
type = "source.file"
dataset = "risk.rate"
~~~~

~~~~toml node
id = "src_loss"
type = "source.file"
uri = "rules/unsecured_loss.csv"

[schema]
customer_type = "string!"
seniority = "string!"
lgd_unsecured = "decimal(9, 6)!"
~~~~

~~~~toml node
id = "src_conversion"
type = "source.file"
uri = "rules/conversion_factors.csv"

[schema]
undrawn_type = "string!"
conversion_factor = "decimal(9, 4)!"
~~~~

~~~~toml node
id = "src_weight"
type = "source.file"
uri = "rules/risk_weights.csv"

[schema]
weight_class = "string!"
rating = "string!"
risk_weight = "decimal(9, 4)!"
~~~~

~~~~toml node
id = "src_band"
type = "source.file"
uri = "rules/pd_bands.csv"

[schema]
pd_from = "decimal(9, 6)!"
pd_to = "decimal(9, 6)!"
pd_band = "string!"
~~~~

## Customers

The first rule that fits decides the class. Only governments may have a chance of default below the floor.

~~~~toml node
id = "tr_class"
type = "transform.map"
input = "src_customer"

[stage_vars]
is_sme = "customer_type = 'NON_FIN_CORP' AND COALESCE(annual_sales_hkd, 0) > 0 AND annual_sales_hkd <= $sme_sales_limit"
pd_used = "CASE WHEN in_default THEN 1 WHEN customer_type = 'SOV' THEN pd ELSE GREATEST(pd, $pd_floor) END"

[outputs.main]
otherwise = true
~~~~

#### Mapping: `tr_class.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `customer_id` | `string` | `customer_id` | |
| `customer_type` | `string` | `customer_type` | |
| `asset_class` | `string` | `CASE WHEN in_default THEN 'In default' WHEN customer_type = 'SOV' THEN 'Government' WHEN customer_type = 'BANK' THEN 'Bank' WHEN is_sme THEN 'Small or medium company' ELSE 'Large company' END` | |
| `weight_class` | `string` | `CASE WHEN customer_type IN ('SOV', 'BANK') THEN customer_type WHEN is_sme AND NOT in_default THEN 'SME' ELSE 'CORP' END` | Row of `rules/risk_weights.csv` |
| `rating` | `string` | `COALESCE(NULLIF(rating, ''), 'NR')` | NR: not rated |
| `pd` | `decimal(9, 6)` | `pd_used` | Chance of default, after the floor |
| `in_default` | `boolean` | `in_default` | |
| `large_financial` | `boolean` | `large_financial` | |
| `sales_m` | `decimal(18, 8)?` | `CASE WHEN is_sme AND NOT in_default THEN CAST(annual_sales_hkd AS decimal(24, 8)) / 1000000 END` | In millions. A division keeps four more digits than the first number has, so it gets enough of them first |
| `senior` | `string` | `'SENIOR'` | A guarantor always counts as a senior debtor |

~~~~toml node
id = "lk_customer"
type = "transform.lookup"
main = "tr_class.main"
ref = "src_weight"
keys = ["weight_class", "rating"]
select = ["risk_weight"]
on_miss = "fail_job"

[[more]]
ref = "src_loss"
keys = ["customer_type", "senior = seniority"]
select = ["lgd_unsecured"]
on_miss = "fail_job"

[[more]]
ref = "src_band"
keys = []
select = ["pd_band"]
on_miss = "fail_job"

[more.range]
value = "pd"
from = "pd_from"
to = "pd_to"
~~~~

~~~~toml node
id = "tr_customer"
type = "transform.map"
input = "lk_customer"

[stage_vars]
capital = "capital_per_loss(pd, correlation(pd, sales_m, large_financial))"

[outputs.main]
otherwise = true
~~~~

#### Mapping: `tr_customer.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `customer_id` | `string` | `customer_id` | |
| `customer_type` | `string` | `customer_type` | |
| `asset_class` | `string` | `asset_class` | |
| `pd` | `decimal(9, 6)` | `pd` | |
| `pd_band` | `string` | `pd_band` | |
| `in_default` | `boolean` | `in_default` | |
| `capital_per_loss` | `decimal(20, 16)` | `capital` | Capital for one dollar of loss |
| `lgd_senior` | `decimal(9, 6)` | `lgd_unsecured` | Share lost on a senior debt without security |
| `weight_as_guarantor` | `decimal(20, 14)` | `TO_FLOAT(capital) * 12.5 * lgd_unsecured` | |
| `standard_weight` | `decimal(9, 4)` | `risk_weight` | |

~~~~toml node
id = "snk_customer"
type = "sink.file"
input = "tr_customer.main"
dataset = "risk.customer_risk"
~~~~

## Loans

~~~~toml node
id = "lk_loan"
type = "transform.lookup"
main = "src_loan"
ref = "src_rate"
keys = ["currency"]
select = ["hkd"]
on_miss = "fail_job"

[[more]]
ref = "src_conversion"
keys = ["undrawn_type"]
select = ["conversion_factor"]
on_miss = "fail_job"

[[more]]
ref = "tr_customer.main"
keys = ["customer_id"]
select = ["customer_type", "asset_class", "pd", "pd_band", "in_default", "capital_per_loss", "standard_weight"]
on_miss = "fail_job"

[[more]]
ref = "src_loss"
keys = ["customer_type", "seniority"]
select = ["lgd_unsecured"]
on_miss = "fail_job"
~~~~

Each amount is turned into Hong Kong dollars and rounded to the cent first, and added up after that. A
loan in default weighs 150%, or 100% once a fifth of it has been set aside.

~~~~toml node
id = "tr_loan"
type = "transform.map"
input = "lk_loan"

[stage_vars]
owed = "ROUND_HALF_UP(drawn * hkd, 2) + ROUND_HALF_UP(accrued_interest * hkd, 2)"
exposure = "owed + ROUND_HALF_UP(ROUND_HALF_UP(undrawn * hkd, 2) * conversion_factor, 2)"
specific = "ROUND_HALF_UP(specific_allowance * hkd, 2)"
weight = "CASE WHEN NOT in_default THEN standard_weight WHEN owed > 0 AND specific >= 0.2 * owed THEN 1 ELSE 1.5 END"

[outputs.main]
otherwise = true
~~~~

#### Mapping: `tr_loan.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `loan_id` | `string` | `loan_id` | |
| `customer_id` | `string` | `customer_id` | |
| `currency` | `string` | `currency` | |
| `maturity_date` | `date` | `maturity_date` | |
| `asset_class` | `string` | `asset_class` | |
| `pd` | `decimal(9, 6)` | `pd` | |
| `pd_band` | `string` | `pd_band` | |
| `in_default` | `boolean` | `in_default` | |
| `capital_per_loss` | `decimal(20, 16)` | `capital_per_loss` | |
| `lgd_unsecured` | `decimal(9, 6)` | `lgd_unsecured` | |
| `exposure` | `decimal(18, 2)` | `exposure` | Amount at risk, in Hong Kong dollars |
| `allowance` | `decimal(18, 2)` | `specific + ROUND_HALF_UP(general_allowance * hkd, 2)` | |
| `standard_weight` | `decimal(9, 4)` | `weight` | Risk weight of the standardised approach |
| `standard_rwa` | `decimal(24, 6)` | `weight * exposure` | |

~~~~toml node
id = "snk_loan"
type = "sink.file"
input = "tr_loan.main"
dataset = "risk.loan_exposure"
~~~~

~~~~toml test
id = "no_loan_lost"
type = "contract"
assert = "src_loan.COUNT() == snk_loan.COUNT()"
~~~~

## Tests

~~~~toml test
id = "classes"
target = "tr_class"
~~~~

#### Input: `classes.main`

| customer_id | customer_type | large_financial | annual_sales_hkd | pd | rating | in_default |
| :--- | :--- | :--- | ---: | ---: | :--- | :--- |
| government | SOV | false | NULL | 0.000000 | AAA | false |
| at_limit | NON_FIN_CORP | false | 500000000.00 | 0.000100 | NULL | false |
| above_limit | NON_FIN_CORP | false | 500000000.01 | 0.010000 | BBB | false |
| to_the_cent | NON_FIN_CORP | false | 60000000.01 | 0.010000 | BBB | false |
| no_sales | NON_FIN_CORP | false | 0.00 | 0.010000 | BBB | false |
| defaulted | NON_FIN_CORP | false | 90000000.00 | 0.020000 | CCC | true |

#### Expect: `classes.main`

| customer_id | customer_type | asset_class | weight_class | rating | pd | in_default | large_financial | sales_m | senior |
| :--- | :--- | :--- | :--- | :--- | ---: | :--- | :--- | ---: | :--- |
| government | SOV | Government | SOV | AAA | 0.000000 | false | false | NULL | SENIOR |
| at_limit | NON_FIN_CORP | Small or medium company | SME | NR | 0.000500 | false | false | 500.00000000 | SENIOR |
| above_limit | NON_FIN_CORP | Large company | CORP | BBB | 0.010000 | false | false | NULL | SENIOR |
| to_the_cent | NON_FIN_CORP | Small or medium company | SME | BBB | 0.010000 | false | false | 60.00000001 | SENIOR |
| no_sales | NON_FIN_CORP | Large company | CORP | BBB | 0.010000 | false | false | NULL | SENIOR |
| defaulted | NON_FIN_CORP | In default | CORP | CCC | 1.000000 | true | false | NULL | SENIOR |

~~~~toml test
id = "amounts"
target = "tr_loan"
match_mode = "subset"
~~~~

#### Input: `amounts.main`

| loan_id | customer_id | currency | maturity_date | asset_class | pd | pd_band | in_default | capital_per_loss | lgd_unsecured | drawn | accrued_interest | undrawn | specific_allowance | general_allowance | hkd | conversion_factor | standard_weight |
| :--- | :--- | :--- | :--- | :--- | ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| usd | C1 | USD | 2030-01-01 | Large company | 0.010000 | 0.75-2.50% | false | 0.1000000000000000 | 0.400000 | 100.00 | 1.00 | 50.00 | 0.00 | 0.50 | 7.80000000 | 0.4000 | 0.8500 |
| little_set_aside | C2 | HKD | 2030-01-01 | In default | 1.000000 | In default | true | 0.0000000000000000 | 0.400000 | 100.00 | 0.00 | 0.00 | 19.99 | 0.00 | 1.00000000 | 0.1000 | 1.0000 |
| enough_set_aside | C2 | HKD | 2030-01-01 | In default | 1.000000 | In default | true | 0.0000000000000000 | 0.400000 | 100.00 | 0.00 | 0.00 | 20.00 | 0.00 | 1.00000000 | 0.1000 | 1.0000 |

#### Expect: `amounts.main`

| loan_id | exposure | allowance | standard_weight | standard_rwa |
| :--- | ---: | ---: | ---: | ---: |
| usd | 943.80 | 3.90 | 0.8500 | 802.230000 |
| little_set_aside | 100.00 | 19.99 | 1.5000 | 150.000000 |
| enough_set_aside | 100.00 | 20.00 | 1.0000 | 100.000000 |
