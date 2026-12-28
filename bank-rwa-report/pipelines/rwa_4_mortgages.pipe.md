# 2d. Capital for home loans

Home loans have their own formula. The standardised weight depends on how much is owed on the home
compared with its value, and that counts every loan that is paid back before this one.

~~~~toml pipeline
id = "rwa_4_mortgages"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
pd_floor = { type = "decimal(9, 6)", default = "0.000500" }   # Lowest chance of default
lgd_floor = { type = "decimal(9, 6)", default = "0.050000" }  # Lowest share lost
~~~~

## Sources

~~~~toml node
id = "src_mortgage"
type = "source.file"
dataset = "risk.mortgage"
~~~~

~~~~toml node
id = "src_property"
type = "source.file"
dataset = "risk.property"
~~~~

~~~~toml node
id = "src_rate"
type = "source.file"
dataset = "risk.rate"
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

~~~~toml node
id = "src_weight"
type = "source.file"
uri = "rules/mortgage_weights.csv"

[schema]
rented_out = "boolean!"
ltv_over = "decimal(16, 4)!"
ltv_up_to = "decimal(16, 4)!"
risk_weight = "decimal(9, 4)!"
~~~~

## Amounts in Hong Kong dollars

~~~~toml node
id = "lk_mortgage"
type = "transform.lookup"
main = "src_mortgage"
ref = "src_rate"
keys = ["currency"]
select = ["hkd"]
on_miss = "fail_job"

[[more]]
ref = "src_property"
keys = ["property_id"]
select = ["value_at_start_hkd", "value_now_hkd", "use_value_now", "meets_requirements"]
on_miss = "fail_job"
~~~~

~~~~toml node
id = "tr_amount"
type = "transform.map"
input = "lk_mortgage"

[stage_vars]
owed = "ROUND_HALF_UP(drawn * hkd, 2) + ROUND_HALF_UP(accrued_interest * hkd, 2)"
undrawn_hkd = "ROUND_HALF_UP(undrawn * hkd, 2)"
specific = "ROUND_HALF_UP(specific_allowance * hkd, 2)"

[outputs.main]
otherwise = true
~~~~

#### Mapping: `tr_amount.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `mortgage_id` | `string` | `mortgage_id` | |
| `property_id` | `string` | `property_id` | |
| `lien` | `int` | `lien` | |
| `rented_out` | `boolean` | `rented_out` | |
| `in_default` | `boolean` | `in_default` | |
| `meets_requirements` | `boolean` | `meets_requirements` | |
| `fx_risk` | `boolean` | `currency <> income_currency AND NOT fx_hedged` | Income is in another currency than the loan |
| `pd` | `decimal(9, 6)` | `CASE WHEN in_default THEN 1 ELSE GREATEST(pd, $pd_floor) END` | |
| `lgd` | `decimal(9, 6)` | `GREATEST(lgd, $lgd_floor)` | |
| `expected_loss_rate` | `decimal(9, 6)` | `expected_loss_rate` | |
| `exposure` | `decimal(18, 2)` | `owed + ROUND_HALF_UP(undrawn_hkd * conversion_factor, 2)` | |
| `owed_in_full` | `decimal(18, 2)` | `owed + undrawn_hkd` | Counts in full against the home |
| `home_value` | `decimal(18, 2)` | `CASE WHEN use_value_now THEN value_now_hkd ELSE value_at_start_hkd END` | |
| `enough_set_aside` | `boolean` | `owed > 0 AND specific >= 0.2 * owed` | |
| `allowance` | `decimal(18, 2)` | `specific + ROUND_HALF_UP(general_allowance * hkd, 2)` | |

## Loan to value and the standardised weight

Loans of the same rank count against each other. A first loan of 50% is inside the band up to 50%.

~~~~toml node
id = "tr_ltv"
type = "transform.sql"
sql = '''
  SELECT *, CAST(ROUND_HALF_UP(CAST(owed_before AS decimal(28, 12)) / home_value, 10) AS decimal(16, 10)) AS ltv
  FROM (
    SELECT *, SUM(owed_in_full) OVER (PARTITION BY property_id ORDER BY lien RANGE UNBOUNDED PRECEDING) AS owed_before
    FROM mortgage
  )
'''

[inputs]
mortgage = "tr_amount.main"
~~~~

~~~~toml node
id = "tr_weight"
type = "transform.sql"
sql = '''
  SELECT m.*, w.risk_weight AS table_weight, b.pd_band
  FROM mortgage m
  JOIN weight w ON w.rented_out = m.rented_out AND m.ltv > w.ltv_over AND m.ltv <= w.ltv_up_to
  JOIN band b ON m.pd >= b.pd_from AND m.pd < b.pd_to
'''

[inputs]
mortgage = "tr_ltv"
weight = "src_weight"
band = "src_band"
~~~~

~~~~toml node
id = "tr_result"
type = "transform.map"
input = "tr_weight"

[stage_vars]
normal_weight = "CASE WHEN meets_requirements THEN table_weight ELSE 0.75 END"
weight = "CASE WHEN in_default THEN CASE WHEN rented_out AND NOT enough_set_aside THEN 1.5 ELSE 1 END WHEN fx_risk THEN LEAST(1.5 * normal_weight, 1.5) ELSE normal_weight END"
loss_rate = "CASE WHEN in_default THEN expected_loss_rate ELSE TO_FLOAT(pd) * lgd END"
capital = "CASE WHEN in_default THEN GREATEST(lgd - expected_loss_rate, 0) ELSE TO_FLOAT(lgd) * (NORM_CDF((NORM_INV(CASE WHEN in_default THEN 0.5 ELSE TO_FLOAT(pd) END) + SQRT(0.15) * NORM_INV(0.999)) / SQRT(0.85)) - TO_FLOAT(pd)) END"

[outputs.main]
otherwise = true
~~~~

#### Mapping: `tr_result.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `mortgage_id` | `string` | `mortgage_id` | |
| `property_id` | `string` | `property_id` | |
| `asset_class` | `string` | `'Home loan'` | |
| `pd` | `decimal(9, 6)` | `pd` | |
| `pd_band` | `string` | `pd_band` | |
| `ltv` | `decimal(16, 10)` | `ltv` | Owed on the home up to this loan, compared with its value |
| `exposure` | `decimal(18, 6)` | `exposure` | |
| `loss_if_default` | `decimal(24, 12)` | `exposure * lgd` | |
| `expected_loss` | `decimal(24, 10)` | `TO_FLOAT(exposure) * loss_rate` | |
| `rwa` | `decimal(24, 10)` | `TO_FLOAT(exposure) * capital * 12.5` | Risk-weighted amount |
| `allowance` | `decimal(18, 2)` | `allowance` | |
| `standard_weight` | `decimal(9, 4)` | `weight` | |
| `standard_rwa` | `decimal(24, 6)` | `weight * exposure` | |

~~~~toml node
id = "snk_mortgage"
type = "sink.file"
input = "tr_result.main"
dataset = "risk.mortgage_result"
~~~~

~~~~toml test
id = "no_mortgage_lost"
type = "contract"
assert = "src_mortgage.COUNT() == snk_mortgage.COUNT()"
~~~~

## Tests

~~~~toml test
id = "second_loan_counts_the_first"
target = "tr_ltv"
match_mode = "subset"
~~~~

#### Input: `second_loan_counts_the_first.mortgage`

| mortgage_id | property_id | lien | owed_in_full | home_value |
| :--- | :--- | ---: | ---: | ---: |
| first | home | 1 | 5000000.00 | 10000000.00 |
| second_a | home | 2 | 1000000.00 | 10000000.00 |
| second_b | home | 2 | 500000.00 | 10000000.00 |

#### Expect: `second_loan_counts_the_first.out`

| mortgage_id | ltv |
| :--- | ---: |
| first | 0.5000000000 |
| second_a | 0.6500000000 |
| second_b | 0.6500000000 |

~~~~toml test
id = "weights"
target = "tr_result"
match_mode = "subset"
~~~~

#### Input: `weights.main`

| mortgage_id | property_id | rented_out | in_default | meets_requirements | fx_risk | pd | pd_band | lgd | expected_loss_rate | exposure | enough_set_aside | allowance | ltv | table_weight |
| :--- | :--- | :--- | :--- | :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | ---: | ---: | ---: |
| capped | P1 | true | false | true | true | 0.010000 | 0.75-2.50% | 0.200000 | 0.000000 | 100.00 | false | 0.00 | 1.0500000000 | 1.0500 |
| not_met | P2 | false | false | false | true | 0.010000 | 0.75-2.50% | 0.200000 | 0.000000 | 100.00 | false | 0.00 | 0.4000000000 | 0.2000 |
| lived_in | P3 | false | true | true | true | 1.000000 | In default | 0.250000 | 0.150000 | 100.00 | false | 0.00 | 0.5000000000 | 0.2000 |
| rented | P4 | true | true | true | false | 1.000000 | In default | 0.050000 | 0.080000 | 100.00 | false | 0.00 | 0.5000000000 | 0.3000 |

#### Expect: `weights.main`

| mortgage_id | standard_weight | standard_rwa |
| :--- | ---: | ---: |
| capped | 1.5000 | 150.000000 |
| not_met | 1.1250 | 112.500000 |
| lived_in | 1.0000 | 100.000000 |
| rented | 1.5000 | 150.000000 |

For loans in default, capital covers what may be lost beyond the best estimate, and is never below zero.

~~~~toml test
id = "in_default"
target = "tr_result"
match_mode = "subset"
~~~~

#### Input: `in_default.main`

| mortgage_id | property_id | rented_out | in_default | meets_requirements | fx_risk | pd | pd_band | lgd | expected_loss_rate | exposure | enough_set_aside | allowance | ltv | table_weight |
| :--- | :--- | :--- | :--- | :--- | :--- | ---: | :--- | ---: | ---: | ---: | :--- | ---: | ---: | ---: |
| more_to_lose | P3 | false | true | true | false | 1.000000 | In default | 0.250000 | 0.150000 | 100.00 | false | 0.00 | 0.5000000000 | 0.2000 |
| nothing_more | P4 | false | true | true | false | 1.000000 | In default | 0.050000 | 0.080000 | 100.00 | false | 0.00 | 0.5000000000 | 0.2000 |

#### Expect: `in_default.main`

| mortgage_id | expected_loss | rwa |
| :--- | ---: | ---: |
| more_to_lose | 15.0000000000 | 125.0000000000 |
| nothing_more | 8.0000000000 | 0.0000000000 |
