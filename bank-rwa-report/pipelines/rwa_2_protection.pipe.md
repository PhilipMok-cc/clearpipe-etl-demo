# 2b. Who is protected by what

One building can back several loans, and one loan can have several buildings and guarantees. This
pipeline shares them out in a fixed order, so that no dollar of protection is counted twice.

~~~~toml pipeline
id = "rwa_2_protection"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
fx_cut = { type = "decimal(9, 6)", default = "0.080000" }  # Cut for cover in another currency
~~~~

## How much of a cover counts

Cover that ends before the loan counts for less, and not at all when less than three months are left
or it was agreed for less than a year. Cover in another currency is cut as well. Days count up to five years.

~~~~toml fn
name = "usable_share"
params = [
  { name = "loan_days", type = "int64" },
  { name = "cover_days", type = "int64" },
  { name = "agreed_days", type = "int64" },
  { name = "cut", type = "decimal(9, 6)" },
]
returns = "decimal(18, 10)"
body = '''
  CASE
    WHEN cover_days IS NULL OR cover_days >= loan_days THEN 1 - cut
    WHEN agreed_days < 365 OR 4 * cover_days <= 365 THEN 0
    ELSE ROUND_HALF_UP(CAST((1 - cut) * (4 * LEAST(cover_days, 1825) - 365) AS decimal(22, 12)) / (4 * LEAST(loan_days, 1825) - 365), 10)
  END
'''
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
id = "src_rate"
type = "source.file"
dataset = "risk.rate"
~~~~

~~~~toml node
id = "src_collateral"
type = "source.file"
dataset = "risk.collateral"
~~~~

~~~~toml node
id = "src_pledge"
type = "source.file"
dataset = "risk.pledge"
~~~~

~~~~toml node
id = "src_guarantee"
type = "source.file"
dataset = "risk.guarantee"
~~~~

~~~~toml node
id = "src_type"
type = "source.file"
uri = "rules/collateral_types.csv"

[schema]
collateral_type = "string!"
haircut = "decimal(9, 6)!"
lgd_secured = "decimal(9, 6)!"
~~~~

## Collateral

~~~~toml node
id = "lk_collateral"
type = "transform.lookup"
main = "src_collateral"
ref = "src_rate"
keys = ["currency"]
select = ["hkd"]
on_miss = "fail_job"

[[more]]
ref = "src_type"
keys = ["collateral_type"]
select = ["haircut", "lgd_secured"]
on_miss = "fail_job"
~~~~

~~~~toml node
id = "tr_collateral"
type = "transform.map"
input = "lk_collateral"

[outputs.main]
otherwise = true
~~~~

#### Mapping: `tr_collateral.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `collateral_id` | `string` | `collateral_id` | |
| `cover_currency` | `string` | `currency` | |
| `start_date` | `date` | `start_date` | |
| `end_date` | `date?` | `LEAST(maturity_date, early_end_date)` | The earlier of the two, or the one that is there |
| `lgd_secured` | `decimal(9, 6)` | `lgd_secured` | |
| `usable_value` | `decimal(18, 2)` | `ROUND_HALF_UP(ROUND_HALF_UP(market_value * hkd, 2) * (1 - haircut), 2)` | |

~~~~toml node
id = "lk_pledge"
type = "transform.lookup"
main = "src_pledge"
ref = "tr_collateral.main"
keys = ["collateral_id"]
select = ["cover_currency", "start_date", "end_date", "lgd_secured", "usable_value"]
on_miss = "fail_job"

[[more]]
ref = "src_loan"
keys = ["loan_id"]
select = ["currency", "maturity_date", "exposure"]
on_miss = "fail_job"
~~~~

~~~~toml node
id = "tr_pledge"
type = "transform.map"
input = "lk_pledge"

[stage_vars]
share = "usable_share(maturity_date - $biz_date, end_date - $biz_date, end_date - start_date, CASE WHEN currency = cover_currency THEN 0 ELSE $fx_cut END)"

[outputs.usable]
when = "share > 0 AND usable_value > 0 AND exposure > 0"

[outputs.nothing]
otherwise = true
~~~~

#### Mapping: `tr_pledge.usable`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `collateral_id` | `string` | `collateral_id` | |
| `loan_id` | `string` | `loan_id` | |
| `rank` | `int` | `rank` | |
| `usable_share` | `decimal(18, 10)` | `share` | |
| `lgd_secured` | `decimal(9, 6)` | `lgd_secured` | |

#### Mapping: `tr_pledge.nothing`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `collateral_id` | `string` | `collateral_id` | |

Collateral by collateral, the loan with the best rank takes what it needs and leaves the rest to the next.

~~~~toml node
id = "wf_collateral"
type = "transform.waterfall"
supply = "tr_collateral.main"
demand = "src_loan"
links = "tr_pledge.usable"
supply_key = "collateral_id"
supply_amt = "usable_value"
demand_key = "loan_id"
demand_amt = "exposure"
link_supply_key = "collateral_id"
link_demand_key = "loan_id"
link_eff_col = "usable_share"
scale = 6

[[passes]]
name = "by_rank"
mode = "priority"
order_by = ["collateral_id ASC", "rank ASC", "loan_id ASC"]
~~~~

~~~~toml node
id = "tr_use"
type = "transform.join"
left = "wf_collateral.allocations"
right = "tr_pledge.usable"
how = "inner"
keys = ["collateral_id", "loan_id"]
select = ["rank", "usable_share", "lgd_secured"]
~~~~

~~~~toml node
id = "tr_collateral_use"
type = "transform.map"
input = "tr_use"

[outputs.used]
when = "demand_covered > 0"

[outputs.nothing]
otherwise = true
~~~~

#### Mapping: `tr_collateral_use.used`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `collateral_id` | `string` | `collateral_id` | |
| `loan_id` | `string` | `loan_id` | |
| `rank` | `int` | `rank` | |
| `usable_share` | `decimal(18, 10)` | `usable_share` | |
| `lgd_secured` | `decimal(9, 6)` | `lgd_secured` | |
| `covered` | `decimal(18, 6)` | `demand_covered` | Part of the loan that is protected |
| `value_used` | `decimal(18, 6)` | `supply_used` | Value of the collateral that this takes |

#### Mapping: `tr_collateral_use.nothing`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `collateral_id` | `string` | `collateral_id` | |

~~~~toml node
id = "snk_collateral_use"
type = "sink.file"
input = "tr_collateral_use.used"
dataset = "risk.collateral_use"
~~~~

~~~~toml test
id = "nothing_used_twice"
type = "contract"
assert = "tr_collateral.main.GROUP_BY(collateral_id).SUM(usable_value) == wf_collateral.allocations.GROUP_BY(collateral_id).SUM(supply_used) + wf_collateral.supply_residuals.GROUP_BY(collateral_id).SUM(remaining_amt)"
~~~~

## Guarantees

A guarantee only helps when the guarantor is the better risk of the two and neither is in default.

~~~~toml node
id = "tr_after_collateral"
type = "transform.aggregate"
input = "tr_collateral_use.used"
group_by = ["loan_id"]

[results]
by_collateral = "sum(covered)"
~~~~

~~~~toml node
id = "lk_guarantee"
type = "transform.lookup"
main = "src_guarantee"
ref = "src_rate"
keys = ["currency"]
select = ["hkd"]
on_miss = "fail_job"

[[more]]
ref = "src_customer"
keys = ["guarantor_id = customer_id"]
select = ["in_default", "weight_as_guarantor"]
on_miss = "fail_job"

[[more]]
ref = "tr_loan.main"
keys = ["loan_id"]
select = ["loan_currency", "loan_maturity", "loan_in_default", "loan_weight", "exposure"]
on_miss = "fail_job"

[[more]]
ref = "tr_after_collateral"
keys = ["loan_id"]
select = ["by_collateral"]
on_miss = "null_fill"
~~~~

~~~~toml node
id = "tr_loan"
type = "transform.map"
input = "src_loan"

[outputs.main]
otherwise = true
~~~~

#### Mapping: `tr_loan.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `loan_id` | `string` | `loan_id` | |
| `loan_currency` | `string` | `currency` | |
| `loan_maturity` | `date` | `maturity_date` | |
| `loan_in_default` | `boolean` | `in_default` | |
| `loan_weight` | `decimal(20, 14)` | `TO_FLOAT(capital_per_loss) * 12.5 * lgd_unsecured` | |
| `exposure` | `decimal(18, 2)` | `exposure` | |

~~~~toml node
id = "tr_guarantee"
type = "transform.map"
input = "lk_guarantee"

[stage_vars]
end_date = "LEAST(maturity_date, early_end_date)"
share = "usable_share(loan_maturity - $biz_date, end_date - $biz_date, end_date - start_date, CASE WHEN currency = loan_currency THEN 0 ELSE $fx_cut END)"
helps = "NOT in_default AND NOT loan_in_default AND weight_as_guarantor < loan_weight"

[outputs.main]
otherwise = true
~~~~

#### Mapping: `tr_guarantee.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `guarantee_id` | `string` | `guarantee_id` | |
| `loan_id` | `string` | `loan_id` | |
| `guarantor_id` | `string` | `guarantor_id` | |
| `usable_share` | `decimal(18, 10)` | `share` | |
| `helps` | `boolean` | `helps` | |
| `usable_hkd` | `decimal(18, 6)` | `CASE WHEN helps THEN TRUNC_DEC(ROUND_HALF_UP(amount * hkd, 2) * share, 6) ELSE 0 END` | |
| `left_open` | `decimal(18, 6)` | `exposure - COALESCE(by_collateral, 0)` | Not covered by collateral |

~~~~toml node
id = "tr_guarantee_use"
type = "transform.sql"
sql = '''
  SELECT guarantee_id, loan_id, guarantor_id, usable_share, helps,
    CAST(LEAST(usable_hkd, GREATEST(left_open - (so_far - usable_hkd), 0)) AS decimal(18, 6)) AS covered
  FROM (
    SELECT *, SUM(usable_hkd) OVER (PARTITION BY loan_id ORDER BY guarantee_id ROWS UNBOUNDED PRECEDING) AS so_far
    FROM guarantee
  )
'''

[inputs]
guarantee = "tr_guarantee.main"
~~~~

~~~~toml node
id = "snk_guarantee_use"
type = "sink.file"
input = "tr_guarantee_use"
dataset = "risk.guarantee_use"
~~~~

~~~~toml test
id = "all_guarantees"
type = "contract"
assert = "src_guarantee.COUNT() == snk_guarantee_use.COUNT()"
~~~~

## Tests

~~~~toml test
id = "cover_that_ends_early"
target = "fn:usable_share"
~~~~

#### Cases: `cover_that_ends_early`

| loan_days | cover_days | agreed_days | cut | expect |
| ---: | ---: | ---: | ---: | ---: |
| 730 | NULL | NULL | 0.000000 | 1.0000000000 |
| 730 | 730 | 100 | 0.080000 | 0.9200000000 |
| 730 | 91 | 2000 | 0.000000 | 0.0000000000 |
| 730 | 300 | 364 | 0.000000 | 0.0000000000 |
| 2557 | 730 | 1095 | 0.080000 | 0.3389473684 |

Two loans share one building. The first takes all it needs, and the cut makes that cost more value.

~~~~toml test
id = "shared_building"
target = "wf_collateral"
match_mode = "subset"
~~~~

#### Input: `shared_building.supply`

| collateral_id | usable_value |
| :--- | ---: |
| building | 100.00 |
| cash | 50.00 |

#### Input: `shared_building.demand`

| loan_id | exposure |
| :--- | ---: |
| first | 60.00 |
| second | 100.00 |

#### Input: `shared_building.links`

| collateral_id | loan_id | rank | usable_share |
| :--- | :--- | ---: | ---: |
| building | first | 1 | 0.9200000000 |
| building | second | 2 | 1.0000000000 |
| cash | second | 1 | 0.5000000000 |

#### Expect: `shared_building.allocations`

| collateral_id | loan_id | demand_covered | supply_used |
| :--- | :--- | ---: | ---: |
| building | first | 60.000000 | 65.217392 |
| building | second | 34.782608 | 34.782608 |
| cash | second | 25.000000 | 50.000000 |

#### Expect: `shared_building.demand_residuals`

| loan_id | remaining_amt |
| :--- | ---: |
| first | 0.000000 |
| second | 40.217392 |

#### Expect: `shared_building.supply_residuals`

| collateral_id | remaining_amt |
| :--- | ---: |
| building | 0.000000 |
| cash | 0.000000 |

~~~~toml test
id = "guarantees_in_turn"
target = "tr_guarantee_use"
~~~~

#### Input: `guarantees_in_turn.guarantee`

| guarantee_id | loan_id | guarantor_id | usable_share | helps | usable_hkd | left_open |
| :--- | :--- | :--- | ---: | :--- | ---: | ---: |
| G1 | L1 | C1 | 1.0000000000 | true | 60.000000 | 100.000000 |
| G2 | L1 | C2 | 1.0000000000 | true | 70.000000 | 100.000000 |
| G3 | L1 | C3 | 1.0000000000 | true | 50.000000 | 100.000000 |

#### Expect: `guarantees_in_turn.out`

| guarantee_id | loan_id | guarantor_id | usable_share | helps | covered |
| :--- | :--- | :--- | ---: | :--- | ---: |
| G1 | L1 | C1 | 1.0000000000 | true | 60.000000 |
| G2 | L1 | C2 | 1.0000000000 | true | 40.000000 |
| G3 | L1 | C3 | 1.0000000000 | true | 0.000000 |
