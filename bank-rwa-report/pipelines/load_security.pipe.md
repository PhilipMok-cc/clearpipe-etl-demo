# 1c. Collateral, guarantees and mortgages

Five plain CSV files. Each value is checked against its type, and one bad row stops the load.

~~~~toml pipeline
id = "load_security"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

## Things given as security

~~~~toml node
id = "src_collateral"
type = "source.file"
uri = "data/in/collateral_${param.biz_date}.csv"

[schema]
collateral_id = "string!"
collateral_type = "string!"
currency = "string!"
market_value = "decimal(18, 2)!"
start_date = "date!"
maturity_date = "date?"  # Empty when it has no end
early_end_date = "date?"  # The other side may end it from this day
~~~~

~~~~toml node
id = "snk_collateral"
type = "sink.file"
input = "src_collateral"
dataset = "risk.collateral"
~~~~

~~~~toml test
id = "all_collateral"
type = "contract"
assert = "src_collateral.COUNT() == snk_collateral.COUNT()"
~~~~

## Which collateral backs which loan

~~~~toml node
id = "src_pledge"
type = "source.file"
uri = "data/in/pledges_${param.biz_date}.csv"

[schema]
collateral_id = "string!"
loan_id = "string!"
rank = "int!"  # 1 is paid first
~~~~

~~~~toml node
id = "snk_pledge"
type = "sink.file"
input = "src_pledge"
dataset = "risk.pledge"
~~~~

~~~~toml test
id = "all_pledges"
type = "contract"
assert = "src_pledge.COUNT() == snk_pledge.COUNT()"
~~~~

## Promises by another customer to pay

~~~~toml node
id = "src_guarantee"
type = "source.file"
uri = "data/in/guarantees_${param.biz_date}.csv"

[schema]
guarantee_id = "string!"
loan_id = "string!"
guarantor_id = "string!"
currency = "string!"
amount = "decimal(18, 2)!"
start_date = "date!"
maturity_date = "date?"
early_end_date = "date?"
~~~~

~~~~toml node
id = "snk_guarantee"
type = "sink.file"
input = "src_guarantee"
dataset = "risk.guarantee"
~~~~

~~~~toml test
id = "all_guarantees"
type = "contract"
assert = "src_guarantee.COUNT() == snk_guarantee.COUNT()"
~~~~

## Homes behind the mortgages

~~~~toml node
id = "src_property"
type = "source.file"
uri = "data/in/properties_${param.biz_date}.csv"

[schema]
property_id = "string!"
value_at_start_hkd = "decimal(18, 2)!"
value_now_hkd = "decimal(18, 2)!"
use_value_now = "boolean!"  # The value must be looked at again
meets_requirements = "boolean!"  # Meets the legal requirements for a lower risk weight
~~~~

~~~~toml node
id = "snk_property"
type = "sink.file"
input = "src_property"
dataset = "risk.property"
~~~~

~~~~toml test
id = "all_properties"
type = "contract"
assert = "src_property.COUNT() == snk_property.COUNT()"
~~~~

## Home loans to people

~~~~toml node
id = "src_mortgage"
type = "source.file"
uri = "data/in/mortgages_${param.biz_date}.csv"

[schema]
mortgage_id = "string!"
property_id = "string!"
lien = "int!"  # 1 is paid first
currency = "string!"
income_currency = "string!"
fx_hedged = "boolean!"
rented_out = "boolean!"  # Paid back from rent
drawn = "decimal(18, 2)!"
accrued_interest = "decimal(18, 2)!"
undrawn = "decimal(18, 2)!"
conversion_factor = "decimal(9, 4)!"
pd = "decimal(9, 6)!"
lgd = "decimal(9, 6)!"  # Share lost when the customer defaults
expected_loss_rate = "decimal(9, 6)!"  # Best estimate, for loans in default
in_default = "boolean!"
specific_allowance = "decimal(18, 2)!"
general_allowance = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "snk_mortgage"
type = "sink.file"
input = "src_mortgage"
dataset = "risk.mortgage"
~~~~

~~~~toml test
id = "all_mortgages"
type = "contract"
assert = "src_mortgage.COUNT() == snk_mortgage.COUNT()"
~~~~
