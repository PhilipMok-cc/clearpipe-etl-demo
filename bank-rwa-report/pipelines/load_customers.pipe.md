# 1b. Customers and their history

Keeps every version of a customer with the dates from which and until which it was true (SCD2). A
corrected file for an earlier month changes that month and works the later ones out again.

~~~~toml pipeline
id = "load_customers"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

~~~~toml node
id = "src_customer"
type = "source.file"
uri = "data/in/customers_${param.biz_date}.csv"

[schema]
customer_id = "string!"
customer_type = "string!"             # SOV, BANK, FIN_CORP or NON_FIN_CORP
large_financial = "boolean!"
annual_sales_hkd = "decimal(18, 2)?"
grade = "string!"                     # The bank's own grade
pd = "decimal(9, 6)!"                 # Chance of default within a year
rating = "string?"                    # Rating by an outside agency
in_default = "boolean!"
~~~~

~~~~toml node
id = "tr_history"
type = "transform.scd2"
input = "src_customer"
target_uri = "data/history/customer"
business_keys = ["customer_id"]
tracked_cols = ["customer_type", "large_financial", "annual_sales_hkd", "grade", "pd", "rating", "in_default"]
eff_from_col = "valid_from"
eff_to_col = "valid_to"
is_current_col = "is_current"
surrogate_key_col = "customer_key"
biz_date_param = "biz_date"
~~~~

~~~~toml node
id = "snk_customer"
type = "sink.file"
input = "tr_history"
dataset = "risk.customer"
~~~~

~~~~toml test
id = "all_customers"
type = "contract"
assert = "src_customer.COUNT() == snk_customer.COUNT()"
~~~~
