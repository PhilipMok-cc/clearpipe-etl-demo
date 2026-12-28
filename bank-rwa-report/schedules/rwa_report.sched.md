# RWA report

Runs on the last open day of each month. It waits for the files, and a month does not start before
the month before it is done.

~~~~toml schedule
id = "rwa_report"
calendar = "bank"
days = "month_end"
start = "22:00"
previous = "required"
~~~~

### Loans, rates and ledger

~~~~toml job
id = "loans"
pipeline = "load_loans.pipe.md"
require = { all = [{ file = "data/in/loans_${param.biz_date}.dat" }, { file = "data/in/ledger_${param.biz_date}.csv" }, { file = "data/in/rates_${param.biz_date}.json" }] }
~~~~

### Customers

~~~~toml job
id = "customers"
pipeline = "load_customers.pipe.md"
require = { all = [{ file = "data/in/customers_${param.biz_date}.csv" }] }
~~~~

### Collateral, guarantees and mortgages

~~~~toml job
id = "security"
pipeline = "load_security.pipe.md"
require = { all = [{ file = "data/in/collateral_${param.biz_date}.csv" }, { file = "data/in/pledges_${param.biz_date}.csv" }, { file = "data/in/guarantees_${param.biz_date}.csv" }, { file = "data/in/properties_${param.biz_date}.csv" }, { file = "data/in/mortgages_${param.biz_date}.csv" }] }
~~~~

### Exposure

~~~~toml job
id = "exposure"
pipeline = "rwa_1_exposure.pipe.md"
after = ["loans", "customers"]
~~~~

### Loan grades

~~~~toml job
id = "grades"
pipeline = "grade_loans.pipe.md"
after = ["loans"]
require = { all = [{ file = "data/in/conduct_${param.biz_date}.csv" }] }
~~~~

### Protection

~~~~toml job
id = "protection"
pipeline = "rwa_2_protection.pipe.md"
after = ["exposure", "security"]
~~~~

### Company loans

~~~~toml job
id = "company_loans"
pipeline = "rwa_3_loans.pipe.md"
after = ["protection"]
~~~~

### Home loans

~~~~toml job
id = "home_loans"
pipeline = "rwa_4_mortgages.pipe.md"
after = ["loans", "security"]
~~~~

### Report

~~~~toml job
id = "report"
pipeline = "rwa_5_report.pipe.md"
after = ["company_loans", "home_loans", "grades"]
~~~~
