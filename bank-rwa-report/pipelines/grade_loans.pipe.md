# 1d. The grade of every loan

Gives each loan one of the five grades. The rules themselves are in `loan_grade.pipe.md`.

~~~~toml pipeline
id = "grade_loans"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

~~~~toml node
id = "src_conduct"
type = "source.file"
uri = "data/in/conduct_${param.biz_date}.csv"

[schema]
loan_id = "string!"
last_grade = "string!"
days_late = "int!"
months_on_time = "int!"
~~~~

~~~~toml node
id = "src_loan"
type = "source.file"
dataset = "risk.loan"
~~~~

~~~~toml node
id = "lk_loan"
type = "transform.lookup"
main = "src_conduct"
ref = "src_loan"
keys = ["loan_id"]
select = ["drawn", "specific_allowance"]
on_miss = "fail_job"
~~~~

~~~~toml node
id = "tr_loan"
type = "transform.map"
input = "lk_loan"

[outputs.main]
otherwise = true
~~~~

#### Mapping: `tr_loan.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `loan_id` | `string` | `loan_id` | |
| `last_grade` | `string` | `last_grade` | |
| `days_late` | `int` | `days_late` | |
| `months_on_time` | `int` | `months_on_time` | |
| `owed` | `decimal(18, 2)` | `drawn` | |
| `set_aside` | `decimal(18, 2)` | `specific_allowance` | |

~~~~toml node
id = "grade"
type = "subflow"
pipe = "pipelines/loan_grade.pipe.md"

[inputs]
loan = "tr_loan.main"
~~~~

~~~~toml node
id = "snk_grade"
type = "sink.file"
input = "grade.graded"
dataset = "risk.loan_grade"
~~~~

~~~~toml test
id = "every_loan_has_a_grade"
type = "contract"
assert = "src_loan.COUNT() == snk_grade.COUNT()"
~~~~
