# The grade of one loan, asked by another system

Uses the same rules as the report. Try it on this machine, without a key:
`clearpipe service call grade_loan data/api/loan.json`

~~~~toml service
id = "grade_loan"
pipe = "pipelines/loan_grade.pipe.md"
from = "api"
callers = ["LOAN_SYSTEM_KEY"]
~~~~
