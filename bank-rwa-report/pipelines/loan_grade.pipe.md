# The rules for the five grades of a loan

These rules are written once. The report uses them for all loans (`grade_loans`), and another
system can ask for one loan at any time (`services/grade_loan.svc.md`).

~~~~toml pipeline
id = "loan_grade"
version = "1.0.0"
outputs = { graded = "tr_graded.main" }

[input.loan]
loan_id = "string!"
last_grade = "string!"           # Grade at the end of last month
days_late = "int!"               # Days since a payment was missed
months_on_time = "int!"          # Months in a row that were paid on time
owed = "decimal(18, 2)!"
set_aside = "decimal(18, 2)!"    # For this loan
~~~~

~~~~toml node
id = "tr_loan"
type = "transform.map"
input = "loan"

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
| `given_up` | `boolean` | `owed > 0 AND set_aside >= 0.9 * owed` | Nearly all of it is set aside |

A loan that was bad stays Substandard until it has been paid on time for six months. That is why the
grade of last month decides which way a loan goes.

~~~~toml node
id = "fsm_grade"
type = "transform.fsm"
input = "tr_loan.main"
initial_state = "Start"
pools = ["Pass", "Special mention", "Substandard", "Doubtful", "Loss"]
pool_col = "grade"
path_col = "path"
reasons_col = "reason"
~~~~

#### Transitions: `fsm_grade`

| state | when | target | reason |
| :--- | :--- | :--- | :--- |
| `Start` | `given_up = true` | `Loss` | nearly all set aside |
| `Start` | `days_late > 90` | `Overdue` | |
| `Start` | `last_grade IN ('Substandard', 'Doubtful', 'Loss')` | `Recovering` | |
| `Start` | `OTHERWISE` | `Healthy` | |
| `Overdue` | `days_late > 180` | `Doubtful` | more than 180 days late |
| `Overdue` | `OTHERWISE` | `Substandard` | more than 90 days late |
| `Recovering` | `months_on_time >= 6` | `Healthy` | six months on time |
| `Recovering` | `OTHERWISE` | `Substandard` | not yet six months on time |
| `Healthy` | `days_late > 30` | `Special mention` | more than 30 days late |
| `Healthy` | `OTHERWISE` | `Pass` | |

~~~~toml node
id = "tr_graded"
type = "transform.map"
input = "fsm_grade"

[outputs.main]
otherwise = true
~~~~

#### Mapping: `tr_graded.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `loan_id` | `string` | `loan_id` | |
| `last_grade` | `string` | `last_grade` | |
| `grade` | `string` | `grade` | |
| `reason` | `string` | `reason` | |
| `path` | `string` | `path` | The steps that led to the grade |

## Test

~~~~toml test
id = "every_way"
target = "fsm_grade"
match_mode = "subset"
~~~~

#### Input: `every_way.main`

| loan_id | last_grade | days_late | months_on_time | given_up |
| :--- | :--- | ---: | ---: | :--- |
| fine | Pass | 30 | 0 | false |
| slipping | Pass | 31 | 0 | false |
| late | Pass | 91 | 0 | false |
| very_late | Substandard | 181 | 0 | false |
| too_early | Doubtful | 0 | 5 | false |
| recovered | Doubtful | 0 | 6 | false |
| gone | Pass | 0 | 12 | true |

#### Expect: `every_way.out`

| loan_id | grade | path |
| :--- | :--- | :--- |
| fine | Pass | Start -> Healthy -> Pass |
| slipping | Special mention | Start -> Healthy -> Special mention |
| late | Substandard | Start -> Overdue -> Substandard |
| very_late | Doubtful | Start -> Overdue -> Doubtful |
| too_early | Substandard | Start -> Recovering -> Substandard |
| recovered | Pass | Start -> Recovering -> Healthy -> Pass |
| gone | Loss | Start -> Loss |
