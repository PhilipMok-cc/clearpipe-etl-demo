# An exercise: credit RWA for 10 million facilities

It simulates how a bank works out its credit risk-weighted assets, by internal ratings and by the standardised approach,
and sums them up the way a regulatory report needs. The question, the data generator, the reference answer, the scoring
and the program are all here.

All data is generated. The rules are a simplified reading of Hong Kong's Banking (Capital) Rules;
[REGULATIONS.md](../REGULATIONS.md) names the rule behind each part and lists what is simplified or missing. This is not a
reporting tool, it is not regulatory advice, and it is not endorsed by or connected with the HKMA or any bank.

## Result

| 10 million facilities | |
| --- | --- |
| Time | **12.9 s**, the median of five runs |
| Most memory | 7.2 GB |
| Checks against the reference answer | 24 of 24 |
| Machine | one Mac, Apple M6 with 12 cores, 32 GB, macOS 27.2.1 |
| Date | 31 December 2026, version 0.2.0 |

The time is for one command, from the Parquet files of the input to the eight output files, with nothing else of note running.
The pipelines are those of the third time that ClearPipe took this exercise, and it was improved in between. We made the exercise ourselves,
and it is one exercise on one machine: your data and your machine will give other figures.

## Files

| File | What it is |
| --- | --- |
| [QUESTION.md](QUESTION.md), [RULES.md](RULES.md) | the question and its details, translated from Chinese; where they differ, RULES.md counts |
| [gen.py](gen.py), [subset.py](subset.py) | make the data |
| [golden.py](golden.py), [test_golden.py](test_golden.py) | the reference answer, written in Python without ClearPipe, and its tests |
| [check.py](check.py), [score.py](score.py) | 24 checks; run, measure and check a program |
| [clearpipe](clearpipe) | the pipeline |
| [data](data) | seed, row counts and SHA-256 of the data |

## Run it yourself

You need ClearPipe ETL 0.1.0 or newer with `clearpipe` in the `PATH` (see [how](../README.md#on-the-command-line)), Python 3.12, and
about 32 GB of memory for the large size. In this folder:

```bash
python3 -m venv venv && . venv/bin/activate
pip install -r versions.txt
python gen.py --out work/S --facilities 100000 --seed 20251231
python golden.py --in work/S --out work/S-golden
python score.py --project clearpipe --data work --label clearpipe --sizes S
```

For the large size, use `work/M`, `--facilities 10000000`, `--sizes M` and `--repeat 3`, and let nothing else run at the
same time. `score.py` works on macOS and Linux.
