#!/usr/bin/env python3
"""Run the story of README.md from start to end in a copy of this folder, and check each step.

Usage: python3 tools/play.py [path to clearpipe]
"""
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
PARTS = ["clearpipe.toml", "calendars", "formats", "pipelines", "rules", "schedules", "services", "tools", "data/in", "data/later", "data/api"]


def main():
    program = shutil.which(sys.argv[1] if len(sys.argv) > 1 else "clearpipe")
    if not program:
        sys.exit("FAILED: clearpipe is not found; give its path")
    program = str(Path(program).resolve())
    with tempfile.TemporaryDirectory() as folder:
        copy = Path(folder) / "bank"
        for part in PARTS:
            old, new = HERE / part, copy / part
            new.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(old, new) if old.is_dir() else shutil.copy(old, new)
        env = {**os.environ, "CLEARPIPE_HOME": str(Path(folder) / "home"), "PYTHONDONTWRITEBYTECODE": "1"}

        def call(*command):
            r = subprocess.run(command, cwd=copy, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, encoding="utf-8")
            return r.returncode == 0, r.stdout

        def must_work(*args):
            good, said = call(program, *args)
            if not good:
                sys.exit(f"{said}\nFAILED: {' '.join(args)}")
            return said

        def must_stop(words, *args):
            good, said = call(program, *args)
            if good or words not in said:
                sys.exit(f"{said}\nFAILED: {' '.join(args)} should have stopped with '{words}'")
            print(f"stopped as it should: {words}")

        def check(day):
            good, said = call(sys.executable, "tools/check_results.py", day, "--program", program)
            if not good:
                sys.exit(said)
            print(f"{day}: {said.splitlines()[-1]}")

        def arrives(name):
            shutil.copy(copy / "data/later" / name, copy / "data/in")

        october, november = (copy / f"data/out/credit_risk_{d}.xlsx" for d in ("20261030", "20261130"))
        must_work("test", "pipelines")
        must_work("service", "check", "grade_loan")
        if '"grade":"Pass"' not in must_work("service", "call", "grade_loan", "data/api/loan.json"):
            sys.exit("FAILED: the service gave another grade")

        must_work("schedule", "start", "rwa_report", "--date", "2026-10-30")
        check("2026-10-30")
        first = october.read_bytes()

        must_stop("3 bad rows of", "schedule", "start", "rwa_report", "--date", "2026-11-30")
        if november.exists():
            sys.exit("FAILED: a report was written")
        arrives("loans_20261130.dat")
        must_stop("diff=1000000.00", "schedule", "resume", "rwa_report", "--date", "2026-11-30")
        arrives("ledger_20261130.csv")
        must_work("schedule", "resume", "rwa_report", "--date", "2026-11-30")
        check("2026-11-30")

        arrives("customers_20261030.csv")
        must_work("schedule", "start", "rwa_report", "--date", "2026-10-30", "--redo")
        check("2026-10-30")
        if october.read_bytes() == first:
            sys.exit("FAILED: the correction changed nothing")
        must_work("dictionary")
        if not (copy / "data_dictionary.xlsx").is_file():
            sys.exit("FAILED: no data dictionary")
    print("The RWA report example works.")


main()
