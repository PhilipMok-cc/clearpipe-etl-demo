"""Run a project and score it. One command repeats the whole measurement.

    python score.py --project DIR --data DIR --label NAME [--sizes S,M] [--phase 2] [--repeat 1]

The data folder holds S, M, S2 (made by gen.py) and S-golden, M-golden, S2-golden (made by golden.py).
Results go to <data>/results/<label>.json; the project's commands come from its commands.json.
"""
import argparse, json, os, shutil, subprocess, sys, threading, time
from pathlib import Path

HERE = Path(__file__).resolve().parent


def tree_rss_mb(root):
    out = subprocess.run(["ps", "-axo", "pid=,ppid=,rss="], capture_output=True, text=True).stdout
    kids, rss = {}, {}
    for line in out.splitlines():
        pid, ppid, r = map(int, line.split())
        kids.setdefault(ppid, []).append(pid)
        rss[pid] = r
    todo, total = [root], 0
    while todo:
        p = todo.pop()
        total += rss.get(p, 0)
        todo += kids.get(p, [])
    return total / 1024


def dir_mb(path):
    total = 0
    for base, _, files in os.walk(path):
        for f in files:
            try:
                total += os.lstat(os.path.join(base, f)).st_blocks * 512
            except OSError:
                pass
    return total / 1048576


def measured(cmd, cwd, tmp, log, timeout, out=None):
    """Wall time, peak memory of the whole process tree, and peak size of temporary files."""
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    env = dict(os.environ, TMPDIR=str(tmp))
    # ClearPipe keeps temporary files in the project; count those that appear during the run.
    own = cwd / ".clearpipe"
    base = dir_mb(own)
    peak = {"rss_mb": 0.0, "tmp_mb": 0.0, "out_peak_mb": 0.0}
    with open(log, "w") as f:
        start = time.time()
        p = subprocess.Popen(cmd, shell=True, cwd=cwd, env=env, stdout=f, stderr=subprocess.STDOUT)
        done = threading.Event()

        def watch():
            while not done.wait(0.2):
                peak["rss_mb"] = max(peak["rss_mb"], tree_rss_mb(p.pid))
                peak["tmp_mb"] = max(peak["tmp_mb"], dir_mb(tmp) + max(0, dir_mb(own) - base))
                if out:  # intermediate files that a program keeps in the output folder show up here
                    peak["out_peak_mb"] = max(peak["out_peak_mb"], dir_mb(out))

        t = threading.Thread(target=watch)
        t.start()
        try:
            rc = p.wait(timeout)
        except subprocess.TimeoutExpired:
            p.kill()
            rc = "timeout"
        secs = time.time() - start
        done.set()
        t.join()
    shutil.rmtree(tmp, ignore_errors=True)
    return {"rc": rc, "secs": round(secs, 2), **{k: round(v) for k, v in peak.items()}}


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--project", required=True, type=Path)
    a.add_argument("--data", required=True, type=Path)
    a.add_argument("--label", required=True)
    a.add_argument("--sizes", default="S")
    a.add_argument("--phase", type=int, default=1)
    a.add_argument("--repeat", type=int, default=1)
    a.add_argument("--timeout", type=int, default=1800)
    a.add_argument("--no-test", action="store_true")
    a = a.parse_args()
    project, data = a.project.resolve(), a.data.resolve()
    work = data / "results" / a.label
    work.mkdir(parents=True, exist_ok=True)
    cmds = json.loads((project / "commands.json").read_text())
    result, ok = {"label": a.label, "phase": a.phase, "runs": {}}, True

    if not a.no_test:
        r = measured(cmds["test"], project, work / "tmp", work / "test.log", a.timeout)
        result["test"] = r
        ok &= r["rc"] == 0
        print("test", r)
        if r["rc"] != 0:
            print((work / "test.log").read_text()[-3000:])
    for size in a.sizes.split(","):
        out = work / f"out-{size}"
        runs = []
        for i in range(a.repeat):
            shutil.rmtree(out, ignore_errors=True)
            cmd = cmds["run"].replace("{in}", str(data / size)).replace("{out}", str(out))
            r = measured(cmd, project, work / "tmp", work / f"run-{size}.log", a.timeout, out)
            r["out_final_mb"] = round(dir_mb(out))
            runs.append(r)
            print("run", size, r)
        result["runs"][size] = {"times": runs}
        if r["rc"] != 0:
            ok = False
            print((work / f"run-{size}.log").read_text()[-4000:])
            continue
        js = work / f"check-{size}.json"
        c = subprocess.run([sys.executable, str(HERE / "check.py"), "--in", str(data / size),
                            "--golden", str(data / f"{size}-golden"), "--out", str(out), "--phase", str(a.phase),
                            "--project", str(project), "--json", str(js)], capture_output=True, text=True)
        lines = c.stdout.splitlines()
        result["runs"][size]["score"] = lines[-1] if lines else c.stderr[-500:]
        ok &= c.returncode == 0
        print("\n".join(l for l in lines if not l.startswith("PASS")), c.stderr[-1500:])
    (data / "results" / f"{a.label}.json").write_text(json.dumps(result, indent=1))
    sys.exit(0 if ok else 1)


main()
