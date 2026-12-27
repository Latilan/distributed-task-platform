#!/usr/bin/env python3
"""Measure real task execution in a fresh, private Linux deployment."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import time

from demo_helpers import start_server, start_worker, until
from local_mysql import LocalMysql, ROOT


def cpu_seconds(process):
    # Fields 14/15, excluding already reaped subprocesses.
    fields = Path(f"/proc/{process.pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def rss(process):
    return int(Path(f"/proc/{process.pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")


def percentiles(values):
    values = sorted(values)
    return {f"p{p}": values[math.ceil(len(values) * p / 100) - 1] / 1000 for p in (50, 95, 99)}


def measure(db, ctl, groups, args):
    first = {proc: cpu_seconds(proc) for group in groups.values() for proc in group}
    peaks = dict.fromkeys(groups, 0)
    done = threading.Event()

    def sample():
        while True:
            for name, group in groups.items():
                peaks[name] = max(peaks[name], sum(map(rss, group)))
            if done.wait(0.05):
                return

    def completed():
        query = """SELECT id,task_id,state,worker,
                   TIMESTAMPDIFF(MICROSECOND,created_at,started_at),
                   TIMESTAMPDIFF(MICROSECOND,started_at,finished_at),
                   TIMESTAMPDIFF(MICROSECOND,created_at,finished_at)
                   FROM attempts ORDER BY id"""
        rows = [line.split("\t") for line in db.mysql(query, "taskplatform").stdout.splitlines()[1:]]
        for row in rows:
            if row[2] not in ("0", "1", "2"):
                raise RuntimeError(f"failed attempt {row}")
        if len(rows) == args.tasks and all(row[2] == "2" for row in rows):
            return rows

    with ThreadPoolExecutor(args.clients + 1) as executor:
        sampling = executor.submit(sample)
        try:
            start = time.monotonic()
            submitted = list(executor.map(lambda _: ctl.submit("bench"), range(args.tasks)))
            rows = until(completed, timeout=max(30, args.tasks / args.workers * 2))
            seconds = time.monotonic() - start
        finally:
            done.set()
            sampling.result()
    if len(set(submitted)) != args.tasks or set(submitted) != {(r[1], r[0]) for r in rows}:
        raise RuntimeError("missing or duplicated task/attempt IDs")
    usage = {}
    for name, group in groups.items():
        used = sum(cpu_seconds(proc) - first[proc] for proc in group)
        usage[name] = {"avg_cpu_pct": round(100 * used / seconds, 2),
                       "peak_rss_mib": round(peaks[name] / 2**20, 2)}
    return dict(success=len(rows), workers=args.workers, clients=args.clients, pool=args.pool,
                active_workers=len({r[3] for r in rows}), elapsed_s=round(seconds, 3),
                tasks_per_s=round(len(rows) / seconds, 2), resources=usage,
                **{name: percentiles(int(row[index]) for row in rows)
                   for index, name in enumerate(("queue_ms", "execution_ms", "total_ms"), 4)})


def run(args, work):
    build = args.build.resolve()
    with LocalMysql(work / "mysql") as db, ExitStack() as stack:
        log = work / "server.log"
        server, port, ctl = start_server(stack, build, db, log, pool=args.pool)
        workers = [start_worker(stack, build, port, f"bench-{i}", "bench", work / f"node-{i}.log")
                   for i in range(args.workers)]
        until(lambda: ctl("workers").count("environment=bench online") == len(workers))
        try:
            result = measure(db, ctl, {"platformd": [server], "mysqld": [db.process], "workers": workers}, args)
            if "Request failed" in log.read_text():
                raise RuntimeError("database errors during benchmark")
        except Exception:
            status = db.mysql("SHOW ENGINE INNODB STATUS").stdout.replace("\\n", "\n")
            if "LATEST DETECTED DEADLOCK" in status:
                print(status.split("LATEST DETECTED DEADLOCK")[1].split("TRANSACTIONS")[0], flush=True)
            raise
        print(json.dumps(result, indent=2), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    parser.add_argument("--tasks", type=int, default=100)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--pool", type=int, default=4)
    opts = parser.parse_args()
    if not (1 <= opts.tasks <= 5000 and all(1 <= n <= 32 for n in (opts.workers, opts.clients, opts.pool))):
        parser.error("tasks must be 1–5000, workers, clients and pool must be 1–32")
    with TemporaryDirectory(prefix="task-bench-", dir="/tmp") as tmp:
        run(opts, Path(tmp))
