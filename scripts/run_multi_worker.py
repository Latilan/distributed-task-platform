#!/usr/bin/env python3
"""Step 5: real workers competing, draining, losing a lease and recovering on loopback."""

import argparse
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
import re
import select
import signal
import subprocess
from tempfile import TemporaryDirectory
import time

from demo_helpers import start_server, start_worker, until
from local_mysql import LocalMysql, ROOT


def require(condition, detail):
    if not condition:
        raise AssertionError(detail)


def wait_state(ctl, task, attempt, state, worker):
    expected = f"attempt={attempt} state={state} worker={worker}"
    return until(lambda: text if expected in (text := ctl("status", task)) else None, timeout=20)


def check_batch(ctl, work, jobs, canary, unmatched):
    until(lambda: ctl("list").count("state=SUCCEEDED") == len(jobs) + 1)
    claims = Counter()
    for name in ("worker-a", "worker-b", "worker-c"):
        log = (work / f"{name}.log").read_text()
        claims.update(re.findall(r"claimed task=(\d+) attempt=(\d+)", log))
    require(claims == Counter([*jobs, canary]), f"missing or duplicate claims: {claims}")
    counts = Counter()
    for task, attempt in jobs:
        status = ctl("status", task)
        match = re.search(rf"attempt={attempt} state=SUCCEEDED worker=(worker-[ab]) exit=0", status)
        require(match, status)
        counts[match.group(1)] += 1
        require(ctl("logs", attempt).count("PASS echo payload") == 6, "wrong regression output")
    require(len(counts) == 2, f"expected both linux workers to execute tasks: {counts}")
    wait_state(ctl, *canary, "SUCCEEDED", "worker-c")
    require("state=QUEUED" in ctl("status", unmatched), "unmatched job was assigned")
    print(f"PASS {len(jobs)} linux jobs, one claim each: {dict(counts)}. Canary routed, unmatched queued.",
          flush=True)


def check_locked_head(database, ctl):
    # The coordinator has one event loop. Hold a real row lock in a separate SQL
    # session so this check cannot pass merely by serializing the RPC requests.
    ctl("drain", "worker-c")
    head, locked = ctl.submit("canary")
    following, free = ctl.submit("canary")
    command = ["mysql", "--no-defaults", "--protocol=socket", "--user=root", f"--socket={database.socket}",
               "--batch", "--unbuffered", "--skip-column-names", "taskplatform"]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as owner:
        try:
            owner.stdin.write(f"START TRANSACTION;\nSELECT id FROM attempts WHERE id={int(locked)} FOR UPDATE;\n")
            owner.stdin.flush()
            ready, _, _ = select.select([owner.stdout], [], [], 5)
            require(ready and owner.stdout.readline().strip() == locked, "could not lock queue head")
            ctl("resume", "worker-c")
            wait_state(ctl, following, free, "SUCCEEDED", "worker-c")
            require(owner.poll() is None and "state=QUEUED" in ctl("status", head), "locked job ran early")
        finally:
            # Closing the client also releases the lock on any failed assertion.
            owner.stdin.close()
            owner.wait(timeout=5)
    wait_state(ctl, head, locked, "SUCCEEDED", "worker-c")
    print("PASS SKIP LOCKED: next eligible job finished before locked queue head", flush=True)


def check_recovery(ctl, workers, work):
    jobs = [ctl.submit("linux", "rpc-soak") for _ in range(2)]
    # Both processes must be running simultaneously before injecting a fault.
    assignment = {}
    for task, attempt in jobs:
        until(lambda: "PASS echo payload 65536 bytes" in ctl("logs", attempt))
        status = ctl("status", task)
        match = re.search(r"state=RUNNING worker=(worker-[ab])", status)
        require(match, status)
        assignment[match.group(1)] = (task, attempt)
    require(len(assignment) == 2, "long jobs did not overlap")
    first, active = assignment["worker-a"]
    task, lost = assignment["worker-b"]
    ctl("drain", "worker-a")
    nodes = ctl("workers")
    require(f"worker-a environment=linux online attempt={active} draining" in nodes, nodes)
    print(nodes, end="", flush=True)

    # Freeze only the private worker process. Its child can still produce output.
    paused = workers["worker-b"]
    paused.send_signal(signal.SIGSTOP)
    try:
        status = wait_state(ctl, task, lost, "UNKNOWN", "worker-b")
        require("end_reason=LEASE_EXPIRED" in status, status)
        require("worker-b environment=linux offline" in ctl("workers"), "lost worker still online")
        old_log = ctl("logs", lost)
        require(old_log and "Round 9/9" not in old_log, "expected partial logs")
        wait_state(ctl, first, active, "SUCCEEDED", "worker-a")
        require("Round 9/9" in ctl("logs", active), "drain interrupted the active job")
        print(f"PASS worker-a renewed its lease and finished. worker-b attempt={lost} became UNKNOWN.",
              flush=True)

        # Explicit retry only. No worker may take the new attempt while A is drained.
        retry = ctl("retry", task)
        match = re.fullmatch(rf"task={task} attempt=(\d+)\s*", retry)
        require(match and match.group(1) != lost, retry)
        replacement = match.group(1)
        time.sleep(0.65)  # More than two idle CLAIM intervals.
        require(f"attempt={replacement} state=QUEUED" in ctl("status", task), "drained worker claimed new work")
        ctl("resume", "worker-a")
        wait_state(ctl, task, replacement, "RUNNING", "worker-a")
    finally:
        paused.send_signal(signal.SIGCONT)

    # SIGSTOP may have interrupted a log upload or a heartbeat.
    rejected = re.compile(rf"rejected (HEARTBEAT|APPEND_LOG|FINISH) attempt={lost}:")
    until(lambda: rejected.search((work / "worker-b.log").read_text()))
    until(lambda: "worker-b environment=linux online" in ctl("workers"))
    status = wait_state(ctl, task, replacement, "SUCCEEDED", "worker-a")
    require(status.count(" attempt=") == 2 and f"attempt={lost} state=UNKNOWN" in status, status)
    require(ctl("logs", lost) == old_log, "late output changed the expired log")
    require(ctl("logs", replacement).count("PASS echo payload") == 54, "incomplete retry log")
    print(status, end="")
    print("PASS drain/resume, explicit retry on another worker, stale report rejected, logs isolated")


def run(build, work):
    with LocalMysql(work / "mysql") as database, ExitStack() as stack:
        _, port, ctl = start_server(stack, build, database, work / "server.log")
        unmatched, _ = ctl.submit("unmatched")
        jobs = [ctl.submit("linux") for _ in range(12)]
        canary = ctl.submit("canary")
        nodes = {"worker-a": "linux", "worker-b": "linux", "worker-c": "canary"}
        workers = {name: start_worker(stack, build, port, name, env, work / f"{name}.log")
                   for name, env in nodes.items()}
        check_batch(ctl, work, jobs, canary, unmatched)
        check_locked_head(database, ctl)
        check_recovery(ctl, workers, work)
        require("state=QUEUED" in ctl("status", unmatched), "environment isolation failed")
        print("PASS multi-worker scheduling")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    options = parser.parse_args()
    with TemporaryDirectory(prefix="task-workers-", dir="/tmp") as directory:
        run(options.build.resolve(), Path(directory))
