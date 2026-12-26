#!/usr/bin/env python3
"""Run the step 3 client, memory-only coordinator and one real worker on loopback."""

import argparse
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

from demo_helpers import managed_process, until


def run(build, work):
    trace = work / "server.log"
    with managed_process([build / "single_worker_server", "0"], trace) as server:
        def ready():
            if server.poll() is not None:
                raise RuntimeError("single_worker_server exited during startup")
            return re.search(r"127\.0\.0\.1:(\d+) memory-only", trace.read_text())

        port = until(ready).group(1)

        def ctl(*args):
            result = subprocess.run([build / "taskctl", "127.0.0.1", port, *args],
                                    capture_output=True, text=True, timeout=8)
            if result.returncode:
                raise RuntimeError(result.stderr.strip())
            return result.stdout

        def submit(environment):
            match = re.fullmatch(r"task=(\d+) attempt=(\d+)\s*", ctl("submit", environment))
            if not match:
                raise AssertionError("missing task and attempt IDs")
            return match.groups()

        task, attempt = submit("linux")
        queued = ctl("status", task)
        if "state=QUEUED" not in queued:
            raise AssertionError(queued)
        print(queued, end="")
        worker = [build / "platform_worker", "127.0.0.1", port, "worker-a", "linux"]
        with managed_process(worker, work / "worker.log"):
            watched = ctl("watch", task)
            status = ctl("status", task)
            logs = ctl("logs", attempt)
            expected = "".join(f"PASS echo payload {n} bytes\n" for n in (0, 1, 1024, 1025, 8193, 65536))
            if logs != expected or watched != expected:
                raise AssertionError(f"unexpected log or watch stream: {logs!r}, {watched!r}")
            if "state=SUCCEEDED worker=worker-a exit=0" not in status or "end_reason=PROCESS_EXITED" not in status:
                raise AssertionError(status)
            workers = ctl("workers")
            if workers.strip() != "worker-a environment=linux online":
                raise AssertionError(workers)
            print(trace.read_text(), end="")
            print(status + logs + workers, end="")
            print("PASS single-worker RPC execution, status, watch and logs")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=Path(__file__).resolve().parents[1] / "build-single")
    options = parser.parse_args()
    with TemporaryDirectory(prefix="single-worker-") as directory:
        run(options.build.resolve(), Path(directory))
