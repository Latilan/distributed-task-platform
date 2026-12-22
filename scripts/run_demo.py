#!/usr/bin/env python3
"""Run the complete demo on loopback with a fresh, private MySQL data directory."""

import argparse
from contextlib import ExitStack, contextmanager
import math
import os
from pathlib import Path
import re
import socket
import subprocess
from tempfile import TemporaryDirectory
import time

from local_mysql import LocalMysql, ROOT


@contextmanager
def managed_process(command, log):
    with log.open("w+", encoding="utf-8") as output:
        process = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT)
        try:
            yield process
        except BaseException:
            output.flush()
            output.seek(0)
            print(f"--- {log.name} ---\n{output.read()[-6000:]}", flush=True)
            raise
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def until(check, timeout=12):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.12)
    raise AssertionError("condition did not become true before timeout")


def run_benchmark(database, processes, build, work, port, submit, size):
    for index in range(2):
        processes.enter_context(managed_process(
            [build / "platform_worker", "127.0.0.1", port, f"bench-{index}", "bench"],
            work / f"bench-{index}.log"))
    for _ in range(size):
        submit("bench")
    query = (
        "SELECT TIMESTAMPDIFF(MICROSECOND,a.created_at,a.started_at),"
        "TIMESTAMPDIFF(MICROSECOND,a.started_at,a.finished_at) "
        "FROM attempts a JOIN tasks t ON t.id=a.task_id WHERE t.environment='bench' AND a.state=2"
    )

    def durations():
        lines = database.mysql(query, database="taskplatform").stdout.splitlines()[1:]
        return [tuple(map(int, line.split("\t"))) for line in lines] if len(lines) == size else None

    def percentile(values, fraction):
        return sorted(values)[math.ceil(fraction * len(values)) - 1] / 1000

    waiting, execution = zip(*until(durations, timeout=30))
    print(f"MEASURE {size} regression tasks, 2 workers, same WSL instance, sequential CLI submissions")
    print(f"MEASURE queue time p50={percentile(waiting, .50):.1f} ms p95={percentile(waiting, .95):.1f} ms")
    print(f"MEASURE execution time p50={percentile(execution, .50):.1f} ms "
          f"p95={percentile(execution, .95):.1f} ms")


def run(build, work, verify, benchmark):
    with LocalMysql(work / "mysql") as database:
        with socket.socket() as ephemeral:
            ephemeral.bind(("127.0.0.1", 0))
            port = str(ephemeral.getsockname()[1])

        def ctl(*arguments):
            result = subprocess.run([build / "taskctl", "127.0.0.1", port, *arguments],
                                    text=True, capture_output=True, timeout=10)
            if result.returncode:
                raise RuntimeError(result.stderr.strip())
            return result.stdout

        def ready():
            try:
                ctl("list")
            except RuntimeError:
                return False
            return True

        def submit(environment):
            result = ctl("submit", environment)
            match = re.fullmatch(r"task=(\d+) attempt=(\d+)\s*", result)
            if not match:
                raise AssertionError(result)
            return match.groups()

        def start_server(stack, suffix):
            server = stack.enter_context(managed_process(
                [build / "platformd", database.socket, port, "5"], work / f"server-{suffix}.log"))
            until(lambda: server.poll() is None and ready())
            return server

        with ExitStack() as processes:
            start_server(processes, "first")
            waiting_task, _ = submit("waiting")
            selected = []
            for worker, environment in (("worker-a", "linux-a"), ("worker-b", "linux-b")):
                task, attempt = submit(environment)
                processes.enter_context(managed_process(
                    [build / "platform_worker", "127.0.0.1", port, worker, environment], work / f"{worker}.log"))
                selected.append((task, attempt, worker))
            for task, attempt, worker in selected:
                status = until(lambda: text if "state=SUCCEEDED" in (text := ctl("status", task)) else None)
                assert f"worker={worker}" in status, status
                assert re.search(r"queued=\S+Z started=\S+Z finished=\S+Z end_reason=PROCESS_EXITED", status), status
                log = ctl("logs", attempt)
                assert "PASS echo payload 65536 bytes" in log, log
                print(status + log, end="")
            task, attempt, _ = selected[0]
            ctl("comment", attempt, "reviewer", "Regression passed. Log retained on this attempt.")
            print(ctl("comments", attempt), end="")
            if verify:
                subprocess.run([build / "scenario_test", port], check=True, timeout=30)
            print(ctl("workers"), end="")
            if benchmark:
                run_benchmark(database, processes, build, work, port, submit, benchmark)

        with ExitStack() as processes:
            start_server(processes, "restart")
            waiting_status = ctl("status", waiting_task)
            assert "state=QUEUED" in waiting_status and "queued=" in waiting_status, waiting_status
            assert "started=" not in waiting_status and "finished=" not in waiting_status, waiting_status
            assert "state=SUCCEEDED" in ctl("status", task)
            assert "Log retained" in ctl("comments", attempt)
            assert "PASS echo payload 65536 bytes" in ctl("logs", attempt)
            print("PASS coordinator restart preserves queue, result, logs, and collaboration")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    parser.add_argument("--verify", action="store_true", help="run deterministic lease and contention scenarios")
    parser.add_argument("--benchmark", type=int, choices=range(1, 101), metavar="N",
                        help="measure queue and execution times for 1–100 tasks")
    options = parser.parse_args()
    # The temporary directory lives on Linux for MySQL's Unix socket and file permissions.
    with TemporaryDirectory(prefix="taskplatform-", dir="/tmp") as directory:
        os.chmod(directory, 0o700)
        run(options.build.resolve(), Path(directory), options.verify, options.benchmark)


if __name__ == "__main__":
    main()
