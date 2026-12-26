#!/usr/bin/env python3
"""Start persistent MySQL, the coordinator and one or more worker processes."""

import argparse
from contextlib import ExitStack
from pathlib import Path
import re
import signal
import sys
from tempfile import TemporaryDirectory
import time

from demo_helpers import start_server, start_worker
from local_mysql import LocalMysql, ROOT


def worker_spec(value):
    name, separator, environment = value.partition("=")
    if not separator or not all(re.fullmatch(r"[a-zA-Z0-9_.-]{1,48}", part) for part in (name, environment)):
        raise argparse.ArgumentTypeError("expected NAME=ENV, using 1-48 letters, digits, dots, _ or - per label")
    return name, environment


def serve(build, directory, port, nodes):
    for name in ("platformd", "taskctl", "platform_worker", "platform_regression"):
        if not (build / name).is_file():
            raise SystemExit(f"Missing {build / name}. Build the full project first.")

    stopping = False

    def stop(_number, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    # Only diagnostic output is temporary. MySQL uses the same directory on every run.
    with LocalMysql(directory) as database, TemporaryDirectory() as temp, ExitStack() as stack:
        server, bound, ctl = start_server(stack, build, database, Path(temp) / "platformd.log", port)
        previous = ctl("list")
        workers = {}
        for index, (name, environment) in enumerate(nodes):
            log = Path(temp) / f"worker-{index}.log"
            process = start_worker(stack, build, bound, name, environment, log)
            workers[name] = (process, log)
            print(f"Worker {name} environment={environment} pid={process.pid}")
        print(f"MySQL socket: {database.socket}")
        print(previous.rstrip() or "No previous tasks.")
        print(f"Ready on 127.0.0.1:{bound} (Ctrl+C to stop)", flush=True)
        while not stopping:
            for process in (database.process, server):
                if process.poll() is not None:
                    raise RuntimeError(f"{process.args[0]} exited with code {process.returncode}")
            # Losing a worker must not stop the scheduler or its other workers.
            for name, (process, log) in list(workers.items()):
                if process.poll() is not None:
                    print(f"Worker {name} exited ({process.returncode}). {len(workers)-1} local workers remain.",
                          file=sys.stderr, flush=True)
                    with log.open("rb") as stream:
                        stream.seek(max(0, log.stat().st_size - 1000))
                        print(stream.read().decode(errors="replace"), file=sys.stderr)
                    del workers[name]
            time.sleep(0.2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    parser.add_argument("--dir", type=Path, default=Path.home() / ".local/state/distributed-task-platform/step4/mysql")
    parser.add_argument("--port", type=int, default=7404)
    parser.add_argument("--worker", action="append", type=worker_spec, metavar="NAME=ENV",
                        help="repeat for multiple workers (default: worker-a=linux)")
    options = parser.parse_args()
    if not 0 <= options.port <= 65535:
        parser.error("port must be between 0 and 65535")
    nodes = options.worker or [("worker-a", "linux")]
    if len({name for name, _ in nodes}) != len(nodes):
        parser.error("worker names must be unique")
    serve(options.build.resolve(), options.dir, options.port, nodes)
