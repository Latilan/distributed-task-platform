#!/usr/bin/env python3
"""Start a persistent local MySQL instance, coordinator and one Linux worker."""

import argparse
from contextlib import ExitStack
from pathlib import Path
import signal
from tempfile import TemporaryDirectory
import time

from demo_helpers import managed_process, start_server
from local_mysql import LocalMysql, ROOT


def serve(build, directory, port):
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
        worker = stack.enter_context(managed_process(
            [build / "platform_worker", "127.0.0.1", bound, "worker-a", "linux"],
            Path(temp) / "worker.log"))
        print(f"MySQL socket: {database.socket}")
        print(previous.rstrip() or "No previous tasks.")
        print(f"Ready on 127.0.0.1:{bound} (Ctrl+C to stop)", flush=True)
        while not stopping:
            for process in (database.process, server, worker):
                if process.poll() is not None:
                    raise RuntimeError(f"{process.args[0]} exited with code {process.returncode}")
            time.sleep(0.2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    parser.add_argument("--dir", type=Path, default=Path.home() / ".local/state/distributed-task-platform/step4/mysql")
    parser.add_argument("--port", type=int, default=7404)
    options = parser.parse_args()
    if not 0 <= options.port <= 65535:
        parser.error("port must be between 0 and 65535")
    serve(options.build.resolve(), options.dir, options.port)
