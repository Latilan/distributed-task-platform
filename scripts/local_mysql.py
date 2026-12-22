#!/usr/bin/env python3
"""Start a dedicated MySQL instance on a private Unix socket for this project."""

import argparse
import os
from pathlib import Path
import signal
import subprocess
import time


ROOT = Path(__file__).resolve().parents[1]


class LocalMysql:
    def __init__(self, directory):
        self.directory = Path(directory).expanduser().resolve()
        self.data = self.directory / "data"
        self.socket = self.directory / "mysql.sock"
        self.error_log = self.directory / "mysql.log"
        self.ready_marker = self.directory / "initialized"
        self.process = None

    def __enter__(self):
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.directory.stat().st_uid != os.getuid() or self.directory.stat().st_mode & 0o077:
            raise RuntimeError("MySQL directory must be owned by you and mode 0700")
        if not self.ready_marker.is_file():
            self.data.mkdir(mode=0o700, exist_ok=True)
            if any(self.data.iterdir()):
                raise RuntimeError(f"Database directory is nonempty without an initialization marker: {self.data}")
            subprocess.run(
                ["mysqld", "--no-defaults", "--initialize-insecure",
                 f"--datadir={self.data}", f"--log-error={self.error_log}"],
                check=True, timeout=90,
            )
            self.ready_marker.touch(mode=0o600)
        if self.socket.exists():
            raise RuntimeError(f"MySQL socket already exists at {self.socket}")
        self.process = subprocess.Popen([
            "mysqld", "--no-defaults", "--skip-networking", "--mysqlx=OFF",
            "--secure-file-priv=NULL", "--performance-schema=OFF",
            f"--datadir={self.data}", f"--socket={self.socket}",
            f"--pid-file={self.directory / 'mysql.pid'}", f"--log-error={self.error_log}",
        ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 30
            while self.process.poll() is None and time.monotonic() < deadline:
                if self.socket.exists() and self.mysql("SELECT 1", check=False).returncode == 0:
                    break
                time.sleep(0.15)
            else:
                raise RuntimeError(f"MySQL did not start. See {self.error_log}")
            self.mysql("CREATE DATABASE IF NOT EXISTS taskplatform CHARACTER SET utf8mb4")
            self.mysql((ROOT / "sql/schema.sql").read_text(encoding="utf-8"), database="taskplatform")
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def mysql(self, sql, database=None, check=True):
        command = ["mysql", "--no-defaults", "--protocol=socket", "--user=root", f"--socket={self.socket}"]
        if database:
            command.append(database)
        try:
            return subprocess.run(command, input=sql, text=True, check=check, timeout=6, capture_output=True)
        except subprocess.CalledProcessError as error:
            raise RuntimeError(error.stderr.strip()) from error

    def __exit__(self, *_exc):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser()
    default = Path.home() / ".local/state/distributed-task-platform/mysql"
    parser.add_argument("--dir", type=Path, default=default)
    options = parser.parse_args()

    def stop(_number, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    try:
        with LocalMysql(options.dir) as database:
            print(f"MySQL ready. Socket: {database.socket}", flush=True)
            return database.process.wait()
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
