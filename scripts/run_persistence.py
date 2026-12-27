#!/usr/bin/env python3
"""Exercise MySQL rollback and restart recovery in an isolated step 4 database."""

import argparse
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

from demo_helpers import managed_process, start_server, until
from local_mysql import LocalMysql, ROOT


def sql(database, statement):
    return database.mysql(statement, database="taskplatform").stdout


def history(database):
    return sql(database, (ROOT / "sql/task_history.sql").read_text(encoding="utf-8"))


def expect_internal(ctl, *args):
    try:
        ctl(*args)
    except RuntimeError as error:
        if not str(error).startswith("INTERNAL:"):
            raise
    else:
        raise AssertionError(f"{args} unexpectedly succeeded")


def check_rollback(database, ctl, trace):
    # This trigger only exists in the temporary instance created by this script.
    before = history(database)
    sql(database, """CREATE TRIGGER step4_reject_attempt BEFORE INSERT ON attempts
                     FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='step4 rollback probe'""")
    try:
        expect_internal(ctl, "submit", "rollback-probe")
        if "step4 rollback probe" not in trace.read_text() or history(database) != before:
            raise AssertionError("failed attempt insert did not roll back its parent task")
    finally:
        sql(database, "DROP TRIGGER step4_reject_attempt")
    print("PASS failed attempt insert rolled back the task", flush=True)


def completed(ctl, task, attempt, worker):
    streamed = ctl("watch", task)
    status = ctl("status", task)
    logs = ctl("logs", attempt)
    if f"attempt={attempt} state=SUCCEEDED worker={worker} exit=0" not in status:
        raise AssertionError(status)
    if logs != streamed or "PASS echo payload 65536 bytes" not in logs:
        raise AssertionError("log data missing or different from watch output")
    return status, logs


def run(build, work):
    directory = work / "mysql"
    server_log = work / "server.log"
    worker_log = work / "worker.log"
    with ExitStack() as services:
        with LocalMysql(directory) as database:
            server, port, ctl = start_server(services, build, database, server_log)
            task, attempt = ctl.submit("linux")
            waiting, pending = ctl.submit("later")
            worker = services.enter_context(managed_process(
                [build / "platform_worker", "127.0.0.1", port, "worker-a", "linux"], worker_log))
            result, logs = completed(ctl, task, attempt, "worker-a")
            queued = ctl("status", waiting)
            if f"attempt={pending} state=QUEUED" not in queued:
                raise AssertionError(queued)
            ctl("comment", attempt, "dev", "步骤 4：回归测试通过")
            comments = ctl("comments", attempt)
            events = ctl("events", task)
            if "回归测试通过" not in comments:
                raise AssertionError(comments)
            before = history(database)
            print("Before restart\n" + before, flush=True)
            check_rollback(database, ctl, server_log)

        # Leave platformd and the worker running while the private mysqld is down.
        expect_internal(ctl, "list")
        until(lambda: "CLAIM: INTERNAL:" in worker_log.read_text())
        with LocalMysql(directory) as database:
            last_seen = "SELECT last_seen FROM workers WHERE name='worker-a'"
            seen = sql(database, last_seen)
            until(lambda: sql(database, last_seen) != seen)
            if worker.poll() is not None or history(database) != before or ctl("status", task) != result:
                raise AssertionError("live coordinator or worker did not recover after MySQL restart")
            print("PASS MySQL restarted, original coordinator and worker reconnected", flush=True)

            # Simulate abrupt loss of our private coordinator after acknowledged writes.
            server.kill()
            server.wait(timeout=5)
            services.close()
            with ExitStack() as restarted:
                _, port, ctl = start_server(restarted, build, database, work / "restart.log")
                if ctl("status", task) != result or ctl("status", waiting) != queued:
                    raise AssertionError("status, IDs or timestamps changed after coordinator restart")
                if ctl("logs", attempt) != logs or ctl("comments", attempt) != comments:
                    raise AssertionError("persisted log or comment mismatch")
                if ctl("events", task) != events:
                    raise AssertionError("event history changed during database or server restart")
                print("PASS coordinator restart preserved queue, result, logs and comments", flush=True)
                restarted.enter_context(managed_process(
                    [build / "platform_worker", "127.0.0.1", port, "worker-b", "later"],
                    work / "recovery-worker.log"))
                completed(ctl, waiting, pending, "worker-b")
                after = history(database)
                if len(after.splitlines()) != 3 or after.count("SUCCEEDED") != 2:
                    raise AssertionError(after)
                print("After recovery\n" + after, flush=True)
                print("PASS MySQL persistence: queued attempt completed without resubmission")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    options = parser.parse_args()
    with TemporaryDirectory(prefix="task-persistence-", dir="/tmp") as directory:
        run(options.build.resolve(), Path(directory))
