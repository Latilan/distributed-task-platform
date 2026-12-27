#!/usr/bin/env python3
"""Exercise task feeds with two independent chat clients and a real coordinator restart."""

import argparse
from contextlib import ExitStack
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
import time

from demo_helpers import managed_process, start_server, start_worker, until
from local_mysql import LocalMysql, ROOT


def require(condition, detail):
    if not condition:
        raise AssertionError(detail)


class Chat:
    def __init__(self, stack, work, ctl, task, name):
        self.output = work / f"{name}.out"
        self.errors = work / f"{name}.err"
        self.process = stack.enter_context(subprocess.Popen(
            [*ctl.command, "chat", task, name], stdin=subprocess.PIPE, text=True,
            stdout=stack.enter_context(self.output.open("w")), stderr=stack.enter_context(self.errors.open("w"))))
        stack.callback(self.stop)
        self.wait("Chat as", self.errors)

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()

    def send(self, line):
        self.process.stdin.write(line + "\n")
        self.process.stdin.flush()

    def wait(self, phrase, path=None):
        def received():
            require(self.process.poll() is None, self.errors.read_text())
            return phrase in (path or self.output).read_text()
        until(received)


def check_rollback(database, ctl, task, attempt):
    history = ctl("events", task)
    before = ctl("comments", attempt)
    database.mysql("""CREATE TRIGGER reject_event BEFORE INSERT ON task_events
                      FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='test event rollback'""",
                   database="taskplatform")
    try:
        ctl("comment", attempt, "tester", "must roll back")
    except RuntimeError as error:
        require("INTERNAL" in str(error), error)
    else:
        raise AssertionError("injected event failure did not reject the comment")
    finally:
        database.mysql("DROP TRIGGER reject_event", database="taskplatform")
    require(ctl("comments", attempt) == before and ctl("events", task) == history, "partial comment commit")
    print("PASS comment and notification rolled back together", flush=True)


def run(build, work):
    with LocalMysql(work / "mysql") as database, ExitStack() as stack:
        server, port, ctl = start_server(stack, build, database, work / "first.log")
        task, first = ctl.submit("linux")
        other, unrelated = ctl.submit("other")
        check_rollback(database, ctl, task, first)
        alice = Chat(stack, work, ctl, task, "alice")
        bob = Chat(stack, work, ctl, task, "bob")
        ctl("comment", unrelated, "eve", "different task")
        started = time.monotonic()
        alice.send("请帮忙检查回归测试")
        bob.wait("[alice] 请帮忙检查回归测试")
        print(f"PASS live comment observed in {(time.monotonic()-started)*1000:.0f} ms (one sample)", flush=True)

        # A private copy without the regression binary deterministically fails with exit 127.
        missing = work / "worker-without-test"
        shutil.copy2(build / "platform_worker", missing)
        with managed_process([missing, "127.0.0.1", port, "incomplete", "linux"], work / "failure.log"):
            alice.wait("state=FAILED worker=incomplete exit=127")
            bob.wait("state=FAILED worker=incomplete exit=127")
        checkpoint = ctl("events", task)
        cursor = checkpoint.splitlines()[-1].split()[0].split("=")[1]
        require("platform_regression" in checkpoint and " log=" in checkpoint, checkpoint)

        server.terminate()
        server.wait(timeout=5)
        for client in (alice, bob):
            client.wait(f"reconnecting after event={cursor}", client.errors)
        _, _, ctl = start_server(stack, build, database, work / "second.log", port)
        follower = work / "follow.log"
        stack.enter_context(managed_process([*ctl.command, "follow", task, cursor], follower))
        bob.send("缺少测试程序，换节点重跑")
        alice.wait("[bob] 缺少测试程序，换节点重跑")
        print("PASS both chat clients survived the coordinator restart", flush=True)

        retry = ctl("retry", task)
        match = re.fullmatch(rf"task={task} attempt=(\d+)\s*", retry)
        require(match and match.group(1) != first, retry)
        second = match.group(1)
        start_worker(stack, build, port, "healthy", "linux", work / "healthy.log")
        for client in (alice, bob):
            client.wait("state=SUCCEEDED worker=healthy exit=0")
        ctl("comment", first, "reviewer", "旧执行的补充说明")
        alice.wait("旧执行的补充说明")
        alice.send("重跑通过")
        bob.wait("[alice] 重跑通过")
        require("重跑通过" in ctl("comments", second) and "重跑通过" not in ctl("comments", first),
                "late comment redirected chat to an old attempt")

        for index in range(12):
            ctl("comment", second, "reviewer", f"page-test-{index}")
        history = ctl("events", task)
        for client in (alice, bob):
            client.wait("page-test-11")
            client.send("/quit")
            require(client.process.wait(timeout=6) == 0, client.errors.read_text())
            require(client.output.read_text() == history, "live feed differs from replay")

        ids = [int(x) for x in re.findall(r"^event=(\d+)", history, re.M)]
        require(ids == sorted(set(ids)) and len(ids) > 16, history)
        require(history == checkpoint + ctl("events", task, cursor), "cursor gap or replay")
        until(lambda: "page-test-11" in follower.read_text())
        require(history == checkpoint + follower.read_text(), "resumed follow diverged from replay")
        require(ctl("events", task, str(ids[-1])) == "", "unexpected duplicate at tail")
        require("different task" not in history and history.count("state=QUEUED") == 2, history)
        require(re.findall(r" state=(\w+)", history) ==
                ["QUEUED", "RUNNING", "FAILED", "QUEUED", "RUNNING", "SUCCEEDED"], history)
        try:
            ctl("events", other, cursor)
        except RuntimeError as error:
            require("INVALID" in str(error), error)
        else:
            raise AssertionError("cross-task cursor accepted")
        for line in history.splitlines():
            if "page-test-" not in line:
                print(line)
        print(f"PASS task collaboration: {len(ids)} ordered events, two matching readers, isolated retry and replay")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    options = parser.parse_args()
    with TemporaryDirectory(prefix="task-chat-", dir="/tmp") as directory:
        run(options.build.resolve(), Path(directory))
