#!/usr/bin/env python3
"""Fault injection against a private coordinator, TCP relay and MySQL instance."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
import re
import socket
import socketserver
from tempfile import TemporaryDirectory
import threading

from demo_helpers import managed_process, start_server, start_worker, until
from local_mysql import LocalMysql, ROOT
from run_multi_worker import require, wait_state


def check_pool(db, ctl, stack, work):
    jobs = [ctl.submit("pool") for _ in range(2)]

    def sql(statement):
        return db.mysql(statement, "taskplatform").stdout.splitlines()[1:]

    def sleeping():
        ids = sql("SELECT ID FROM information_schema.processlist WHERE DB='taskplatform' AND STATE='User sleep'")
        return ids if len(ids) == 2 else None

    # Both inserts have written their comment and are now waiting in the event trigger.
    sql("CREATE TRIGGER stall_event BEFORE INSERT ON task_events FOR EACH ROW DO SLEEP(1.6)")
    try:
        with ThreadPoolExecutor(2) as executor:
            writes = [executor.submit(ctl, "comment", attempt, "probe", "held") for _, attempt in jobs]
            ids = until(sleeping, timeout=4)
            require("state=QUEUED" in ctl("status", jobs[0][0]), "read blocked behind writes")
            require(sleeping(), "the read did not complete concurrently")
            sql(f"KILL CONNECTION {int(ids[0])}")
            failures = [str(f.exception()) for f in writes if f.exception()]
            require(len(failures) == 1 and failures[0].startswith("INTERNAL:"), failures)
    finally:
        sql("DROP TRIGGER stall_event")
    require(sql("SELECT COUNT(*) FROM comments") == ["1"], "partial write survived a killed connection")
    require(sql("SELECT COUNT(*) FROM task_events WHERE comment_id IS NOT NULL") == ["1"],
            "partial event survived a killed connection")
    print("PASS two simultaneous transactions, independent read, one killed session rolled back", flush=True)

    task, attempt = jobs[0]
    live = work / "feed.log"
    stack.enter_context(managed_process([*ctl.command, "follow", task], live))
    until(lambda: "QUEUED" in live.read_text())
    with ThreadPoolExecutor(8) as executor:
        list(executor.map(lambda i: ctl("comment", attempt, "writer", f"parallel-{i}"), range(32)))
    history = ctl("events", task)
    require(sorted(map(int, re.findall(r"parallel-(\d+)", history))) == list(range(32)), history)
    until(lambda: live.read_text() == history)
    require(sql("SELECT COUNT(*) FROM information_schema.processlist "
                "WHERE DB='taskplatform' AND ID<>CONNECTION_ID()") == ["4"], "pool did not restore capacity")
    print("PASS all four sessions restored, 32 concurrent comments match live feed and replay", flush=True)


def read_frame(stream):
    header = stream.read(4)
    if len(header) != 4:
        return None
    size = int.from_bytes(header, "big")
    require(size <= 256 * 1024, "invalid RPC frame")
    payload = stream.read(size)
    require(len(payload) == size, "incomplete frame")
    return header + payload


class Relay(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, port):
        super().__init__(("127.0.0.1", 0), Forward)
        self.port = int(port)
        self.lost = threading.Event()
        self.rejected = threading.Event()
        self.online = threading.Event()


class Forward(socketserver.BaseRequestHandler):
    def handle(self):
        relay = self.server
        if relay.lost.is_set() and not relay.online.is_set():
            relay.rejected.set()
            return
        try:
            self.request.settimeout(6)
            with socket.create_connection(("127.0.0.1", relay.port), 6) as upstream, \
                    upstream.makefile("rb") as replies, self.request.makefile("rb") as requests:
                while request := read_frame(requests):
                    upstream.sendall(request)
                    reply = read_frame(replies)
                    if reply is None:
                        return
                    if not relay.lost.is_set():
                        # The first worker call is CLAIM. Lose its reply after commit.
                        relay.lost.set()
                        return
                    self.request.sendall(reply)
        except OSError:
            return  # The worker or server closed its side of this test connection.


def check_network(db, ctl, stack, work, server, port, build):
    task, attempt = ctl.submit("bridge")
    relay = stack.enter_context(Relay(port))
    thread = threading.Thread(target=relay.serve_forever, daemon=True)
    thread.start()
    stack.callback(thread.join, 3)
    stack.callback(relay.shutdown)
    log = work / "worker.log"
    worker = start_worker(stack, build, str(relay.server_address[1]), "bridge-1", "bridge", log)
    require(relay.lost.wait(5), "no assignment reply to drop")
    require(f"attempt={attempt} state=RUNNING worker=bridge-1" in ctl("status", task), "claim was not durable")
    require(relay.rejected.wait(3), "worker did not retry during outage")
    require("claimed task=" not in log.read_text(), "worker executed before receiving assignment")
    # Crash only the private test coordinator; bind the same port on restart.
    server.kill()
    server.wait(timeout=5)
    _, _, ctl = start_server(stack, build, db, work / "restart.log", port)
    relay.online.set()
    wait_state(ctl, task, attempt, "SUCCEEDED", "bridge-1")
    require(worker.poll() is None and log.read_text().count("claimed task=") == 1, "duplicate execution")
    require(ctl("logs", attempt).count("PASS echo payload") == 6, "incorrect regression output")
    history = ctl("events", task)
    require(re.findall(r" state=(\w+)", history) == ["QUEUED", "RUNNING", "SUCCEEDED"], history)
    print("PASS lost CLAIM response, TCP outage, coordinator SIGKILL, same attempt completed once", flush=True)


def run(build, work):
    with LocalMysql(work / "mysql") as db, ExitStack() as stack:
        server, port, ctl = start_server(stack, build, db, work / "server.log", pool=4)
        with ExitStack() as readers:
            check_pool(db, ctl, readers, work)
        check_network(db, ctl, stack, work, server, port, build)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    opts = parser.parse_args()
    with TemporaryDirectory(prefix="task-faults-", dir="/tmp") as tmp:
        run(opts.build.resolve(), Path(tmp))
