"""Lifecycle helpers shared by the local RPC demos."""

from contextlib import contextmanager
import re
import subprocess
import time


class TaskClient:
    """Exercise the same taskctl binary a user runs in a terminal."""

    def __init__(self, build, port):
        self.command = [build / "taskctl", "127.0.0.1", port]

    def __call__(self, *args):
        result = subprocess.run([*self.command, *args], text=True, capture_output=True, timeout=10)
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
        return result.stdout

    def submit(self, environment, template="rpc-regression"):
        result = self("submit", environment, template)
        match = re.fullmatch(r"task=(\d+) attempt=(\d+)\s*", result)
        if not match:
            raise AssertionError(result)
        return match.groups()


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


def start_server(stack, build, database, trace, port=0, pool=4):
    """Start platformd on loopback. Port zero lets Linux allocate a free port."""
    command = [build / "platformd", database.socket, str(port), "5", "127.0.0.1", "2", str(pool)]
    server = stack.enter_context(managed_process(command, trace))

    def ready():
        if server.poll() is not None:
            raise RuntimeError("platformd exited during startup")
        return re.search(r"platformd 127\.0\.0\.1:(\d+) lease=", trace.read_text())

    bound = until(ready).group(1)
    return server, bound, TaskClient(build, bound)


def start_worker(stack, build, port, name, environment, log):
    command = [build / "platform_worker", "127.0.0.1", port, name, environment]
    return stack.enter_context(managed_process(command, log))
