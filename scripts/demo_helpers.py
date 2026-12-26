"""Lifecycle helpers shared by the local RPC demos."""

from contextlib import contextmanager
import subprocess
import time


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
