"""End-to-end checks for the standalone runner. No database or server required."""

import subprocess
import sys
import unittest


class LocalTaskTest(unittest.TestCase):
    def run_task(self, expected, *args):
        result = subprocess.run([runner, *args], capture_output=True, timeout=5)
        self.assertEqual(result.returncode, expected, result.stderr)
        state = "SUCCESS" if expected == 0 else "FAILED"
        self.assertRegex(result.stderr.decode(), rf"^\[local_task\] {state} exit={expected} elapsed_ms=\d+\n$")
        return result.stdout

    def test_literal_arguments(self):
        arg = "two words; $HOME"
        self.assertEqual(self.run_task(0, "/usr/bin/printf", "%s", arg), arg.encode())

    def test_both_streams_and_nonzero_exit(self):
        script = "import os; os.write(1, b'out'); os.write(2, b'err'); os._exit(7)"
        self.assertEqual(self.run_task(7, sys.executable, "-c", script), b"outerr")

    def test_large_binary_output(self):
        script = "import sys; sys.stdout.buffer.write(bytes(range(256)) * 8192)"
        output = self.run_task(0, sys.executable, "-c", script)
        self.assertEqual(output, bytes(range(256)) * 8192)

    def test_pipe_closed_before_exit(self):
        script = "import os, time; os.close(1); os.close(2); time.sleep(0.05); os._exit(3)"
        self.assertEqual(self.run_task(3, sys.executable, "-c", script), b"")

    def test_signal(self):
        self.run_task(143, sys.executable, "-c", "import os, signal; os.kill(os.getpid(), signal.SIGTERM)")

    def test_missing_program(self):
        path = "/missing/local-task-test-program"
        self.assertIn(path.encode(), self.run_task(127, path))


if __name__ == "__main__":
    runner = sys.argv.pop(1)
    unittest.main()
