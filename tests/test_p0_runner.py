"""Gate G0.1: environment check and self-tests of the gate runner (DEVELOPMENT_PLAN.md §10 P0, §11).

Every later gate is judged by tests/run_gate.py, so the runner itself must be
shown to fail when it should: failing tests, hangs, unclosed sockets, flaky
tests, @expectedFailure, missing gate IDs and empty runs. Each test writes a small
throwaway test suite into a temporary folder and runs the real runner on it in
a subprocess.
"""

import subprocess
import sys
import textwrap
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.helpers import slow

ROOT = Path(__file__).resolve().parent.parent


class TestEnvironment(unittest.TestCase):

    def test_python_version(self):
        """G0.1: Python is 3.10 or newer (plan §2 environment)."""
        self.assertGreaterEqual(sys.version_info[:2], (3, 10))

    def test_required_modules_import(self):
        """G0.1: tkinter and matplotlib import (plan P0)."""
        import tkinter  # noqa: F401
        import matplotlib  # noqa: F401


class TestGateRunner(unittest.TestCase):

    def run_gate(self, files: dict[str, str], *extra: str, timeout: float = 120) -> subprocess.CompletedProcess:
        """Write `files` into a temp folder and run the real gate runner on it."""
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        for name, body in files.items():
            (Path(tmp.name) / name).write_text(textwrap.dedent(body), encoding="utf-8")
        cmd = [sys.executable, "-m", "tests.run_gate", "--start-dir", tmp.name, *extra]
        return subprocess.run(cmd, cwd=ROOT, capture_output=True, timeout=timeout,
                              encoding="utf-8", errors="replace")

    def assertGate(self, proc, passed: bool, *must_contain: str):
        out = proc.stdout + proc.stderr
        self.assertEqual(proc.returncode == 0, passed, f"unexpected exit code {proc.returncode}:\n{out}")
        self.assertIn("GATE RESULT: PASS" if passed else "GATE RESULT: FAIL", out)
        for text in must_contain:
            self.assertIn(text, out)

    def test_passing_suite(self):
        """G0.1: a correct suite gives exit code 0, GATE RESULT: PASS and the right test count."""
        proc = self.run_gate({"test_ok.py": '''
            import unittest
            class T(unittest.TestCase):
                def test_a(self):
                    """G9.1: a"""
                def test_b(self):
                    """G9.2: b"""
        '''})
        self.assertGate(proc, True, "ran=2 failures=0 errors=0", "Python  :", "Command :")

    def test_failing_suite(self):
        """G0.1: one failing assertion makes the whole gate FAIL with a non-zero exit code."""
        proc = self.run_gate({"test_bad.py": '''
            import unittest
            class T(unittest.TestCase):
                def test_ok(self):
                    """G9.1: fine"""
                def test_wrong(self):
                    """G9.2: wrong"""
                    self.assertEqual(1, 2)
        '''})
        self.assertGate(proc, False, "failures=1")

    def test_import_error_is_reported(self):
        """G0.1: a test file that cannot be imported fails the gate and shows the import error."""
        proc = self.run_gate({"test_broken.py": "import module_that_does_not_exist_xyz\n"})
        self.assertGate(proc, False, "module_that_does_not_exist_xyz")

    def test_hung_test_times_out(self):
        """G0.1: a hung test is stopped after --timeout and reported as TIMEOUT with thread stacks."""
        proc = self.run_gate({"test_hang.py": '''
            import threading, unittest
            class T(unittest.TestCase):
                def test_hang(self):
                    """G9.1: never finishes"""
                    threading.Event().wait()
        '''}, "--timeout", "2", timeout=60)
        self.assertGate(proc, False, "TIMEOUT", "Timeout (", "test_hang")

    def test_unclosed_socket_is_an_error(self):
        """G0.1: a test that leaves a socket open is marked as an error (ResourceWarning)."""
        proc = self.run_gate({"test_leak.py": '''
            import socket, unittest
            class T(unittest.TestCase):
                def test_leaks_socket(self):
                    """G9.1: forgets to close a socket"""
                    s = socket.socket()
                    s.bind(("127.0.0.1", 0))
                    del s
        '''})
        self.assertGate(proc, False, "ResourceWarning", "errors=1")

    def test_closed_socket_is_fine(self):
        """G0.1: the same test with the socket closed passes (no false leak reports)."""
        proc = self.run_gate({"test_noleak.py": '''
            import socket, unittest
            class T(unittest.TestCase):
                def test_closes_socket(self):
                    """G9.1: closes its socket"""
                    with socket.socket() as s:
                        s.bind(("127.0.0.1", 0))
        '''})
        self.assertGate(proc, True, "ran=1 failures=0 errors=0")

    @slow
    def test_repeat_catches_flaky_test(self):
        """G0.1: --repeat 3 catches a test that fails only on its 2nd run and stops there."""
        proc = self.run_gate({"test_flaky.py": '''
            import unittest
            from pathlib import Path
            COUNTER = Path(__file__).with_name("runs.txt")
            class T(unittest.TestCase):
                def test_flaky(self):
                    """G9.1: fails on the second run only"""
                    n = int(COUNTER.read_text()) + 1 if COUNTER.exists() else 1
                    COUNTER.write_text(str(n))
                    self.assertNotEqual(n, 2, "flaky failure")
        '''}, "--repeat", "3")
        self.assertGate(proc, False, "Run 1/3: PASS", "Run 2/3: FAIL", "Stopped after run 2 of 3", "(1/3 runs passed)")
        self.assertNotIn("Run 3/3", proc.stdout)

    def test_expected_failure_not_allowed(self):
        """G0.1: @expectedFailure makes the gate FAIL (tests may not be switched off this way)."""
        proc = self.run_gate({"test_xfail.py": '''
            import unittest
            class T(unittest.TestCase):
                @unittest.expectedFailure
                def test_x(self):
                    """G9.1: switched off"""
                    self.assertEqual(1, 2)
        '''})
        self.assertGate(proc, False, "expectedFailure")

    def test_missing_gate_id_rejected(self):
        """G0.1: a test without a gate ID in its docstring makes the gate FAIL and is named."""
        proc = self.run_gate({"test_noid.py": '''
            import unittest
            class T(unittest.TestCase):
                def test_has_id(self):
                    """G9.1: fine"""
                def test_no_id(self):
                    """forgot the gate ID"""
        '''})
        self.assertGate(proc, False, "test_no_id", "no gate ID")

    def test_zero_tests_is_not_a_pass(self):
        """G0.1: a run that executes zero tests is a FAIL, not an empty pass."""
        proc = self.run_gate({"test_ok.py": '''
            import unittest
            class T(unittest.TestCase):
                def test_a(self):
                    """G9.1: a"""
        '''}, "--only", "G8")
        self.assertGate(proc, False, "no tests ran")

    def test_only_filter(self):
        """G0.1: --only G9 runs G9.x but not G90.x; --only G9.2 runs exactly one test."""
        files = {"test_ids.py": '''
            import unittest
            class T(unittest.TestCase):
                def test_a(self):
                    """G9.1: a"""
                def test_b(self):
                    """G9.2: b"""
                def test_c(self):
                    """G90.1: c"""
        '''}
        self.assertGate(self.run_gate(files, "--only", "G9"), True, "ran=2 ")
        self.assertGate(self.run_gate(files, "--only", "G9.2"), True, "ran=1 ")
        self.assertGate(self.run_gate(files, "--only", "G90"), True, "ran=1 ")

    def test_fast_skips_slow_tests(self):
        """G0.1: --fast skips @slow tests; without --fast they run."""
        files = {"test_speed.py": '''
            import unittest
            from tests.helpers import slow
            class T(unittest.TestCase):
                def test_quick(self):
                    """G9.1: quick"""
                @slow
                def test_long(self):
                    """G9.2: long"""
        '''}
        self.assertGate(self.run_gate(files, "--fast"), True, "ran=2 failures=0 errors=0 skipped=1")
        self.assertGate(self.run_gate(files), True, "ran=2 failures=0 errors=0 skipped=0")

    def test_bad_arguments_rejected(self):
        """G0.1: invalid --repeat, --timeout and --only values are refused."""
        for args in (["--repeat", "0"], ["--timeout", "-1"], ["--only", "7"], ["--only", "G7.x"]):
            with self.subTest(args=args):
                proc = subprocess.run([sys.executable, "-m", "tests.run_gate", *args], cwd=ROOT,
                                      capture_output=True, timeout=60, encoding="utf-8", errors="replace")
                self.assertNotEqual(proc.returncode, 0)


if __name__ == "__main__":
    unittest.main()
