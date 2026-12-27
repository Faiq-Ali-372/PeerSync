"""Phase-gate test runner (DEVELOPMENT_PLAN.md §11).

    py -m tests.run_gate                 whole suite once
    py -m tests.run_gate --fast          skip tests marked @slow
    py -m tests.run_gate --repeat 5      whole suite 5 times; stop at the first failing run
    py -m tests.run_gate --only G7       only tests whose docstring starts with G7.<n>
    py -m tests.run_gate --only G7.2     only test G7.2

Stricter than plain unittest:

- Each repeat runs in a fresh child process, so one run cannot leak state into the next.
- Per-test timeout: a hung test makes faulthandler print every thread's stack and
  end the run, which is reported as TIMEOUT.
- Unclosed sockets and files are errors. Python reports them as ResourceWarning,
  usually from a destructor where an exception cannot propagate (so even
  `-W error::ResourceWarning` only prints them). The child collects them and
  marks the test that was running as an error.
- @expectedFailure is not allowed (CLAUDE.md §6), and neither is a run with zero tests.
- Every test's docstring must start with its gate ID, for example "G7.2: ...".
"""

import argparse
import datetime
import faulthandler
import gc
import os
import platform
import re
import subprocess
import sys
import time
import unittest
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TESTS_DIR = ROOT / "tests"
FAST_ENV = "PEERSYNC_FAST"                     # same name as tests.helpers.FAST_ENV
RESULT_MARKER = "GATE-CHILD-RESULT"
EXIT_MISSING_IDS = 3
GATE_ID_RE = re.compile(r"^\s*(G\d+\.\d+)(?![\d.])")   # "G7.2: ..." -> "G7.2"
FAULTHANDLER_TIMEOUT_RE = re.compile(r"Timeout \(\d+:\d{2}:\d{2}(\.\d+)?\)!")


# ---------------------------------------------------------------- child process

class ResourceLeakError(Exception):
    """A test left a socket or file open (ResourceWarning) or triggered an unraisable error."""


def gate_id(test: unittest.TestCase) -> str | None:
    doc = getattr(test, "_testMethodDoc", None) or ""
    m = GATE_ID_RE.match(doc)
    return m.group(1) if m else None


def matches_only(test_id: str, only: list[str]) -> bool:
    # "G7" matches G7.1, G7.2 ... but not G70.1; "G7.2" matches only G7.2.
    return any(test_id == o or test_id.startswith(o + ".") for o in only)


def flatten(suite: unittest.TestSuite):
    for item in suite:
        if isinstance(item, unittest.TestSuite):
            yield from flatten(item)
        else:
            yield item


def is_load_failure(test: unittest.TestCase) -> bool:
    # unittest turns import errors in test files into _FailedTest objects; keep them
    # so the real import error is reported instead of a "missing gate ID" message.
    return type(test).__name__ == "_FailedTest"


class GateResult(unittest.TextTestResult):
    timeout_s: float = 60.0
    leaks: list[str] = []

    def startTest(self, test):
        super().startTest(test)
        self.stream.flush()
        faulthandler.dump_traceback_later(self.timeout_s, exit=True)

    def stopTest(self, test):
        faulthandler.cancel_dump_traceback_later()
        gc.collect()                       # make unreferenced sockets/files emit their warnings now
        if self.leaks:
            details = "\n".join(self.leaks)
            self.leaks.clear()
            try:
                raise ResourceLeakError("resource leak during this test:\n" + details)
            except ResourceLeakError:
                self.addError(test, sys.exc_info())
        super().stopTest(test)


def child_main(args: argparse.Namespace) -> int:
    leaks: list[str] = []

    def collect_warning(message, category, filename, lineno, file=None, line=None):
        if issubclass(category, ResourceWarning):
            leaks.append(f"ResourceWarning: {message}")
        else:
            sys.stderr.write(warnings.formatwarning(message, category, filename, lineno, line))

    def collect_unraisable(info):
        leaks.append(f"unraisable {info.exc_type.__name__}: {info.exc_value} (in {info.object!r})")

    warnings.simplefilter("always", ResourceWarning)
    warnings.showwarning = collect_warning
    sys.unraisablehook = collect_unraisable

    start_dir = Path(args.start_dir).resolve()
    top_dir = Path(args.top_dir).resolve() if args.top_dir else (
        ROOT if start_dir == TESTS_DIR else start_dir)
    suite = unittest.TestLoader().discover(str(start_dir), pattern="test_*.py", top_level_dir=str(top_dir))
    tests = list(flatten(suite))

    missing = [t.id() for t in tests if not is_load_failure(t) and gate_id(t) is None]
    if missing:
        print("These tests have no gate ID at the start of their docstring "
              "(plan §11 requires e.g. \"\"\"G7.2: ...\"\"\"):")
        for name in missing:
            print("  ", name)
        return EXIT_MISSING_IDS

    if args.only:
        tests = [t for t in tests if is_load_failure(t) or matches_only(gate_id(t), args.only)]

    GateResult.timeout_s = args.timeout
    GateResult.leaks = leaks
    runner = unittest.TextTestRunner(stream=sys.stdout, verbosity=2, resultclass=GateResult)
    result = runner.run(unittest.TestSuite(tests))

    problems = []
    if result.testsRun == 0:
        problems.append("no tests ran (a gate with zero tests is not a pass)")
    if result.expectedFailures:
        problems.append(f"{len(result.expectedFailures)} test(s) use @expectedFailure, "
                        "which is not allowed (CLAUDE.md §6)")
    if result.unexpectedSuccesses:
        problems.append(f"{len(result.unexpectedSuccesses)} unexpected success(es)")
    for p in problems:
        print("GATE PROBLEM:", p)

    ok = result.wasSuccessful() and not problems
    print(f"{RESULT_MARKER} ok={int(ok)} ran={result.testsRun} failures={len(result.failures)} "
          f"errors={len(result.errors)} skipped={len(result.skipped)} "
          f"expected_failures={len(result.expectedFailures)}")
    sys.stdout.flush()
    return 0 if ok else 1


# --------------------------------------------------------------- parent process

def run_once(args: argparse.Namespace, run_no: int) -> dict:
    cmd = [sys.executable, "-m", "tests.run_gate", "--child",
           "--start-dir", str(args.start_dir), "--timeout", str(args.timeout)]
    if args.top_dir:
        cmd += ["--top-dir", str(args.top_dir)]
    for o in args.only or []:
        cmd += ["--only", o]
    env = dict(os.environ, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8")
    if args.fast:
        env[FAST_ENV] = "1"
    else:
        env.pop(FAST_ENV, None)

    print(f"\n========== run {run_no}/{args.repeat} ==========", flush=True)
    started = time.monotonic()
    marker, timed_out = None, False
    proc = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        for raw in proc.stdout:
            line = raw.decode("utf-8", errors="replace")
            sys.stdout.write(line)
            if line.startswith(RESULT_MARKER):
                marker = line
            elif FAULTHANDLER_TIMEOUT_RE.search(line):
                # faulthandler prints "Timeout (0:01:00)!", often on the same line
                # as the hung test's name, so search the whole line.
                timed_out = True
        proc.wait()
    except KeyboardInterrupt:
        proc.kill()
        proc.wait()
        raise
    finally:
        proc.stdout.close()
    elapsed = time.monotonic() - started

    if proc.returncode == EXIT_MISSING_IDS:
        status, detail = "FAIL", "tests without gate IDs"
    elif timed_out:
        status, detail = "TIMEOUT", f"a test ran longer than {args.timeout}s (thread stacks printed above)"
    elif marker is None:
        status, detail = "CRASH", f"the test process ended without a result (exit code {proc.returncode})"
    else:
        status = "PASS" if (proc.returncode == 0 and " ok=1 " in marker) else "FAIL"
        detail = marker.split(" ", 2)[2].strip()        # "ran=.. failures=.. ..."
    return {"run": run_no, "status": status, "detail": detail, "seconds": elapsed}


def parent_main(args: argparse.Namespace) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="replace")   # Windows consoles may not have every character
    results = []
    for run_no in range(1, args.repeat + 1):
        r = run_once(args, run_no)
        results.append(r)
        if r["status"] != "PASS":
            break

    passed = sum(r["status"] == "PASS" for r in results)
    gate_ok = passed == args.repeat
    print("\n================ GATE SUMMARY ================")
    print("Command :", "py -m tests.run_gate", " ".join(args.original_argv))
    print("Date    :", datetime.datetime.now().strftime("%Y-%m-%d %H:%M"))
    print("Python  :", platform.python_version(), "on", platform.platform())
    for r in results:
        print(f"Run {r['run']}/{args.repeat}: {r['status']:<7} {r['detail']}  ({r['seconds']:.1f}s)")
    if not gate_ok:
        print(f"Stopped after run {len(results)} of {args.repeat}.")
    print(f"GATE RESULT: {'PASS' if gate_ok else 'FAIL'} ({passed}/{args.repeat} runs passed)")
    return 0 if gate_ok else 1


def parse_args(argv: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="py -m tests.run_gate", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--fast", action="store_true", help="skip tests marked @slow")
    p.add_argument("--repeat", type=int, default=1, help="run the whole suite N times (default 1)")
    p.add_argument("--only", action="append", metavar="GATE",
                   help="only tests of this gate (G7) or this test (G7.2); can repeat")
    p.add_argument("--timeout", type=float, default=60.0, help="per-test timeout in seconds (default 60)")
    p.add_argument("--start-dir", default=str(TESTS_DIR), help=argparse.SUPPRESS)   # used by G0.1 self-tests
    p.add_argument("--top-dir", default=None, help=argparse.SUPPRESS)
    p.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    args = p.parse_args(argv)
    if args.repeat < 1:
        p.error("--repeat must be at least 1")
    if args.timeout <= 0:
        p.error("--timeout must be greater than 0")
    for o in args.only or []:
        if not re.fullmatch(r"G\d+(\.\d+)?", o):
            p.error(f"--only expects a gate like G7 or G7.2, got {o!r}")
    args.original_argv = argv
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    return child_main(args) if args.child else parent_main(args)


if __name__ == "__main__":
    sys.exit(main())
