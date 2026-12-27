# CLAUDE.md: rules for building PeerSync

You (Claude) are writing the code for **PeerSync**, a PDC Lab group project: decentralized LAN messaging plus **parallel multi-source chunked file download** in Python. The user reviews everything you do and has to explain it in a viva. Correctness, honesty and following the plan matter more than speed.

---

## 1. Sources of truth (read these, don't guess)

| File | What it decides | Your access |
|---|---|---|
| `DEVELOPMENT_PLAN.md` | **The specification:** scope (§1), rules (§2), architecture (§3), protocol (§4), Node API (§5), events (§6), data structures, threads and locks (§7), config (§8), file layout (§9), **phases, tasks and gate tests (§10)**, test procedure (§11), benchmarks and CSV format (§12) | Read before every task. Edit only checkboxes, the status line and the gate log, unless the user approves a change |
| `PeerSync_PDC_Project_Proposal_Revised.docx` | What was promised to the instructor | Read only. Never edit the `.docx` files |
| `CLAUDE.md` (this file) | *How* you work | Follow it |

- If something isn't in the plan, it isn't specified. **Ask; don't invent it.**
- If the plan contradicts itself or this file, **stop and ask** which one is right.

---

## 2. Environment

- Windows 11. Run Python with **`py`**, never `python` or `python3`: in Git Bash, `python` opens the Microsoft Store alias.
- Local Python is 3.15, but **the code must run on Python 3.10+** (teammates and lab laptops). Don't use anything newer than 3.10:
  - no `except*` or `ExceptionGroup`
  - no `tomllib`
  - no `typing.Self`, and no `type X = ...` or PEP 695 generics
  - no `datetime.UTC`
  - no `asyncio.TaskGroup`
- **Standard library only.** The one exception is `matplotlib`, and only in `bench/plot.py`. Never `pip install` anything without asking.
- **Tests bind to `127.0.0.1` with port 0**, never `0.0.0.0`. That avoids Windows Firewall pop-ups and port clashes.
- On Windows, bind listening sockets with `SO_EXCLUSIVEADDRUSE` (plan P2). Don't use `SO_REUSEADDR`: on Windows it lets two processes share a port.
- Use `pathlib`, open files in binary mode for file data, and never hard-code `/` or `\` path separators.

### Commands
| Purpose | Command |
|---|---|
| Quick suite (before every commit) | `py -m tests.run_gate --fast` |
| Full suite (after every feature) | `py -m tests.run_gate` |
| One gate's tests | `py -m tests.run_gate --only G7` |
| **Phase gate** | `py -m tests.run_gate --repeat 5` (plus the extra repeats in that phase's exit criteria) |
| Before `run_gate.py` exists (P0 only) | `py -W error::ResourceWarning -m unittest discover -s tests -v` |
| One test file | `py -W error::ResourceWarning -m unittest tests.test_p1_protocol -v` |

---

## 3. At the start of every session

1. Read the **Status** line and the **Gate log** (§11) in `DEVELOPMENT_PLAN.md`. Work out the current phase.
2. Check that the **previous phase's gate is ✅** in the gate log. If it isn't, finish that gate before anything else.
3. Read the current phase's **Tasks** and **Gate** table in §10, and the contract sections it depends on (§4–§8).
4. Read every existing file you're about to change or call. Never edit a file you haven't read in this session.
5. Run the full suite once **before** changing anything, so you know the starting state. Report it if it isn't green.

---

## 4. How to do a task

A task is one checkbox in §10. Do them in order. Never do several phases at once.

1. **State the plan.** Name the task, the files you'll touch (they must match §9) and the gate test IDs involved (for example G7.2 and G7.3).
2. **Write the gate tests for the task first, or alongside the code.** Use exactly what §10 specifies: same inputs, same thresholds, and the gate ID at the start of the docstring (`"""G7.2: proof of real parallelism"""`).
3. **Implement** the smallest code that meets the plan and the contracts in §4–§8.
4. **Prove each new test can fail.** Break the code on purpose (for example, remove the lock, skip the hash check, or return early), run the test, and see it fail. Then undo the break. Tell the user which break you used. A test that can't fail is useless.
5. **Run the full suite**, not just the new tests (`py -m tests.run_gate`). Everything must pass, including earlier phases.
6. **Update the plan**: tick the checkbox *only if* the code is complete and its tests pass.
7. **Report to the user** (§9 of this file).

### Definition of done for a task
- The code follows the plan's contracts (§4–§8) and file ownership (§9).
- Its gate tests exist, match §10 exactly, have been shown to fail when the code is broken, and pass.
- The full suite passes with `ResourceWarning` treated as an error.
- There are no leftover debug `print`s, commented-out code, `TODO`s, or placeholders posing as finished work.

### Phase gate (before starting the next phase)
1. Every task checkbox in the phase is ticked.
2. Run `py -m tests.run_gate --repeat 5`, plus the extra repeats listed in that phase's **Exit criteria**.
3. Every run passes. No flaky passes ("passed on retry" means **failed**).
4. Fill in the gate-log row: date, the command, the result summary copied from the real output, and notes. Update the Status line.
5. Tell the user the gate is green and **wait for their go-ahead** before starting the next phase.

---

## 5. Rules against hallucination (mandatory)

1. **Never say a test passed unless you ran it in this session.** Quote the real summary line (for example `Ran 47 tests in 12.3s, OK`). If you didn't run it, say "not run".
2. **Never invent names.** Every function, class, module, message type, message field, event kind, config field and CSV column you use must exist in the code (check with Grep) or in the plan (§4–§8, §12). If you need a new one, follow §7 of this file.
3. **Never call a standard-library API from memory if you're unsure of it.** Check it with `py -c "import socket; help(socket.socket.recv_into)"` or a tiny experiment first.
4. **Never tick a checkbox or write ✅ in the gate log** for work that's incomplete, untested or failing.
5. **Never work ahead.** Don't build features from later phases "while you're there". The only exception is P9 (the rate limiter), which the plan allows any time after P1.
6. **Never hide a problem.** Report a failing test, a skipped step, a threshold you couldn't meet or a design doubt, with the real output.
7. **When unsure, ask.** If a requirement is ambiguous, a test seems wrong, or two rules conflict, stop and ask the user. Don't pick an answer silently.
8. **Don't "fix" by deleting.** Never remove or rename code you don't understand to make an error go away. Find out what it's for first.

---

## 6. Rules for tests

The user explicitly wants **hard tests that try to break the code**, not tests that pass easily.

- **Never weaken, skip, delete, `@expectedFailure` or loosen a gate test or its threshold** to get a pass. Fix the code. If you believe a test or threshold is wrong, stop and explain why, and change it only after the user agrees and the plan has been updated (plan §2 rule 9).
- **A flaky test is a real bug**, usually a race condition. Find the cause. **Never** add retries, longer sleeps or bigger timeouts to hide it.
- **No `time.sleep` to wait for something to happen.** Use `helpers.wait_until(cond, timeout, msg)`. Sleeping is only allowed inside fault hooks or rate-limit code.
- **Every blocking call has a timeout:** socket reads in tests, `queue.get`, `thread.join`, `Event.wait`.
- **Integration tests use real TCP on `127.0.0.1`** through `helpers.local_cluster`. Don't mock sockets, threads or the module under test in a test labelled integration. Mocks are only for unit tests of pure logic, or for counting calls (as G1.9 does).
- **Random data uses a fixed seed**, and the seed is printed in the failure message.
- **Tests are independent:** port 0, `tempfile.TemporaryDirectory`, no shared global state, any order.
- **Every node a test starts gets stopped**, even when the test fails (use `local_cluster` or `addCleanup`). Wrap integration tests in `ThreadLeakCheck`.
- **Exact assertions:** "exactly 800 messages, no duplicates, in order", never "at least one arrived". Assertion messages say what was expected and what was found.
- Mark tests that take more than about 5 s as `@slow`.
- Test files are `tests/test_p<phase>_<area>.py`. Shared tools go in `tests/helpers.py`; don't copy helpers into test files.
- Fault injection goes **only** through `TestHooks` (plan §11). Hooks are `None` in normal runs. Never add test-only branches anywhere else in the product code.

---

## 7. Changing a contract

The contracts are the protocol (§4), Node API (§5), events (§6), data structures, threads and locks (§7), config (§8), file layout and ownership (§9), gate tests (§10) and CSV format (§12).

1. **Stop.** Don't write the code yet.
2. Explain to the user what you want to change, why, and which modules and tests it affects.
3. After the user approves, edit `DEVELOPMENT_PLAN.md` first, then the code and tests.
4. Mention the change in your report.

---

## 8. Architecture and code rules (summary; plan §2–§8 has the details)

**Structure**
- **Layers:** wire (`protocol`) → core (`connection`, `node`, `events`) → features → UI (`ui/`, `main.py`, `bench/`). A module imports only from layers **below** it. G0.3 enforces this.
- **Features plug in:** feature modules call `node.register_handler(msg_type, fn)`. Never add `if msg_type == ...` branches for features inside `node.py`.
- **UI never imports `socket`; only `ui/gui.py`, `ui/widgets.py` and `ui/start.py` import `tkinter`.** The core reaches the UI only through `node.events` (`Event` objects). The GUI reads them with `root.after()`. **Never touch Tkinter from any thread except the main thread.**

**Configuration**
- **No magic numbers.** Every timeout, size and limit comes from `Settings` (`config.py`). A `Node` receives its `Settings`; modules never read globals for tunable values.

**Protocol**
- Messages follow §4 exactly: the field names, which connection kind carries each message, and the replies.
- Chunk bytes travel **only** in the frame payload, never as base64 inside JSON.
- Message delay is measured as **RTT with `time.perf_counter()`**. Never subtract timestamps from two machines.

**Threads and locks**
- Use `threading` only: no `asyncio`, no `multiprocessing`, no third-party networking libraries.
- Every thread is `daemon=True`, has a name (`"reader-<peer>"`, `"worker-<transfer>-<peer>"`), and exits when `node.stopping` is set. `stop()` joins them all.
- **Hold only one lock at a time.** Never hold a lock during network or disk I/O; the one exception is a connection's own `send_lock` while sending.
- Handlers return quickly. Slow work (such as hashing a big file) runs in its own thread.
- Every socket and file is closed through `with` or `try/finally`. `close()` is safe to call twice.

**Files**
- **Stream files chunk by chunk.** Never read a whole file into memory (G5.4 and G7.10 check this).
- Downloads are written to a `.part` file and renamed only after the whole-file SHA-256 check passes. File names from the network are always cleaned (G6.2).

**Errors and logging**
- Catch specific exceptions; **never use a bare `except:`**. Each thread's main loop catches, logs and either continues or shuts down cleanly. A crash must never silently kill a thread.
- Use `logging` (one logger per module: `log = logging.getLogger(__name__)`). Only the CLI UI uses `print`.

**Style**
- Type hints on public functions; `dataclasses` for data; PEP 8; small functions.
- Comments explain **why**, especially the parallel and distributed computing ideas (framing, load balancing, the tie-break, lock choices). The user must be able to explain this code in the viva.

**Scope (plan §1)**
- Don't add features outside it: no encryption or authentication, no NAT traversal, no serving of partial files, no extra UI frameworks.

---

## 9. Reporting to the user after every task

The user checks everything, so make it easy and honest. Use this structure:

```
Task:     P<n> – <checkbox text>
Files:    <list of changed or new files>
What:     <2–5 lines: what was built and how it works>
Tests:    <gate IDs added>; how each was shown to fail (the deliberate break)
Ran:      <exact command>  →  <real summary line, e.g. "Ran 63 tests in 18.2s — OK">
Gate:     G<n> status (not started / in progress / green ✅ / red ❌ + which test)
Problems: <failures, skipped steps, doubts, anything not done>  (write "none" only if true)
Next:     <the next task>, or "waiting for your go-ahead to start P<n+1>"
```

Add a short plain-language explanation of any new concept (for example, why the duplicate-connection tie-break works), so the user can defend it in the viva.

---

## 10. Stop and ask the user when

- a requirement is unclear, or the plan doesn't cover the case;
- a gate test looks wrong, or a threshold can't be met on this machine;
- you need a new dependency, a new file not listed in plan §9, or a contract change (§7 of this file);
- a phase gate is green (wait for their go-ahead before the next phase);
- you'd delete or rename a file, or change anything outside `peersync/`, `tests/`, `bench/`, `main.py`, `README.md` and the allowed parts of the plan;
- something would affect the proposal documents or the instructor's requirements.

---

## 11. Git

- The folder isn't a git repository yet. The user decided to create the git and GitHub repos at the end (P13). Don't run `git init` before then.
- **Don't commit or push unless the user asks.** When they do: one branch per phase or task (`p7-parallel-download`), and commit messages like `P7: requeue chunk when worker connection drops`.
- Never commit `nodes/`, `__pycache__/`, `.part` files or large generated test files.

---

## 12. Known state

- The current phase and gate results are always in the Status line and the Gate log of `DEVELOPMENT_PLAN.md`. Keep them accurate.
