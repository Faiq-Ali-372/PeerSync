"""Gates G0.1 (stdlib only), G0.3, G0.4, G0.5: architecture rules checked from the source code.

The checks parse every product module with `ast` (nothing is imported or run):

- G0.3 layer rule (plan §3): a module may import only from its own layer or below.
- G0.4 boundaries (plan §2): only gui.py, widgets.py and start.py in peersync/ui import tkinter; the UI and
  main.py never import socket; nothing uses asyncio or multiprocessing (decision D2).
- G0.5 no magic timeouts (plan §2 rule 6): no numeric literal is passed as a timeout
  or sleep outside config.py.
- G0.1 dependencies: product code imports only the standard library, except
  matplotlib in bench/plot.py.

Each checker is first run on small bad examples, to prove it can detect a
violation, and then on the real code.
"""

import ast
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Layer of every product module (plan §3 and §9). 0 = wire, 1 = core, 2 = feature,
# 3 = assembly (app.build_node), 4 = UI.
# config and test_hooks hold plain data used by every layer, so they sit in layer 0.
# A module missing from this map fails G0.3: new modules must be added to plan §9 first.
LAYERS = {
    "peersync": 0,
    "peersync.protocol": 0,
    "peersync.config": 0,
    "peersync.test_hooks": 0,
    "peersync.events": 1,
    "peersync.connection": 1,
    "peersync.node": 1,
    "peersync.discovery": 2,
    "peersync.heartbeat": 2,
    "peersync.messaging": 2,
    "peersync.manifest": 2,
    "peersync.file_store": 2,
    "peersync.chunk_server": 2,
    "peersync.downloader": 2,
    "peersync.rate_limit": 2,
    "peersync.app": 3,
    "peersync.ui": 4,
    "peersync.ui.cli": 4,
    "peersync.ui.gui": 4,
    "peersync.ui.state": 4,
    "peersync.ui.cables": 4,
    "peersync.ui.theme": 4,
    "peersync.ui.profile": 4,
    "peersync.ui.widgets": 4,
    "peersync.ui.start": 4,
    "main": 4,
    "bench.make_files": 4,
    "bench.launch": 4,
    "bench.run_matrix": 4,
    "bench.rtt_test": 4,
    "bench.plot": 4,
    "bench.netcheck": 4,
    "bench.laptops": 4,
}
LOCAL_TOP_LEVEL = {"peersync", "bench", "main"}
TIMEOUT_FUNCS = {"settimeout", "sleep", "join", "wait", "dump_traceback_later"}
CONFIG_MODULE = "peersync.config"
TKINTER_MODULES = ("peersync.ui.gui", "peersync.ui.widgets", "peersync.ui.start")


# ------------------------------------------------------------------- helpers

def product_files() -> dict[str, Path]:
    """Map module name -> path for all product code (not tests)."""
    files = {}
    for path in sorted((ROOT / "peersync").rglob("*.py")) + sorted((ROOT / "bench").glob("*.py")) + [ROOT / "main.py"]:
        rel = path.relative_to(ROOT).with_suffix("")
        parts = list(rel.parts)
        if parts[-1] == "__init__":
            parts = parts[:-1]
        files[".".join(parts)] = path
    return files


def is_package(module: str) -> bool:
    return module in ("peersync", "peersync.ui")


def imported_modules(module: str, source: str) -> list[tuple[int, str]]:
    """All modules imported by `source` as (line, absolute dotted name); relative imports resolved."""
    out = []
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            out += [(node.lineno, alias.name) for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                pkg_parts = module.split(".") if is_package(module) else module.split(".")[:-1]
                base_parts = pkg_parts[: len(pkg_parts) - (node.level - 1)]
                base = ".".join(base_parts + ([node.module] if node.module else []))
            else:
                base = node.module or ""
            out.append((node.lineno, base))
            # "from peersync import node" imports the submodule peersync.node. Our package
            # __init__ files define nothing else, so every name imported from a local
            # package must be a known submodule; anything else is reported as unknown.
            if is_package(base):
                out += [(node.lineno, f"{base}.{alias.name}") for alias in node.names]
    return out


def layer_violations(module: str, source: str) -> list[str]:
    if module not in LAYERS:
        return [f"{module}: not in the layer map (add it to plan §9 and LAYERS first)"]
    problems = []
    for line, name in imported_modules(module, source):
        if name.split(".")[0] not in LOCAL_TOP_LEVEL:
            continue
        target = name
        if target not in LAYERS:
            problems.append(f"{module}:{line} imports unknown local module {name}")
        elif LAYERS[target] > LAYERS[module]:
            problems.append(f"{module}:{line} (layer {LAYERS[module]}) imports {target} "
                            f"(layer {LAYERS[target]}): imports must point down")
    return problems


def boundary_violations(module: str, source: str) -> list[str]:
    problems = []
    for line, name in imported_modules(module, source):
        top = name.split(".")[0]
        if top == "tkinter" and module not in TKINTER_MODULES:
            problems.append(f"{module}:{line} imports tkinter (only {', '.join(TKINTER_MODULES)} may)")
        if top in ("socket", "socketserver") and (module.startswith("peersync.ui") or module == "main"):
            problems.append(f"{module}:{line} imports {top} (the UI must use the Node API)")
        if top in ("asyncio", "multiprocessing"):
            problems.append(f"{module}:{line} imports {top} (decision D2: threading only)")
    return problems


def _is_number(node: ast.AST) -> bool:
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.USub, ast.UAdd)):
        node = node.operand
    return (isinstance(node, ast.Constant) and isinstance(node.value, (int, float))
            and not isinstance(node.value, bool))


def magic_timeout_violations(module: str, source: str) -> list[str]:
    if module == CONFIG_MODULE:
        return []
    problems = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
        for kw in node.keywords:
            if kw.arg == "timeout" and _is_number(kw.value):
                problems.append(f"{module}:{node.lineno} literal timeout={ast.unparse(kw.value)} in {name}()")
        if name in TIMEOUT_FUNCS and node.args and _is_number(node.args[0]):
            problems.append(f"{module}:{node.lineno} literal {ast.unparse(node.args[0])} passed to {name}()")
    return problems


def dependency_violations(module: str, source: str) -> list[str]:
    problems = []
    for line, name in imported_modules(module, source):
        top = name.split(".")[0]
        if not top or top in LOCAL_TOP_LEVEL or top in sys.stdlib_module_names:
            continue
        if top == "matplotlib" and module == "bench.plot":
            continue
        problems.append(f"{module}:{line} imports third-party package {top!r}")
    return problems


def check_all(checker) -> list[str]:
    problems = []
    for module, path in product_files().items():
        problems += checker(module, path.read_text(encoding="utf-8"))
    return problems


# ----------------------------------------------------------------------- tests

class TestLayerRule(unittest.TestCase):

    def test_checker_detects_upward_imports(self):
        """G0.3: the layer checker flags upward imports in every import style."""
        bad = {
            ("peersync.protocol", "import peersync.node"),
            ("peersync.protocol", "from peersync import node"),
            ("peersync.protocol", "from . import node"),
            ("peersync.protocol", "from .node import Node"),
            ("peersync.node", "from peersync.ui import cli"),
            ("peersync.node", "from .ui.gui import App"),
            ("peersync.node", "from peersync.downloader import DownloadManager"),
            ("peersync.node", "from peersync.app import build_node"),
            ("peersync.app", "from peersync.ui import cli"),
            ("peersync.connection", "import main"),
            ("peersync.messaging", "import bench.run_matrix"),
            ("peersync.config", "from peersync.events import Event"),
        }
        for module, source in bad:
            with self.subTest(module=module, source=source):
                self.assertTrue(layer_violations(module, source), f"not detected: {source} in {module}")

    def test_checker_allows_downward_and_same_layer(self):
        """G0.3: downward and same-layer imports are allowed; unknown local modules are flagged."""
        good = {
            ("peersync.node", "from peersync import protocol\nfrom .connection import Connection"),
            ("peersync.downloader", "from peersync.manifest import Manifest\nimport peersync.config"),
            ("peersync.ui.cli", "from peersync.node import Node\nfrom ..events import Event"),
            ("main", "from peersync.ui import cli\nfrom peersync.app import build_node"),
            ("peersync.app", "from peersync.node import Node\nfrom peersync import downloader"),
            ("peersync.protocol", "import json, socket"),
        }
        for module, source in good:
            with self.subTest(module=module, source=source):
                self.assertEqual(layer_violations(module, source), [])
        self.assertTrue(layer_violations("peersync.node", "from peersync import invented_module"))
        self.assertTrue(layer_violations("peersync.invented", ""))

    def test_real_code_follows_layers(self):
        """G0.3: every product module is in the layer map and imports only downward."""
        self.assertEqual(sorted(product_files()), sorted(LAYERS),
                         "product files and the layer map (plan §9) must list the same modules")
        self.assertEqual(check_all(layer_violations), [])


class TestBoundaries(unittest.TestCase):

    def test_checker_detects_violations(self):
        """G0.4: tkinter outside the window's three modules, socket in the UI, and asyncio/multiprocessing are flagged."""
        bad = [
            ("peersync.node", "import tkinter"),
            ("peersync.ui.cli", "from tkinter import ttk"),
            ("main", "import tkinter as tk"),
            ("peersync.ui.state", "import tkinter"),
            ("peersync.ui.profile", "from tkinter import font"),
            ("peersync.ui.gui", "import socket"),
            ("peersync.ui.cli", "from socket import create_connection"),
            ("main", "import socket"),
            ("peersync.downloader", "import asyncio"),
            ("peersync.node", "from multiprocessing import Pool"),
        ]
        for module, source in bad:
            with self.subTest(module=module, source=source):
                self.assertTrue(boundary_violations(module, source), f"not detected: {source} in {module}")
        self.assertEqual(boundary_violations("peersync.ui.gui", "import tkinter\nfrom tkinter import ttk"), [])
        self.assertEqual(boundary_violations("peersync.connection", "import socket"), [])

    def test_real_code_respects_boundaries(self):
        """G0.4: the real code keeps tkinter in the window's three modules, sockets out of the UI, and uses threading only."""
        self.assertEqual(check_all(boundary_violations), [])


class TestNoMagicTimeouts(unittest.TestCase):

    def test_checker_detects_literals(self):
        """G0.5: literal timeouts in settimeout/sleep/join/wait/timeout= are flagged, computed ones are not."""
        bad = [
            "sock.settimeout(5)", "time.sleep(0.5)", "sleep(1)", "t.join(2)", "t.join(timeout=2)",
            "ev.wait(3)", "q.get(timeout=1.5)", "socket.create_connection(addr, timeout=5)",
            "cond.wait(timeout=-1)",
        ]
        for source in bad:
            with self.subTest(source=source):
                self.assertTrue(magic_timeout_violations("peersync.node", source), f"not detected: {source}")
        good = [
            "sock.settimeout(self.settings.CONNECT_TIMEOUT_S)", "sock.settimeout(None)",
            "', '.join(names)", "t.join(timeout=settings.PEER_TIMEOUT_S)", "time.sleep(delay)",
            "q.get(timeout=remaining)",
        ]
        for source in good:
            with self.subTest(source=source):
                self.assertEqual(magic_timeout_violations("peersync.node", source), [])
        self.assertEqual(magic_timeout_violations(CONFIG_MODULE, "time.sleep(5)"), [])

    def test_real_code_has_no_magic_timeouts(self):
        """G0.5: no product module outside config.py passes a literal timeout or sleep."""
        self.assertEqual(check_all(magic_timeout_violations), [])


class TestDependencies(unittest.TestCase):

    def test_checker_detects_third_party(self):
        """G0.1: third-party imports are flagged; matplotlib is allowed only in bench/plot.py."""
        self.assertTrue(dependency_violations("peersync.node", "import requests"))
        self.assertTrue(dependency_violations("peersync.downloader", "from numpy import array"))
        self.assertTrue(dependency_violations("bench.run_matrix", "import matplotlib.pyplot as plt"))
        self.assertEqual(dependency_violations("bench.plot", "import matplotlib.pyplot as plt"), [])
        self.assertEqual(dependency_violations("peersync.node", "import socket, threading\nfrom . import protocol"), [])

    def test_real_code_uses_stdlib_only(self):
        """G0.1: product code imports only the standard library (plus matplotlib in bench/plot.py)."""
        self.assertEqual(check_all(dependency_violations), [])


if __name__ == "__main__":
    unittest.main()
