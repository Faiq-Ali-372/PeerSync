"""PeerSync entry point: reads the arguments, starts a node and its UI (plan §8).

Exit code 0 after a normal quit, 1 if the node can't start, 2 for a wrong argument.
"""

import argparse
import logging
import sys
from pathlib import Path
from typing import BinaryIO, Callable

from peersync.app import build_node
from peersync.config import DEFAULT_PORT
from peersync.node import Node
from peersync.rate_limit import parse_rate
from peersync.ui.cli import Cli
from peersync.ui.profile import Profile, check_address, check_name, check_port, default_folder, lock_folder, own_home


def argument(check: Callable) -> Callable:
    """The same check for argparse. Without this, argparse would hide the reason."""
    def convert(text: str):
        try:
            return check(text)
        except ValueError as e:
            raise argparse.ArgumentTypeError(str(e)) from e
    return convert


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="main.py", description="PeerSync: LAN messages and parallel file downloads. "
                                "With only --ui gui, the window asks for everything it needs.")
    p.add_argument("--name", type=argument(check_name), help="the name other people see")
    p.add_argument("--port", type=argument(check_port), help=f"port to listen on (default {DEFAULT_PORT}; 0 = any free one)")
    p.add_argument("--dir", type=Path, help="this node's own folder, for example nodes/A")
    p.add_argument("--connect", type=argument(check_address), metavar="HOST:PORT", help="a node that is already running")
    p.add_argument("--host", default="0.0.0.0", help="network address to listen on (default: all)")
    p.add_argument("--upload-limit", type=argument(parse_rate), metavar="RATE", help="for example 500KB or 5MB per second")
    p.add_argument("--ui", choices=["cli", "gui"], default="cli", help="terminal or window (default %(default)s)")
    p.add_argument("--log-level", choices=["DEBUG", "INFO", "WARNING", "ERROR"], default="INFO")
    args = p.parse_args(argv)
    start_page = args.ui == "gui" and args.name is None and args.dir is None
    missing = [name for name, value in (("--name", args.name), ("--dir", args.dir)) if value is None]
    if start_page:
        if args.connect or args.upload_limit or args.port is not None:
            p.error("--port, --connect and --upload-limit need --name and --dir too. Or leave them out: the window asks for them")
    elif missing:
        p.error(f"the following arguments are required: {', '.join(missing)}")
    return args


def fail(what: str, error: OSError | ImportError) -> int:
    print(f"error: {what}: {getattr(error, 'strerror', None) or error}", file=sys.stderr)
    return 1


def prepare_folder(folder: Path, log_level: str) -> BinaryIO:
    """Create the node's folder with its log file. Raises OSError if that isn't possible.

    Returns the lock of the folder. While it is open, no other program can use this folder.
    """
    lock = lock_folder(folder, "node.lock")
    try:
        for name in ("shared", "downloads"):
            (folder / name).mkdir(parents=True, exist_ok=True)
        logging.basicConfig(filename=folder / "node.log", encoding="utf-8", level=log_level,
                            format="%(asctime)s %(levelname)s %(threadName)s %(name)s: %(message)s")
    except OSError:
        lock.close()
        raise
    return lock


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        # A character that this terminal can't show, or input that isn't text, must not end the program.
        if stream is not None:              # None without a terminal, as with pythonw
            stream.reconfigure(errors="replace")
    if args.ui == "gui":
        try:
            from peersync.ui.gui import Gui as Ui       # here, so the terminal version works without Tkinter
        except ImportError as e:
            return fail("this Python has no Tkinter, which the window needs. Try --ui cli", e)
        if args.name is None:
            return run_with_start_page(args)
    else:
        Ui = Cli
    try:
        lock = prepare_folder(args.dir, args.log_level)
    except OSError as e:
        return fail(f"can't use the folder {args.dir}", e)
    with lock:
        return run_node(args, Ui)


def run_node(args: argparse.Namespace, Ui: Callable) -> int:
    port = DEFAULT_PORT if args.port is None else args.port
    node = build_node(args.name, port, str(args.dir), host=args.host, upload_limit_bps=args.upload_limit)
    try:
        try:
            node.start()
        except OSError as e:
            return fail(f"can't listen on {args.host}:{port}. Is another program using this port?", e)
        if args.connect:
            try:
                node.connect(*args.connect)
            except OSError as e:
                return fail("can't connect to {}:{}. Is that node running?".format(*args.connect), e)
        try:
            ui = Ui(node)
        except OSError as e:
            return fail("can't open a window. Try --ui cli", e)
        ui.run()
        return 0
    except KeyboardInterrupt:               # Ctrl+C while it was still connecting
        return 0
    finally:
        node.stop()


def run_with_start_page(args: argparse.Namespace) -> int:
    """The start pages ask for what the arguments don't say. Then the window opens as always."""
    from peersync.ui.gui import Gui, open_window
    from peersync.ui.start import StartWindow

    home, windows_before, home_lock = own_home(default_folder())
    locks = [home_lock, None]               # of the profile's folder and of the node's folder

    def make_node(profile: Profile, port: int) -> Node:
        folder = Path(profile.folder)
        if locks[1] is not None:            # from an attempt that failed, for example because of the port
            locks[1].close()
        locks[1] = prepare_folder(folder, args.log_level)
        node = build_node(profile.name, port, str(folder), host=args.host, upload_limit_bps=profile.upload_limit)
        node.start()
        return node

    start = None
    try:
        try:
            root = open_window()
        except OSError as e:
            return fail("can't open a window. Try --ui cli", e)
        start = StartWindow(root, make_node, home, DEFAULT_PORT + windows_before)
        node = start.run()
        if node is not None:
            Gui(node, root, start.profile, home).run()
        return 0
    except KeyboardInterrupt:
        return 0
    finally:
        if start is not None and start.node is not None:
            start.node.stop()
        for lock in locks:
            if lock is not None:
                lock.close()


if __name__ == "__main__":
    sys.exit(main())
