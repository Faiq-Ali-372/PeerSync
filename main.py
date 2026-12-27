"""PeerSync entry point: reads the arguments, starts a node and its UI (plan §8).

Exit code 0 after a normal quit, 1 if the node can't start, 2 for a wrong argument.
"""

import argparse
import logging
import sys
from pathlib import Path

from peersync.app import build_node
from peersync.config import DEFAULT_PORT
from peersync.protocol import MAX_NAME_CHARS
from peersync.rate_limit import parse_rate
from peersync.ui.cli import Cli


def port_number(text: str) -> int:
    if not text.isascii() or not text.isdecimal() or len(text) > 5 or int(text) > 65535:
        raise argparse.ArgumentTypeError(f"{text!r:.30} is not a port number from 0 to 65535")
    return int(text)


def address(text: str) -> tuple[str, int]:
    host, colon, port = text.rpartition(":")
    if not colon or not host or port_number(port) == 0:
        raise argparse.ArgumentTypeError(f"{text!r:.60} is not an address like 192.168.1.5:{DEFAULT_PORT}")
    return host, int(port)


def node_name(text: str) -> str:
    if not text.strip() or not text.isprintable():
        raise argparse.ArgumentTypeError("the name must have at least one visible character and no control characters")
    if len(text.strip()) > MAX_NAME_CHARS:
        raise argparse.ArgumentTypeError(f"the name may have at most {MAX_NAME_CHARS} characters")
    return text.strip()


def upload_limit(text: str) -> float:
    try:
        return parse_rate(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from e     # argparse would hide the reason


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="main.py", description="PeerSync: LAN messages and parallel file downloads.")
    p.add_argument("--name", required=True, type=node_name, help="the name other people see")
    p.add_argument("--port", type=port_number, default=DEFAULT_PORT,
                   help="port to listen on (default %(default)s; 0 = any free one)")
    p.add_argument("--dir", required=True, type=Path, help="this node's own folder, for example nodes/A")
    p.add_argument("--connect", type=address, metavar="HOST:PORT", help="a node that is already running")
    p.add_argument("--host", default="0.0.0.0", help="network address to listen on (default: all)")
    p.add_argument("--upload-limit", type=upload_limit, metavar="RATE", help="for example 500KB or 5MB per second")
    p.add_argument("--ui", choices=["cli", "gui"], default="cli", help="terminal or window (default %(default)s)")
    p.add_argument("--log-level", choices=["DEBUG", "INFO", "WARNING", "ERROR"], default="INFO")
    return p.parse_args(argv)


def fail(what: str, error: OSError | ImportError) -> int:
    print(f"error: {what}: {getattr(error, 'strerror', None) or error}", file=sys.stderr)
    return 1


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
    else:
        Ui = Cli
    try:
        for folder in ("shared", "downloads"):
            (args.dir / folder).mkdir(parents=True, exist_ok=True)
        logging.basicConfig(filename=args.dir / "node.log", encoding="utf-8", level=args.log_level,
                            format="%(asctime)s %(levelname)s %(threadName)s %(name)s: %(message)s")
    except OSError as e:
        return fail(f"can't use the folder {args.dir}", e)
    node = build_node(args.name, args.port, str(args.dir), host=args.host, upload_limit_bps=args.upload_limit)
    try:
        try:
            node.start()
        except OSError as e:
            return fail(f"can't listen on {args.host}:{args.port}. Is another program using this port?", e)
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


if __name__ == "__main__":
    sys.exit(main())
