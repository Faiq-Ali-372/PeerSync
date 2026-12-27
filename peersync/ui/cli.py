"""Terminal UI (plan §10, P10).

The main thread reads commands. A second thread prints events, so a message from a peer
appears at once, even while the main thread is waiting for the user to type.

The UI only calls the Node API and reads `node.events`. It knows nothing about sockets.
"""

import logging
import threading
import unicodedata
from dataclasses import dataclass

from peersync.downloader import TransferStatus
from peersync.events import (FILE_AVAILABLE, LOG, MESSAGE, MESSAGE_ACKED, PEER_JOINED, PEER_LEFT, PEER_STATUS,
                             TRANSFER_DONE, TRANSFER_FAILED, TRANSFER_PEER_FAILED, TRANSFER_PROGRESS,
                             TRANSFER_STARTED, TRANSFER_WAITING, Event)
from peersync.file_store import RemoteFile
from peersync.node import Node, PeerInfo

log = logging.getLogger(__name__)

SHORT_ID = 8                                # characters of an ID that are shown
_PROGRESS_STEP = 10                         # percent between two progress lines

# command -> (what follows it, what it does)
COMMANDS = {
    "/peers": ("", "list the connected peers"),
    "/all": ("<text>", "send a message to everyone"),
    "/msg": ("<name|id> <text>", 'send a private message; a name with spaces needs quotes: /msg "Ali Khan" hello'),
    "/share": ("<path>", "share a file"),
    "/files": ("", "list the files you share and the files you can download"),
    "/get": ("<file id>", "download a file; the first characters of its ID are enough"),
    "/transfers": ("", "list your downloads"),
    "/help": ("", "show this list"),
    "/quit": ("", "leave and exit"),
}


class CommandError(ValueError):
    """The command can't be carried out. The lines are meant for the user."""

    def __init__(self, *lines: str):
        super().__init__(lines[0])
        self.lines = lines


@dataclass(frozen=True)
class Command:
    name: str                               # one of COMMANDS
    target: str = ""                        # /msg: the peer
    text: str = ""                          # the message, path or file ID


# --------------------------------------------------------------- pure functions

def parse_command(line: str) -> Command | None:
    """Turn a line into a Command, or None if it is empty. Raises CommandError if it is wrong."""
    words = line.split(maxsplit=1)
    if not words:
        return None
    name, rest = words[0].lower(), words[1].strip() if len(words) > 1 else ""
    if not name.startswith("/"):
        raise CommandError("commands start with /. To send a message to everyone, type /all <text>")
    if name not in COMMANDS:
        raise CommandError(f"unknown command {name:.30}. Type /help for a list")
    arguments = COMMANDS[name][0]
    usage = f"usage: {name} {arguments}".rstrip()
    if bool(rest) != bool(arguments):
        raise CommandError(usage)
    if name == "/msg":
        target, text = _split_target(rest)
        if not target or not text:
            raise CommandError(usage)
        return Command(name, target, text)
    if name == "/share" and len(rest) > 1 and rest[0] == rest[-1] == '"':
        rest = rest[1:-1]                   # Windows puts quotes around a copied path
    if name == "/get":
        rest = rest.lower()
    return Command(name, text=rest)


def _split_target(rest: str) -> tuple[str, str]:
    """Split 'Bob hello' or '"Ali Khan" hello' into the name and the text."""
    if rest.startswith('"'):
        target, _, text = rest[1:].partition('"')       # without a closing quote, the text is empty
    else:
        target, _, text = rest.partition(" ")
    return target.strip(), text.strip()


def find_peer(target: str, peers: list[PeerInfo]) -> PeerInfo:
    """Find a peer by name or by the start of its ID. Raises CommandError if that isn't exactly one.

    Names are chosen by the peers themselves, so two can have the same one. We never guess.
    """
    found = [p for p in peers if p.node_id == target.lower()]
    if not found:
        found = [p for p in peers if p.name == target]
        # A name like "A" is also the start of many IDs. So a short text counts as an ID only if
        # no name matches it. A text as long as the IDs we show always counts as both.
        if not found or len(target) >= SHORT_ID:
            found += [p for p in peers if p.node_id.startswith(target.lower()) and p not in found]
    if not found:
        raise CommandError(f"no peer called {target:.50}. Type /peers for a list")
    if len(found) > 1:
        raise CommandError(f"{target:.50} could be any of these; use the ID:",
                           *(f"  {p.node_id}  {p.name}" for p in found))
    return found[0]


def find_file(prefix: str, files: list[RemoteFile]) -> RemoteFile:
    """Find a file by the start of its ID. Raises CommandError if that isn't exactly one."""
    found = [f for f in files if f.file_id.startswith(prefix)]
    if not found:
        raise CommandError(f"no file with an ID that starts with {prefix:.70}. Type /files for a list")
    if len(found) > 1:
        raise CommandError(f"{len(found)} files have an ID that starts with {prefix}; type more of it:",
                           *(f"  {f.file_id}  {f.name}" for f in found))
    return found[0]


def clean(line: str) -> str:
    """Make a line with text from other computers safe to print.

    Control characters could clear the screen or, with a line break, fake a message from
    somebody else. They are shown as codes instead, for example \\n. The joiner U+200D stays,
    because many emoji are made with it.
    """
    if line.isprintable():                  # nearly always, and much faster than checking each character
        return line
    # Each different character is checked once, however often it occurs in the line.
    return line.translate({ord(c): c.encode("unicode_escape").decode("ascii") for c in set(line)
                           if not (c.isprintable() or c == "\u200d" or unicodedata.category(c) == "Zs")})


def format_size(size: float) -> str:
    """1536 -> '1.5 KB'. Decimal units, as in the measured throughput."""
    for unit in ("B", "KB", "MB"):
        if size < 1000:
            return f"{size:.0f} B" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1000
    return f"{size:.1f} GB"


def format_transfer(status: TransferStatus) -> str:
    percent = 100 * status.done_chunks // status.total_chunks if status.total_chunks else 0
    name = status.name or status.file_id[:SHORT_ID]     # the name is unknown until the chunk list arrives
    return f"  {status.state:8}{percent if status.state != 'done' else 100:3}%  {format_size(status.size):>9}  {name}"


class EventFormatter:
    """Turns events into lines. It remembers names, because most events carry only IDs.

    Used by one thread only, so it needs no lock.
    """

    def __init__(self) -> None:
        self._names: dict[str, str] = {}                # node_id -> name; kept after a peer has left
        self._files: set[str] = set()                   # file IDs already shown
        self._transfers: dict[str, dict] = {}           # running transfers: transfer_id -> its started event
        self._shown_percent: dict[str, int] = {}

    def _name(self, node_id: str) -> str:
        return self._names.get(node_id, node_id[:SHORT_ID])

    def lines(self, event: Event) -> list[str]:
        """The lines to print for this event. Often none: not every event is worth a line."""
        d, kind = event.data, event.kind
        if kind == PEER_JOINED:
            self._names[d["node_id"]] = d["name"]
            return [f"* {d['name']} joined ({d['node_id'][:SHORT_ID]}, {d['host']}:{d['port']})"]
        if kind == PEER_LEFT:
            return [f"* {d['name']} left ({d['reason']})"]
        if kind == PEER_STATUS:
            return [f"* {self._name(d['node_id'])} {'answers again' if d['reachable'] else 'does not answer'}"]
        if kind == MESSAGE:
            return [f"[{d['from_name']}{', private' if d['private'] else ''}] {d['text']}"]
        if kind == MESSAGE_ACKED:
            return [f"  (delivered to {self._name(d['peer_id'])}, {d['rtt_ms']:.1f} ms)"]
        if kind == FILE_AVAILABLE:
            if d["file_id"] in self._files:
                return []                               # only one more peer has it
            self._files.add(d["file_id"])
            return [f"* new file: {d['name']} ({format_size(d['size'])}). Type /get {d['file_id'][:SHORT_ID]}"]
        if kind == LOG:
            return [f"* {d['level']}: {d['text']}"]
        return self._transfer_lines(kind, d)

    def _transfer_lines(self, kind: str, d: dict) -> list[str]:
        transfer_id = d["transfer_id"]
        if kind == TRANSFER_STARTED:
            self._transfers[transfer_id] = d
            self._shown_percent[transfer_id] = 0
            return [f"* downloading {d['name']} ({format_size(d['size'])}) from "
                    + ", ".join(self._name(s) for s in d["sources"])]
        if kind == TRANSFER_PEER_FAILED:
            return [f"* stopped using {self._name(d['node_id'])}: {d['reason']}"]
        started = self._transfers.get(transfer_id, {})
        name = started.get("name", "the file")          # it can fail before it has started
        if kind == TRANSFER_WAITING:
            return [f"* {name}: waiting for the others to come back, up to {d['timeout_s']:g} seconds"]
        if kind == TRANSFER_PROGRESS:
            percent = 100 * d["done_chunks"] // max(1, d["total_chunks"])
            if percent >= 100 or percent < self._shown_percent.get(transfer_id, 0) + _PROGRESS_STEP:
                return []                               # one line per 10%, not 5 per second
            self._shown_percent[transfer_id] = percent
            return [f"  {name}: {percent}%"]
        self._transfers.pop(transfer_id, None)
        self._shown_percent.pop(transfer_id, None)
        if kind == TRANSFER_FAILED:
            return [f"* could not download {name}: {d['reason']}"]
        if kind == TRANSFER_DONE:
            return [f"* downloaded and checked: {d['path']}",
                    f"  {d['duration_s']:.2f} s, {d['throughput_MBps']:.1f} MB/s, chunks: "
                    + (", ".join(f"{self._name(s)} {n}" for s, n in sorted(d["per_peer"].items())) or "none")]
        return []


# ---------------------------------------------------------------------- the UI

class Cli:

    def __init__(self, node: Node):
        self.node = node

    def run(self) -> None:
        """Read commands until /quit, Ctrl+C or the end of the input. Stops the node at the end."""
        printer = threading.Thread(target=self._print_events, name="cli-events", daemon=True)
        self._print(f"PeerSync: {self.node.name} ({self.node.node_id[:SHORT_ID]}), listening on port "
                    f"{self.node.port}. Type /help for the commands.")
        printer.start()
        try:
            while self.execute(input()):
                pass
        except (EOFError, KeyboardInterrupt):
            pass
        finally:
            self.node.stop()
            self.node.events.put(None)      # after the last event: ends the printer thread
            printer.join(self.node.settings.LEAVE_WAIT_S)

    def execute(self, line: str) -> bool:
        """Carry out one line. Returns False if the UI should end. Never raises an Exception."""
        try:
            command = parse_command(line)
            if command is None:
                return True
            if command.name == "/quit":
                return False
            self._print(*self._run(command))
        except CommandError as e:
            self._print(f"error: {e.lines[0]}", *e.lines[1:])
        except (ValueError, OSError) as e:  # no such file, message too long, peer has just left, ...
            self._print(f"error: {e}")
        except Exception:
            log.exception("command failed: %.200r", line)
            self._print("error: something went wrong. The details are in node.log")
        return True

    def _run(self, command: Command) -> list[str]:
        """Carry out a command and return the lines to print."""
        if command.name == "/peers":
            return [f"  {p.node_id[:SHORT_ID]}  {p.name}  {p.host}:{p.port}{'' if p.reachable else '  (does not answer)'}"
                    for p in self.node.peers()] or ["no peers connected"]
        if command.name == "/all":
            if not self.node.peers():
                raise CommandError("no peers connected, so nobody would get this message")
            self.node.send_broadcast(command.text)
            return []                       # "delivered to ..." follows as an event
        if command.name == "/msg":
            self.node.send_private(find_peer(command.target, self.node.peers()).node_id, command.text)
            return []
        if command.name == "/share":
            file_id = self.node.share_file(command.text)
            return [f"sharing {command.text} (ID {file_id[:SHORT_ID]})"]
        if command.name == "/files":
            return self._list_files()
        if command.name == "/get":
            self.node.download(find_file(command.text, self.node.remote_files()).file_id)
            return []                       # "downloading ..." follows as an event
        if command.name == "/transfers":
            return [format_transfer(t) for t in self.node.transfers()] or ["no downloads yet"]
        return [f"  {f'{name} {arguments}':24}{what}" for name, (arguments, what) in COMMANDS.items()]

    def _list_files(self) -> list[str]:
        shared, remote = self.node.shared_files(), self.node.remote_files()
        mine = [f"  {f.manifest.file_id[:SHORT_ID]}  {format_size(f.manifest.size):>9}  {f.manifest.name}" for f in shared]
        theirs = [f"  {f.file_id[:SHORT_ID]}  {format_size(f.size):>9}  {f.name}  (from {len(f.holders)})" for f in remote]
        return ["you share:", *(mine or ["  nothing"]), "you can download:", *(theirs or ["  nothing"])]

    def _print_events(self) -> None:
        formatter = EventFormatter()
        while (event := self.node.events.get()) is not None:
            try:
                self._print(*formatter.lines(event))
            except Exception:               # one strange event must not end this thread
                log.exception("could not print an event: %s", event.kind)

    @staticmethod
    def _print(*lines: str) -> None:
        """Print whole lines. One single write, so two threads can't mix their lines."""
        if not lines:
            return
        try:
            print("".join(f"{clean(line)}\n" for line in lines), end="", flush=True)
        except OSError as e:                # whoever was reading our output is gone
            log.warning("could not print: %s", e)
