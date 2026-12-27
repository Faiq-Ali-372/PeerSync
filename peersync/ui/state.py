"""What the window should show (plan §10, P11b).

There is no Tkinter in here, so everything can be tested without a window. The window gives
every event to GuiState.apply(), and then redraws only what take_changes() returns.
"""

import time
from collections import Counter, deque
from dataclasses import dataclass, field
from typing import Callable

from peersync.events import (FILE_AVAILABLE, LOG, MESSAGE, MESSAGE_ACKED, PEER_JOINED, PEER_LEFT, PEER_STATUS,
                             TRANSFER_DONE, TRANSFER_FAILED, TRANSFER_PEER_FAILED, TRANSFER_PROGRESS,
                             TRANSFER_STARTED, TRANSFER_WAITING, Event)
from peersync.file_store import SharedFile
from peersync.ui.cli import SHORT_ID, clean, format_size
from peersync.ui.theme import LIGHT

MAX_CHAT_LINES = 1000                       # in each conversation
MAX_CONVERSATIONS = 100                     # with people who have left, the oldest ones are forgotten
MAX_LINE_CHARS = 1000                       # Tk needs over a second to draw a line of 64,000
MAX_TRANSFERS = 50                          # older finished downloads disappear from the window
MAX_SQUARES = 240                           # a file with more pieces shows several pieces per square
SPEED_S = 2.0                               # the speed of a person is measured over this time

# Colours that people with colour blindness can tell apart (Okabe and Ito).
EVERYONE = "Everyone"

Place = tuple[str | None, int]              # a chat line: its conversation (None = everyone) and its number there


def initials(name: str) -> str:
    """Up to two letters for the coloured tile of a person."""
    return "".join(word[0] for word in name.split()[:2]).upper()[:2] or "?"


def shorten(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:limit - 1] + "…"


@dataclass
class PeerRow:
    node_id: str
    name: str
    reachable: bool = True
    address: str = field(default="", compare=False)
    delay_ms: float | None = field(default=None, compare=False)     # of the last message it confirmed


@dataclass
class ChatLine:
    kind: str                               # "in", "own", "info" or "error"
    time: str
    who: str                                # empty for "info" and "error"
    text: str
    status: str = ""                        # own messages: has it arrived?
    receivers: int = 0
    rtts_ms: list[float] = field(default_factory=list)
    from_id: str = ""                       # who sent it, for the colour


class Conversation:
    """The messages with everyone, or with one person. Old lines are dropped; the numbers go on."""

    def __init__(self, first_line: int = 0) -> None:
        self.lines: deque[ChatLine] = deque()
        self.first_line = first_line        # number of the oldest line that is kept
        self.unread = 0

    def add(self, line: ChatLine) -> int:
        self.lines.append(line)
        if len(self.lines) > MAX_CHAT_LINES:
            self.lines.popleft()
            self.first_line += 1
        return self.first_line + len(self.lines) - 1

    def line(self, number: int) -> ChatLine | None:
        """A line by its number, or None if it is too old to be kept."""
        return self.lines[number - self.first_line] if number >= self.first_line else None


class Squares:
    """A file as squares, each in the colour of the person who sent it.

    A progress event says how many pieces each person has sent so far, but not which ones. So the
    squares are filled in the order in which the pieces arrive, and not by their place in the file.
    """

    def __init__(self, pieces: int):
        self.pieces = pieces
        self.per_square = max(1, -(-pieces // MAX_SQUARES))         # rounded up
        self.count = -(-pieces // self.per_square)
        self.owners: list[str] = []                     # who sent most of each square that is complete
        self._arrived = 0
        self._seen: Counter[str] = Counter()            # pieces per person that are already in the squares
        self._open: Counter[str] = Counter()            # the same, for the square that is being filled

    def update(self, per_peer: dict[str, int]) -> None:
        new = Counter(per_peer) - self._seen            # only what has been added
        while new and self._arrived < self.pieces:
            for node_id in list(new):                   # one each in turn: the exact order isn't known
                self._add(node_id)
                new[node_id] -= 1
                if not new[node_id]:
                    del new[node_id]

    def _add(self, node_id: str) -> None:
        if self._arrived == self.pieces:
            return
        self._arrived += 1
        self._seen[node_id] += 1
        self._open[node_id] += 1
        if self._arrived == self.pieces or self._arrived % self.per_square == 0:
            self.owners.append(self._open.most_common(1)[0][0])
            self._open.clear()


@dataclass
class FileRow:
    file_id: str
    name: str
    size: int
    holders: set[str] = field(default_factory=set)      # peers that have it
    mine: bool = False


@dataclass
class TransferRow:
    transfer_id: str
    name: str
    state: str = "running"                  # "running", "done" or "failed"
    percent: float = 0.0
    detail: str = "looking for sources"
    per_peer: dict[str, int] = field(default_factory=dict)
    file_id: str = field(default="", compare=False)
    size: int = field(default=0, compare=False)
    duration_s: float = field(default=0.0, compare=False)
    squares: Squares | None = field(default=None, compare=False)    # None until we know the number of pieces
    samples: deque[tuple[float, dict[str, int]]] = field(default_factory=deque, compare=False)  # (time, per_peer)
    waiting_s: float | None = None          # all senders are lost: we wait this long for them

    def pieces(self, per_peer: dict[str, int], total: int, now: float) -> None:
        """Take over what a progress event says."""
        if self.squares is None:
            self.squares = Squares(total)
        self.per_peer = per_peer
        self.squares.update(per_peer)
        self.samples.append((now, per_peer))
        self._forget_old_samples(now)

    def _forget_old_samples(self, now: float) -> None:
        while len(self.samples) > 1 and self.samples[1][0] <= now - SPEED_S:
            self.samples.popleft()          # the one before the last SPEED_S stays, to compare with

    def speeds(self, now: float) -> dict[str, float]:
        """MB/s of each person who has sent something in the last SPEED_S."""
        if self.state != "running" or not self.samples or not self.squares or not self.squares.pieces:
            return {}
        self._forget_old_samples(now)
        (since, before), (_, latest) = self.samples[0], self.samples[-1]
        seconds = now - since
        if seconds <= 0:                    # nothing measured yet, or the clock was changed
            return {}
        mb_per_piece = self.size / self.squares.pieces / 1e6
        return {node_id: (count - before.get(node_id, 0)) * mb_per_piece / seconds
                for node_id, count in latest.items() if count > before.get(node_id, 0)}


@dataclass
class Finished:
    """A completed download, for the speed page."""
    name: str
    size: int
    per_peer: dict[str, int]
    duration_s: float


class GuiState:
    """What the window should show, kept up to date by events.

    `changed` collects what is new since the window last looked, so that only this is redrawn.
    Used by the main thread only, so it needs no lock.
    """

    def __init__(self, name: str):
        self.name = name
        self.peers: dict[str, PeerRow] = {}
        self.files: dict[str, FileRow] = {}
        self.transfers: dict[str, TransferRow] = {}
        self.conversations: dict[str | None, Conversation] = {None: Conversation()}
        self.current: str | None = None                 # the conversation on the screen; our messages go there
        self.finished: deque[Finished] = deque(maxlen=MAX_TRANSFERS)
        self.changed: dict[tuple[str, str | Place | None], None] = {}   # ("peer", node_id), ("chat", place), ...
        self.reading = True                             # False while something else covers the conversation
        self.new_download: str | None = None            # file_id of a download that nobody clicked on, until it is shown
        self.toast: tuple[str, bool] | None = None      # the last notice and if it is an error, until it is shown
        self._people: dict[str, None] = {}              # everyone who was here, in the order they came
        self._now = 0.0                                 # when the current event was created
        self._speed_sums: dict[int, tuple[float, float]] = {}       # number of senders -> (MB, seconds)
        self._wires: dict[str, int] = {}                # node_id -> number of its wire colour
        self._lines_added = 0                           # in all conversations together
        self._names: dict[str, str] = {}                # kept after a peer has left
        self._own: dict[str, Place] = {}                # msg_id -> its line
        self._early_acks: dict[str, list[float]] = {}   # an ACK can arrive before we know our msg_id
        self._shared: set[str] = set()
        self._handlers: dict[str, Callable[[dict, str], None]] = {
            PEER_JOINED: self._peer_joined, PEER_LEFT: self._peer_left, PEER_STATUS: self._peer_status,
            MESSAGE: self._message, MESSAGE_ACKED: self._acked, FILE_AVAILABLE: self._file,
            TRANSFER_STARTED: self._started, TRANSFER_PROGRESS: self._progress,
            TRANSFER_PEER_FAILED: self._source_failed, TRANSFER_WAITING: self._waiting,
            TRANSFER_DONE: self._done, TRANSFER_FAILED: self._failed,
            LOG: lambda d, at: self._add_line(ChatLine("info" if d["level"] == "info" else "error", at, "", d["text"]),
                                              self.current),
        }

    def apply(self, event: Event) -> None:
        self._now = event.ts
        self._handlers[event.kind](event.data, time.strftime("%H:%M", time.localtime(event.ts)))

    def take_changes(self) -> list[tuple[str, str | Place | None]]:
        changes = list(self.changed)
        self.changed.clear()
        return changes

    def peer_name(self, node_id: str) -> str:
        return self._names.get(node_id, node_id[:SHORT_ID])

    def wire(self, node_id: str) -> int | None:
        """The number of this person's wire colour, or None (grey) if all are taken."""
        return self._wires.get(node_id)

    def _give_wire(self, node_id: str) -> None:
        """The first colour that nobody had yet, else one of somebody who has left."""
        online = {self._wires[p] for p in self.peers if p != node_id and p in self._wires}
        if self._wires.get(node_id, -1) in {-1} | online:           # back after a break: keeps its colour if it is free
            self._wires.pop(node_id, None)
            free = [n for n in range(len(LIGHT.wires)) if n not in online]
            new = [n for n in free if n not in self._wires.values()]
            if free:
                self._wires[node_id] = (new or free)[0]

    # ------------------------------------------------------------------ peers

    def _peer_joined(self, d: dict, at: str) -> None:
        name = self._names[d["node_id"]] = clean(d["name"])
        self.peers[d["node_id"]] = PeerRow(d["node_id"], name, address=f"{d['host']}:{d['port']}")
        self._people.setdefault(d["node_id"])
        self._give_wire(d["node_id"])
        self.changed["peer", d["node_id"]] = None
        self._add_line(ChatLine("info", at, "", f"{name} joined"), None)

    def _peer_left(self, d: dict, at: str) -> None:
        node_id = d["node_id"]
        self.peers.pop(node_id, None)
        self.changed["peer", node_id] = None
        why = {"bye": "", "timeout": " (no answer)"}.get(d["reason"], " (connection lost)")
        self._add_line(ChatLine("info", at, "", f"{clean(d['name'])} left{why}"), None)
        for file in [f for f in self.files.values() if node_id in f.holders]:
            file.holders.discard(node_id)
            self._file_changed(file)

    def people(self) -> list[str]:
        """Who gets a line in the window, always in the same order. Somebody who left stays while it matters."""
        sending = {p for t in self.transfers.values() if t.state == "running" for p in t.per_peer}
        for node_id in [p for p in self._people if p not in self.peers]:
            conversation = self.conversations.get(node_id)
            if node_id != self.current and node_id not in sending and not (conversation and conversation.lines):
                del self._people[node_id]
        return list(self._people)

    def speeds(self, now: float) -> dict[str, float]:
        """MB/s of everyone who sends us something, in all downloads together."""
        total: dict[str, float] = {}
        for row in self.transfers.values():
            for node_id, speed in row.speeds(now).items():
                total[node_id] = total.get(node_id, 0.0) + speed
        return total

    def _peer_status(self, d: dict, at: str) -> None:
        peer = self.peers.get(d["node_id"])
        if peer is not None:
            peer.reachable = d["reachable"]
            self.changed["peer", peer.node_id] = None

    # ------------------------------------------------------------------- chat

    def conversation(self, key: str | None) -> Conversation:
        """The messages with this person, or with everyone (None)."""
        if key not in self.conversations:
            old = [k for k in self.conversations if k is not None and k not in self.peers and k != self.current]
            for k in old[:max(0, len(self.conversations) + 1 - MAX_CONVERSATIONS)]:
                del self.conversations[k]
                self.changed["peer", k] = None
            # No number is used twice, also if this person had a conversation that was forgotten. Else a late
            # delivery could be shown at the wrong message.
            self.conversations[key] = Conversation(self._lines_added)
        return self.conversations[key]

    def open(self, key: str | None) -> None:
        """The user chose this conversation. From now on our messages go there, and nowhere else."""
        self.current = key
        self.conversation(key).unread = 0
        self.changed["peer", key] = None

    def _add_line(self, line: ChatLine, key: str | None) -> Place:
        length = len(line.text)
        line.text = clean(line.text[:MAX_LINE_CHARS])[:MAX_LINE_CHARS]      # cut first: clean() checks every character
        if length > MAX_LINE_CHARS:
            line.text += f"… (shortened; the message has {length:,} characters)"
        place = key, self.conversation(key).add(line)
        self._lines_added += 1
        self.changed["chat", place] = None
        return place

    def line(self, place: Place) -> ChatLine | None:
        """A chat line, or None if it is too old to be kept."""
        conversation = self.conversations.get(place[0])
        return conversation.line(place[1]) if conversation is not None else None

    def notice(self, text: str, error: bool = False) -> None:
        """Tell the user something, in the conversation that is on the screen."""
        self._add_line(ChatLine("error" if error else "info", time.strftime("%H:%M"), "", text), self.current)
        self.toast = shorten(clean(text[:MAX_LINE_CHARS]), 160), error

    def _message(self, d: dict, at: str) -> None:
        key = d["from_id"] if d["private"] else None
        # The name this peer joined with. The one in the message could be somebody else's.
        self._add_line(ChatLine("in", at, self.peer_name(d["from_id"]), d["text"], from_id=d["from_id"]), key)
        if key != self.current or not self.reading:
            self.conversation(key).unread += 1
            self.changed["peer", key] = None

    def add_own(self, text: str, target: str | None) -> Place:
        """Show our own message at once. sent() or not_sent() follows when we know how it went."""
        return self._add_line(ChatLine("own", time.strftime("%H:%M"), self.name, text, "sending…",
                                       receivers=len(self.peers) if target is None else 1), target)

    def sent(self, place: Place, msg_id: str) -> None:
        early, line = self._early_acks.pop(msg_id, []), self.line(place)
        if line is None:
            return
        self._own[msg_id] = place
        line.status = "sent"
        self.changed["chat", place] = None
        for rtt_ms in early:
            self._delivered(msg_id, rtt_ms)

    def not_sent(self, place: Place, reason: str) -> None:
        line = self.line(place)
        if line is not None:
            line.status = f"not sent: {clean(reason)}"
            self.changed["chat", place] = None

    def _acked(self, d: dict, at: str) -> None:
        if d["peer_id"] in self.peers:
            self.peers[d["peer_id"]].delay_ms = d["rtt_ms"]
        if d["msg_id"] in self._own:
            self._delivered(d["msg_id"], d["rtt_ms"])
        else:
            self._early_acks.setdefault(d["msg_id"], []).append(d["rtt_ms"])
            while len(self._early_acks) > MAX_CHAT_LINES:
                del self._early_acks[next(iter(self._early_acks))]

    def _delivered(self, msg_id: str, rtt_ms: float) -> None:
        place = self._own[msg_id]
        line = self.line(place)
        if line is None:
            del self._own[msg_id]
            return
        line.rtts_ms.append(rtt_ms)
        count = "" if line.receivers == 1 else f" to {len(line.rtts_ms)} of {line.receivers}"
        line.status = f"delivered{count}, {max(line.rtts_ms):.1f} ms"
        self.changed["chat", place] = None
        if len(line.rtts_ms) >= line.receivers:
            del self._own[msg_id]           # nothing more will come

    # ------------------------------------------------------------------ files

    def _file(self, d: dict, at: str) -> None:
        file = self.files.setdefault(d["file_id"], FileRow(d["file_id"], clean(d["name"]), d["size"]))
        file.holders = set(d["holders"]) & self.peers.keys()
        self._file_changed(file)

    def set_shared(self, shared: list[SharedFile]) -> None:
        """Our own files. There is no event for them, so the window asks for the list each time."""
        manifests = {f.manifest.file_id: f.manifest for f in shared}
        for file_id in manifests.keys() ^ self._shared:
            if file_id in manifests:
                m = manifests[file_id]
                self.files.setdefault(file_id, FileRow(file_id, clean(m.name), m.size)).mine = True
            else:
                self.files[file_id].mine = False
            self._file_changed(self.files[file_id])
        self._shared = set(manifests)

    def _file_changed(self, file: FileRow) -> None:
        if not file.holders and not file.mine:
            self.files.pop(file.file_id, None)          # nobody has it any more
        self.changed["file", file.file_id] = None

    # -------------------------------------------------------------- transfers

    def requested(self, transfer_id: str, name: str, file_id: str = "") -> None:
        """The user started this download. Its first event comes only when its sources are known."""
        self._transfer(transfer_id, name).file_id = file_id

    def download_of(self, file_id: str) -> TransferRow | None:
        """The newest download of this file."""
        return next((t for t in reversed(self.transfers.values()) if t.file_id == file_id), None)

    def _transfer(self, transfer_id: str, name: str = "") -> TransferRow:
        if transfer_id not in self.transfers:
            self.transfers[transfer_id] = TransferRow(transfer_id, name)
            self._drop_old_transfers()
        self.changed["transfer", transfer_id] = None
        return self.transfers[transfer_id]

    def _drop_old_transfers(self) -> None:
        """Keep at most MAX_TRANSFERS, but never drop one that is still running."""
        finished = [t.transfer_id for t in self.transfers.values() if t.state != "running"]
        for old in finished[:max(0, len(self.transfers) - MAX_TRANSFERS)]:
            del self.transfers[old]
            self.changed["transfer", old] = None

    def _started(self, d: dict, at: str) -> None:
        if d["transfer_id"] not in self.transfers:      # else it is on the screen already, or the user has moved on
            self.new_download = d["file_id"]
        row = self._transfer(d["transfer_id"])
        sources, row.size = len(d["sources"]), d["size"]
        row.file_id = d["file_id"]
        row.samples.append((self._now, {}))             # nothing has arrived yet: speeds are measured from here
        row.name, row.detail = clean(d["name"]), f"{format_size(d['size'])} from {sources} peer{'s' * (sources != 1)}"

    def _progress(self, d: dict, at: str) -> None:
        row = self._transfer(d["transfer_id"])
        row.waiting_s = None                # a piece has arrived, so somebody is back
        row.pieces(d["per_peer"], d["total_chunks"], self._now)
        row.percent = 100 * d["done_chunks"] / max(1, d["total_chunks"])

    def _source_failed(self, d: dict, at: str) -> None:
        self.notice(f"{self._transfer(d['transfer_id']).name}: stopped using {self.peer_name(d['node_id'])}: {d['reason']}")

    def _waiting(self, d: dict, at: str) -> None:
        self._transfer(d["transfer_id"]).waiting_s = d["timeout_s"]

    def _done(self, d: dict, at: str) -> None:
        row = self._transfer(d["transfer_id"])
        row.pieces(d["per_peer"], sum(d["per_peer"].values()), self._now)
        row.state, row.percent, row.duration_s = "done", 100.0, d["duration_s"]
        senders, seconds = sum(pieces > 0 for pieces in d["per_peer"].values()), d["duration_s"]
        if senders and seconds > 0:         # an empty file has no speed
            self.finished.append(Finished(row.name, row.size, d["per_peer"], seconds))
            mb, s = self._speed_sums.get(senders, (0.0, 0.0))
            self._speed_sums[senders] = mb + d["throughput_MBps"] * seconds, s + seconds
        row.detail = f"done and checked in {d['duration_s']:.1f} s, {d['throughput_MBps']:.1f} MB/s"
        self.notice(f"downloaded {d['path']}")
        self._drop_old_transfers()

    def average_speeds(self) -> dict[int, float]:
        """Number of senders -> MB/s, over all downloads since the program started."""
        return {senders: mb / s for senders, (mb, s) in sorted(self._speed_sums.items())}

    def _failed(self, d: dict, at: str) -> None:
        row = self._transfer(d["transfer_id"])
        row.state, row.detail = "failed", f"failed: {clean(d['reason'])}"
        self._drop_old_transfers()
