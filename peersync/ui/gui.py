"""Tkinter GUI (plan §10, P11).

Tkinter may be used by one thread only, the main thread. So nothing here waits for the
network. The main thread looks into `node.events` every 100 ms and shows what is new. Calls
that may take long (sending to a slow peer, hashing a file to share) run in other threads,
which hand their result back through a queue. That is why the window never freezes.

    GuiState    what the window should show. No Tkinter in it, so it is tested without a window
    Gui         the window. It copies the changes in GuiState to the widgets
"""

import contextlib
import ctypes
import logging
import queue
import threading
import time
import tkinter as tk
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from tkinter import filedialog, font, ttk
from typing import Callable

from peersync.app import set_full_speed
from peersync.events import (FILE_AVAILABLE, LOG, MESSAGE, MESSAGE_ACKED, PEER_JOINED, PEER_LEFT, PEER_STATUS,
                             TRANSFER_DONE, TRANSFER_FAILED, TRANSFER_PEER_FAILED, TRANSFER_PROGRESS,
                             TRANSFER_STARTED, Event)
from peersync.file_store import SharedFile
from peersync.node import Node
from peersync.ui.cli import SHORT_ID, clean, format_size

log = logging.getLogger(__name__)

POLL_MS = 100                               # how often the window looks for events
BUSY_MS = 10                                # the same, while more events are waiting
EVENTS_PER_TICK = 50                        # more at once would freeze the window for a moment
CARDS_PER_TICK = 3                          # downloads drawn at once; these take the longest
CALM_S = 2.0                                # without work for this long: Windows may save power again
MAX_CHAT_LINES = 1000
MAX_LINE_CHARS = 1000                       # Tk needs over a second to draw a line of 64,000
MAX_TRANSFERS = 50                          # older finished downloads disappear from the window

# Colours that people with colour blindness can tell apart (Okabe and Ito).
PEER_COLOURS = ("#0072B2", "#E69F00", "#009E73", "#CC79A7", "#56B4E9", "#D55E00", "#F0E442", "#555555")
EVERYONE = "Everyone"


class WindowError(OSError):
    """No window can be opened, for example because there is no display."""


def shorten(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:limit - 1] + "…"


# ------------------------------------------------------------------------ state

@dataclass
class PeerRow:
    node_id: str
    name: str
    reachable: bool = True


@dataclass
class ChatLine:
    kind: str                               # "in", "private", "own", "info" or "error"
    time: str
    who: str                                # empty for "info" and "error"
    text: str
    status: str = ""                        # own messages: has it arrived?
    receivers: int = 0
    rtts_ms: list[float] = field(default_factory=list)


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
        self.chat: deque[ChatLine] = deque()
        self.first_line = 0                             # number of the oldest line that is kept
        self.changed: dict[tuple[str, str | int], None] = {}        # ("peer", node_id), ("chat", number), ...
        self._names: dict[str, str] = {}                # kept after a peer has left
        self._numbers: dict[str, int] = {}              # node_id -> order of first use, for its colour
        self._own: dict[str, int] = {}                  # msg_id -> line number
        self._early_acks: dict[str, list[float]] = {}   # an ACK can arrive before we know our msg_id
        self._shared: set[str] = set()
        self._handlers: dict[str, Callable[[dict, str], None]] = {
            PEER_JOINED: self._peer_joined, PEER_LEFT: self._peer_left, PEER_STATUS: self._peer_status,
            MESSAGE: self._message, MESSAGE_ACKED: self._acked, FILE_AVAILABLE: self._file,
            TRANSFER_STARTED: self._started, TRANSFER_PROGRESS: self._progress,
            TRANSFER_PEER_FAILED: self._source_failed, TRANSFER_DONE: self._done, TRANSFER_FAILED: self._failed,
            LOG: lambda d, at: self._add_line(ChatLine("info" if d["level"] == "info" else "error", at, "", d["text"])),
        }

    def apply(self, event: Event) -> None:
        self._handlers[event.kind](event.data, time.strftime("%H:%M", time.localtime(event.ts)))

    def take_changes(self) -> list[tuple[str, str | int]]:
        changes = list(self.changed)
        self.changed.clear()
        return changes

    def peer_name(self, node_id: str) -> str:
        return self._names.get(node_id, node_id[:SHORT_ID])

    def peer_colour(self, node_id: str) -> str:
        """The same colour for a peer in every download."""
        number = self._numbers.setdefault(node_id, len(self._numbers))
        return PEER_COLOURS[number % len(PEER_COLOURS)]

    # ------------------------------------------------------------------ peers

    def _peer_joined(self, d: dict, at: str) -> None:
        name = self._names[d["node_id"]] = clean(d["name"])
        self.peers[d["node_id"]] = PeerRow(d["node_id"], name)
        self.changed["peer", d["node_id"]] = None
        self._add_line(ChatLine("info", at, "", f"{name} joined"))

    def _peer_left(self, d: dict, at: str) -> None:
        node_id = d["node_id"]
        self.peers.pop(node_id, None)
        self.changed["peer", node_id] = None
        why = {"bye": "", "timeout": " (no answer)"}.get(d["reason"], " (connection lost)")
        self._add_line(ChatLine("info", at, "", f"{clean(d['name'])} left{why}"))
        for file in [f for f in self.files.values() if node_id in f.holders]:
            file.holders.discard(node_id)
            self._file_changed(file)

    def _peer_status(self, d: dict, at: str) -> None:
        peer = self.peers.get(d["node_id"])
        if peer is not None:
            peer.reachable = d["reachable"]
            self.changed["peer", peer.node_id] = None

    # ------------------------------------------------------------------- chat

    def _add_line(self, line: ChatLine) -> int:
        length = len(line.text)
        line.text = clean(line.text[:MAX_LINE_CHARS])[:MAX_LINE_CHARS]      # cut first: clean() checks every character
        if length > MAX_LINE_CHARS:
            line.text += f"… (shortened; the message has {length:,} characters)"
        self.chat.append(line)
        if len(self.chat) > MAX_CHAT_LINES:
            self.chat.popleft()
            self.first_line += 1
        number = self.first_line + len(self.chat) - 1
        self.changed["chat", number] = None
        return number

    def line(self, number: int) -> ChatLine | None:
        """A chat line by its number, or None if it is too old to be kept."""
        return self.chat[number - self.first_line] if number >= self.first_line else None

    def notice(self, text: str, error: bool = False) -> None:
        self._add_line(ChatLine("error" if error else "info", time.strftime("%H:%M"), "", text))

    def _message(self, d: dict, at: str) -> None:
        kind, private = ("private", " (private)") if d["private"] else ("in", "")
        # The name this peer joined with. The one in the message could be somebody else's.
        self._add_line(ChatLine(kind, at, self.peer_name(d["from_id"]) + private, d["text"]))

    def add_own(self, text: str, target: str | None) -> int:
        """Show our own message at once. sent() or not_sent() follows when we know how it went."""
        who = f"{self.name} → {EVERYONE if target is None else self.peer_name(target)}"
        return self._add_line(ChatLine("own", time.strftime("%H:%M"), who, text, "sending…",
                                       receivers=len(self.peers) if target is None else 1))

    def sent(self, number: int, msg_id: str) -> None:
        early, line = self._early_acks.pop(msg_id, []), self.line(number)
        if line is None:
            return
        self._own[msg_id] = number
        line.status = "sent"
        self.changed["chat", number] = None
        for rtt_ms in early:
            self._delivered(msg_id, rtt_ms)

    def not_sent(self, number: int, reason: str) -> None:
        line = self.line(number)
        if line is not None:
            line.status = f"not sent: {clean(reason)}"
            self.changed["chat", number] = None

    def _acked(self, d: dict, at: str) -> None:
        if d["msg_id"] in self._own:
            self._delivered(d["msg_id"], d["rtt_ms"])
        else:
            self._early_acks.setdefault(d["msg_id"], []).append(d["rtt_ms"])
            while len(self._early_acks) > MAX_CHAT_LINES:
                del self._early_acks[next(iter(self._early_acks))]

    def _delivered(self, msg_id: str, rtt_ms: float) -> None:
        number = self._own[msg_id]
        line = self.line(number)
        if line is None:
            del self._own[msg_id]
            return
        line.rtts_ms.append(rtt_ms)
        count = "" if line.receivers == 1 else f" to {len(line.rtts_ms)} of {line.receivers}"
        line.status = f"delivered{count}, {max(line.rtts_ms):.1f} ms"
        self.changed["chat", number] = None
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

    def requested(self, transfer_id: str, name: str) -> None:
        """The user started this download. Its first event comes only when its sources are known."""
        self._transfer(transfer_id, name)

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
        row = self._transfer(d["transfer_id"])
        sources = len(d["sources"])
        row.name, row.detail = clean(d["name"]), f"{format_size(d['size'])} from {sources} peer{'s' * (sources != 1)}"

    def _progress(self, d: dict, at: str) -> None:
        row = self._transfer(d["transfer_id"])
        row.per_peer = d["per_peer"]
        row.percent = 100 * d["done_chunks"] / max(1, d["total_chunks"])

    def _source_failed(self, d: dict, at: str) -> None:
        self.notice(f"{self._transfer(d['transfer_id']).name}: stopped using {self.peer_name(d['node_id'])}: {d['reason']}")

    def _done(self, d: dict, at: str) -> None:
        row = self._transfer(d["transfer_id"])
        row.state, row.percent, row.per_peer = "done", 100.0, d["per_peer"]
        row.detail = f"done and checked in {d['duration_s']:.1f} s, {d['throughput_MBps']:.1f} MB/s"
        self.notice(f"downloaded {d['path']}")
        self._drop_old_transfers()

    def _failed(self, d: dict, at: str) -> None:
        row = self._transfer(d["transfer_id"])
        row.state, row.detail = "failed", f"failed: {clean(d['reason'])}"
        self._drop_old_transfers()


# ----------------------------------------------------------------------- window

class TransferCard:
    """One download: its name, a progress bar, and who sent how many of its chunks."""

    def __init__(self, parent: tk.Widget, state: GuiState):
        self._state = state
        self._per_peer: dict[str, int] = {}
        self.frame = ttk.Frame(parent, padding=(0, 0, 0, 12))
        self.title = ttk.Label(self.frame)
        self.title.pack(fill="x")
        self.bar = ttk.Progressbar(self.frame, maximum=100)
        self.bar.pack(fill="x", pady=2)
        self.detail = ttk.Label(self.frame, style="Dim.TLabel")
        self.detail.pack(fill="x")
        background = ttk.Style().lookup("TFrame", "background")
        self._shares = tk.Canvas(self.frame, height=1, highlightthickness=0, background=background)
        self._shares.pack(fill="x")
        self._shares.bind("<Configure>", lambda event: self._draw_shares())
        self._font = font.nametofont("TkSmallCaptionFont")

    def show(self, row: TransferRow) -> None:
        self.title["text"] = shorten(row.name or "download", 60)
        self.bar["value"] = row.percent
        self.detail["text"] = shorten(f"{row.percent:.0f}%, {row.detail}" if row.state == "running" else row.detail, 90)
        self.detail["style"] = "Error.TLabel" if row.state == "failed" else "Dim.TLabel"
        if row.per_peer != self._per_peer:
            self._per_peer = row.per_peer
            self._draw_shares()

    def _draw_shares(self) -> None:
        """A bar divided between the sources, with the numbers below. It shows the load balancing."""
        canvas, per_peer = self._shares, self._per_peer
        canvas.delete("all")
        if not per_peer:
            canvas["height"] = 1
            return
        width, total = canvas.winfo_width(), sum(per_peer.values())
        line, x, y, start = self._font.metrics("linespace"), 0, 12, 0
        for node_id, chunks in sorted(per_peer.items()):
            colour = self._state.peer_colour(node_id)
            end = start + chunks
            canvas.create_rectangle(width * start / total, 2, width * end / total, 8, fill=colour, width=0)
            start = end
            text = f"{shorten(self._state.peer_name(node_id), 20)}: {chunks}"
            needed = line + self._font.measure(text)
            if x and x + needed > width:    # next row of the legend
                x, y = 0, y + line
            canvas.create_rectangle(x, y + line // 4, x + line // 2, y + 3 * line // 4, fill=colour, width=0)
            canvas.create_text(x + 3 * line // 4, y, text=text, font=self._font, anchor="nw")
            x += needed + line
        if int(canvas["height"]) != y + line:
            canvas["height"] = y + line


class Gui:

    def __init__(self, node: Node, root: tk.Tk | None = None):
        self.node = node
        if root is None:
            _sharp_text()
            try:
                root = tk.Tk()
            except tk.TclError as e:
                raise WindowError(str(e)) from e
        self.root = root
        self.state = GuiState(node.name)
        self._target: str | None = None                 # who gets our messages; None = everyone
        self._targets: list[str | None] = [None]        # what the entries of the list stand for
        self._cards: dict[str, TransferCard] = {}
        self._spare_cards: list[TransferCard] = []      # hidden, for later downloads
        self._lines_from = self._lines_to = 0           # numbers of the chat lines that are in the widget
        self._results: queue.SimpleQueue[tuple[Callable, tuple]] = queue.SimpleQueue()      # from other threads
        self._outbox: queue.SimpleQueue[tuple[int, str | None, str] | None] = queue.SimpleQueue()
        self._threads: list[threading.Thread] = []
        self._closed = False
        self._chat_turn = False             # see _show_changes()
        self._full_speed = False            # see _choose_speed()
        self._last_work = 0.0
        root.title(f"PeerSync – {node.name}")
        root.protocol("WM_DELETE_WINDOW", self.close)
        root.report_callback_exception = self._callback_failed
        self._build()
        self._start_thread(self._send_loop, "gui-sender")
        self._next_tick = root.after(0, self._tick)

    def run(self) -> None:
        """Show the window until it is closed. Stops the node at the end."""
        try:
            self.root.mainloop()
        finally:
            self.close()
            self.node.stop()                # also wakes a thread that is still sending or hashing
            for thread in self._threads:
                thread.join(self.node.settings.LEAVE_WAIT_S)

    def close(self) -> None:
        """Close the window. The node is stopped by run(), when no window can wait for it any more."""
        if not self._closed:
            self._closed = True
            self._outbox.put(None)
            if self._full_speed:
                set_full_speed(False)
            with contextlib.suppress(tk.TclError):      # it is already gone
                self.root.after_cancel(self._next_tick)
                self.root.destroy()

    # ----------------------------------------------------------------- layout

    def _build(self) -> None:
        root = self.root
        em = font.nametofont("TkDefaultFont").measure("m")      # sizes follow the font, so any screen fits
        root.geometry(f"{em * 110}x{em * 62}")
        root.minsize(em * 70, em * 40)
        style = ttk.Style(root)
        style.configure("Treeview", rowheight=int(font.nametofont("TkDefaultFont").metrics("linespace") * 1.4))
        # Our tables have no sub-entries, so the space for the arrows that open them is given to the names.
        style.layout("Treeview.Item", [("Treeitem.padding", {"sticky": "nswe", "children": [
            ("Treeitem.text", {"sticky": "nswe"})]})])
        style.configure("Treeview", indent=0)
        style.configure("Dim.TLabel", foreground="#606060")
        style.configure("Error.TLabel", foreground="#B00020")
        bold = font.nametofont("TkDefaultFont").copy()
        bold.configure(weight="bold")
        self._bold = bold                   # a font without a reference disappears
        style.configure("Head.TLabel", font=bold)
        status = ttk.Frame(root, padding=(10, 8, 10, 0))
        status.pack(fill="x")
        ttk.Label(status, style="Dim.TLabel", text=f"You are {shorten(self.node.name, 40)} "
                  f"({self.node.node_id[:SHORT_ID]}), listening on port {self.node.port}").pack(side="left")
        panes = ttk.PanedWindow(root, orient="horizontal")
        panes.pack(fill="both", expand=True, padx=10, pady=10)
        for build, weight, width in ((self._build_peers, 1, 20), (self._build_chat, 3, 48), (self._build_right, 2, 40)):
            frame = ttk.Frame(panes, width=em * width)
            frame.pack_propagate(False)
            build(frame)
            panes.add(frame, weight=weight)

    def _build_peers(self, parent: ttk.Frame) -> None:
        self.peers_head = ttk.Label(parent, style="Head.TLabel", text="Peers (0)")
        self.peers_head.pack(anchor="w", pady=(0, 4))
        self.peers = self._table(parent, {"#0": ("Name", 11), "status": ("Status", 6)})
        self.peers.bind("<<TreeviewSelect>>", lambda event: self._choose_target(self.peers.selection()))

    def _build_chat(self, parent: ttk.Frame) -> None:
        em = font.nametofont("TkDefaultFont").measure("m")
        ttk.Label(parent, style="Head.TLabel", text="Chat").pack(anchor="w", padx=(8, 0), pady=(0, 4))
        bottom = ttk.Frame(parent, padding=(8, 6, 8, 0))
        bottom.pack(side="bottom", fill="x")        # before the text, so a small window still shows it
        to = ttk.Frame(bottom)
        to.pack(fill="x", pady=(0, 4))
        ttk.Label(to, text="To:").pack(side="left")
        self.target = ttk.Combobox(to, state="readonly", values=[EVERYONE])
        self.target.current(0)
        self.target.pack(side="left", fill="x", expand=True, padx=(6, 0))
        self.target.bind("<<ComboboxSelected>>", lambda event: self._target_chosen())
        self.entry = ttk.Entry(bottom)
        self.entry.bind("<Return>", lambda event: self.send())
        self.send_button = ttk.Button(bottom, text="Send", command=self.send)
        self.send_button.pack(side="right")
        self.entry.pack(side="left", fill="x", expand=True, padx=(0, 6))
        frame = ttk.Frame(parent, padding=(8, 0))
        frame.pack(fill="both", expand=True)
        self.chat = tk.Text(frame, wrap="word", state="disabled", relief="flat", padx=8, pady=6, width=1, height=1,
                            font="TkDefaultFont", spacing3=3)
        self._scrollbar(frame, self.chat)
        self.chat.pack(fill="both", expand=True)
        for tag, options in {"time": {"foreground": "#808080"}, "who": {"font": self._bold},
                             "own": {"foreground": "#0B5CAD"}, "private": {"foreground": "#7A3E9D"},
                             "info": {"foreground": "#606060"}, "error": {"foreground": "#B00020"}}.items():
            self.chat.tag_configure(tag, **options)
        self.chat.tag_configure("line", lmargin2=em * 4)        # the second and later rows of a long message
        # Without this, a smaller window hides the newest line, and then stops following new ones.
        self.chat.bind("<Configure>", lambda event: self.chat.yview_moveto(1.0))

    def _build_right(self, parent: ttk.Frame) -> None:
        halves = ttk.PanedWindow(parent, orient="vertical")
        halves.pack(fill="both", expand=True)
        top, bottom = ttk.Frame(halves), ttk.Frame(halves, padding=(0, 8, 0, 0))
        halves.add(top, weight=1)
        halves.add(bottom, weight=1)
        ttk.Label(top, style="Head.TLabel", text="Files").pack(anchor="w", pady=(0, 4))
        buttons = ttk.Frame(top, padding=(0, 6, 0, 0))
        buttons.pack(side="bottom", fill="x")
        self.download_button = ttk.Button(buttons, text="Download", command=self.download, state="disabled")
        self.download_button.pack(side="left")
        self.share_button = ttk.Button(buttons, text="Share a file…", command=self.choose_file)
        self.share_button.pack(side="right")
        self.files = self._table(top, {"#0": ("Name", 18), "size": ("Size", 7), "from": ("Available from", 11)})
        self.files.bind("<<TreeviewSelect>>", lambda event: self._update_download_button())
        self.files.bind("<Double-1>", lambda event: self.download())
        ttk.Label(bottom, style="Head.TLabel", text="Downloads").pack(anchor="w", pady=(0, 4))
        self._build_transfers(bottom)

    def _build_transfers(self, parent: ttk.Frame) -> None:
        """A list of cards. Tk can't scroll a frame, so the frame sits inside a canvas, which can scroll."""
        canvas = tk.Canvas(parent, highlightthickness=0, width=1, height=1,
                           background=ttk.Style().lookup("TFrame", "background"))
        self._scrollbar(parent, canvas)
        canvas.pack(fill="both", expand=True)
        self.transfers = ttk.Frame(canvas, padding=(0, 0, 8, 0))
        window = canvas.create_window(0, 0, window=self.transfers, anchor="nw")
        canvas.bind("<Configure>", lambda event: canvas.itemconfigure(window, width=event.width))
        self.transfers.bind("<Configure>", lambda event: canvas.configure(scrollregion=canvas.bbox("all")))
        self.no_transfers = ttk.Label(self.transfers, style="Dim.TLabel", text="Choose a file above and press Download.")
        self.no_transfers.pack(anchor="w")

    def _table(self, parent: ttk.Frame, columns: dict[str, tuple[str, int]]) -> ttk.Treeview:
        frame = ttk.Frame(parent)
        frame.pack(fill="both", expand=True)
        table = ttk.Treeview(frame, columns=[c for c in columns if c != "#0"], height=1, selectmode="browse")
        em = font.nametofont("TkDefaultFont").measure("m")
        for column, (title, width) in columns.items():
            table.heading(column, text=title, anchor="w")
            table.column(column, width=em * width, minwidth=em * 4, stretch=False)
        others = em * sum(width for column, (_, width) in columns.items() if column != "#0")
        # The name gets what the other columns leave, so they stay visible in a small window.
        table.bind("<Configure>", lambda event: table.column("#0", width=max(em * 4, event.width - others)))
        table.tag_configure("dim", foreground="#909090")
        self._scrollbar(frame, table)
        table.pack(fill="both", expand=True)
        return table

    @staticmethod
    def _scrollbar(parent: tk.Widget, widget: tk.Widget) -> None:
        bar = ttk.Scrollbar(parent, command=widget.yview)
        widget.configure(yscrollcommand=bar.set)
        bar.pack(side="right", fill="y")

    # --------------------------------------------------------- what the user does

    def send(self) -> None:
        text, target = self.entry.get(), self._target
        if not text.strip():
            return
        # The text stays in the box if it can't be sent. It never goes to somebody else instead.
        if target is None and not self.state.peers:
            self.state.notice("no peers connected, so nobody would get this message", error=True)
        elif target is not None and target not in self.state.peers:
            self.state.notice(f"{self.state.peer_name(target)} has left. Choose who gets your message", error=True)
        else:
            self._outbox.put((self.state.add_own(text, target), target, text))
            self.entry.delete(0, "end")

    def choose_file(self) -> None:
        path = filedialog.askopenfilename(parent=self.root, title="Share a file")
        if path:
            self.share(path)

    def share(self, path: str) -> None:
        self._start_thread(self._share, f"gui-share-{Path(path).name}", path)
        self.state.notice(f"reading {path} to share it")

    def download(self) -> None:
        for file_id in self.files.selection():
            file = self.state.files[file_id]
            if not file.mine:
                self.state.requested(self.node.download(file_id), file.name)

    def _target_chosen(self) -> None:
        self._target = self._targets[self.target.current()]
        self._show_targets()

    def _choose_target(self, node_ids: tuple[str, ...]) -> None:
        """A click on a peer chooses it as the receiver."""
        if node_ids:
            self._target = node_ids[0]
            self._show_targets()

    # ------------------------------------------------ other threads: no Tkinter here

    def _start_thread(self, target: Callable, name: str, *args) -> None:
        thread = threading.Thread(target=target, name=name, args=args, daemon=True)
        thread.start()
        self._threads = [t for t in self._threads if t.is_alive()] + [thread]

    def _send_loop(self) -> None:
        """One thread sends all messages, so they stay in order."""
        while (job := self._outbox.get()) is not None:
            number, target, text = job
            try:
                msg_id = self.node.send_broadcast(text) if target is None else self.node.send_private(target, text)
            except Exception as e:          # too long, the peer has just left, ...
                log.info("message not sent: %s", e)
                self._results.put((self.state.not_sent, (number, str(e))))
            else:
                self._results.put((self.state.sent, (number, msg_id)))

    def _share(self, path: str) -> None:
        try:
            self.node.share_file(path)
        except Exception as e:              # it can't be read, it is too large, the node stops, ...
            log.warning("could not share %s: %s", path, e)
            self._results.put((self.state.notice, (f"could not share {path}: {e}", True)))
        else:
            self._results.put((self.state.notice, (f"sharing {path}",)))

    # ------------------------------------------------------------ showing changes

    def _tick(self) -> None:
        """Runs in the main thread every POLL_MS: handle what is new, then come back later."""
        more = False
        try:
            self._choose_speed()            # first, so that this work is already done at full speed
            more = self._handle_events()
            self.state.set_shared(self.node.shared_files())
            self._show_changes()
            more = more or bool(self.state.changed)
        finally:                            # even if something failed: without this, the window would be dead
            if not self._closed:
                self._next_tick = self.root.after(BUSY_MS if more else POLL_MS, self._tick)

    def _choose_speed(self) -> None:
        """Full speed while there is work, also in the background. Otherwise Windows may save power.

        The change back waits for CALM_S, so a chat with short breaks doesn't switch all the time.
        """
        now = time.monotonic()
        if (self.state.changed or not self.node.events.empty() or not self._results.empty()
                or any(t.state == "running" for t in self.state.transfers.values())):
            self._last_work = now
            wanted = True
        else:
            wanted = self._full_speed and now - self._last_work < CALM_S
        if wanted != self._full_speed:
            self._full_speed = wanted
            set_full_speed(wanted)

    def _handle_events(self) -> bool:
        """Handle a limited number of events. Returns True if more are waiting."""
        for _ in range(EVENTS_PER_TICK):
            try:
                if not self._results.empty():
                    fn, args = self._results.get_nowait()
                    fn(*args)
                else:
                    self.state.apply(self.node.events.get_nowait())
            except queue.Empty:
                return False
            except Exception:               # one strange event must not stop the others
                log.exception("could not handle an event")
        return True

    def _show_changes(self) -> None:
        changes = self.state.take_changes()
        chat = [change for change in changes if change[0] == "chat"]
        cards = [change for change in changes if change[0] == "transfer"]
        later = cards[CARDS_PER_TICK:]
        if chat and cards:                  # the two slow parts take turns, so that no tick has to do both
            self._chat_turn = not self._chat_turn
            later = cards if self._chat_turn else later + chat
        self.state.changed.update(dict.fromkeys(later))         # comes with the next ticks
        changes = [change for change in changes if change not in self.state.changed]
        show = {"peer": self._show_peer, "file": self._show_file, "transfer": self._show_transfer}
        for what, key in changes:
            if what != "chat":
                show[what](key)
        kinds = {what for what, _ in changes}
        if "chat" in kinds:
            self._show_chat([number for what, number in changes if what == "chat"])
        if "peer" in kinds:
            self.peers_head["text"] = f"Peers ({len(self.state.peers)})"
            self._show_targets()
        if "file" in kinds:
            self._update_download_button()

    @staticmethod
    def _show_row(table: ttk.Treeview, key: str, text: str, values: tuple, dim: bool = False) -> None:
        options = {"text": text, "values": values, "tags": ("dim",) if dim else ()}
        if table.exists(key):
            table.item(key, **options)
        else:
            table.insert("", "end", iid=key, **options)

    def _show_peer(self, node_id: str) -> None:
        peer = self.state.peers.get(node_id)
        if peer is not None:
            self._show_row(self.peers, node_id, peer.name, ("online" if peer.reachable else "no answer",), not peer.reachable)
        elif self.peers.exists(node_id):
            self.peers.delete(node_id)

    def _show_file(self, file_id: str) -> None:
        file = self.state.files.get(file_id)
        if file is not None:
            peers = f"{len(file.holders)} peer{'s' * (len(file.holders) != 1)}" if file.holders else ""
            self._show_row(self.files, file_id, file.name,
                           (format_size(file.size), " + ".join(filter(None, ("you" if file.mine else "", peers)))))
        elif self.files.exists(file_id):
            self.files.delete(file_id)

    def _show_transfer(self, transfer_id: str) -> None:
        row, card = self.state.transfers.get(transfer_id), self._cards.get(transfer_id)
        if row is None:
            if card is not None:
                card.frame.pack_forget()    # Windows can take 20 ms to destroy a card, but not to hide it
                self._spare_cards.append(self._cards.pop(transfer_id))
            return
        if card is None:
            self.no_transfers.pack_forget()
            card = self._spare_cards.pop() if self._spare_cards else TransferCard(self.transfers, self.state)
            self._cards[transfer_id] = card
            others = self.transfers.pack_slaves()
            card.frame.pack(fill="x", **({"before": others[0]} if others else {}))      # the newest on top
        card.show(row)

    def _show_chat(self, numbers: list[int]) -> None:
        """Each message is exactly one line of the widget, so its number tells where it is."""
        state, chat = self.state, self.chat
        at_end = chat.yview()[1] == 1.0     # don't scroll away from what the user is reading
        chat["state"] = "normal"
        new: list = []
        for number in numbers:
            if number >= self._lines_to:
                self._lines_to = number + 1
                if number >= state.first_line:
                    new += [*self._line_parts(state.line(number)), "\n", ()]
                else:
                    new += ["\n", ()]       # already too old; removed below
            elif number >= state.first_line:
                at = f"{number - self._lines_from + 1}."
                chat.delete(at + "0", at + "end")
                chat.insert(at + "0", *self._line_parts(state.line(number)))
        if new:
            chat.insert("end", *new)
        if state.first_line > self._lines_from:
            chat.delete("1.0", f"{state.first_line - self._lines_from + 1}.0")
            self._lines_from = state.first_line
        chat["state"] = "disabled"
        if at_end:
            chat.yview_moveto(1.0)          # see("end") does the same, but takes 18 ms instead of 0.4

    @staticmethod
    def _line_parts(line: ChatLine) -> list:
        """Text and tag of each part of a line, as Text.insert() wants them."""
        parts = [f"{line.time}  ", ("line", "time")]
        if line.who:
            parts += [f"{shorten(line.who, 60)}: ", ("line", "who", line.kind)]
        parts += [line.text, ("line", line.kind) if line.kind in ("info", "error") else ("line",)]
        if line.status:
            parts += [f"   {line.status}", ("line", "error" if line.status.startswith("not sent") else "time")]
        return parts

    def _show_targets(self) -> None:
        """Who can get a message. Names aren't unique, so the ID is shown too."""
        peers = self.state.peers
        self._targets = [None, *peers]
        self.target["values"] = [EVERYONE, *(f"{shorten(p.name, 40)} ({i[:SHORT_ID]})" for i, p in peers.items())]
        if self._target in self._targets:
            self.target.current(self._targets.index(self._target))
        else:                               # stays chosen, or the next private message would go to everyone
            self.target.set(f"{shorten(self.state.peer_name(self._target), 40)} (has left)")

    def _update_download_button(self) -> None:
        chosen = [self.state.files.get(file_id) for file_id in self.files.selection()]
        usable = any(file is not None and not file.mine for file in chosen)
        self.download_button["state"] = "normal" if usable else "disabled"

    def _callback_failed(self, kind: type, error: BaseException, traceback) -> None:
        """Tkinter calls this if one of our functions fails. The window stays open."""
        if issubclass(kind, KeyboardInterrupt):         # Ctrl+C in the terminal
            self.close()
            return
        log.error("the window had a problem", exc_info=(kind, error, traceback))
        self.state.notice(f"something went wrong: {error}. The details are in node.log", error=True)


def _sharp_text() -> None:
    """On a scaled Windows screen, a program that doesn't call this is shown enlarged and blurred."""
    with contextlib.suppress(AttributeError, OSError):          # not Windows, or an old one
        ctypes.WinDLL("shcore").SetProcessDpiAwareness(1)
