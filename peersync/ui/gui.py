"""The main window (plan §10, P11 and P11b).

Tkinter may be used by one thread only, the main thread. So nothing here waits for the
network. The main thread looks into `node.events` every 100 ms and shows what is new. Calls
that may take long (sending to a slow peer, hashing a file to share, connecting) run in other
threads, which hand their result back through a queue. That is why the window never freezes.

What the window should show is kept in GuiState (state.py), and widgets.py draws it. Gui decides
when which part is drawn again.
"""

import contextlib
import dataclasses
import logging
import os
import queue
import subprocess
import sys
import threading
import time
import tkinter as tk
from pathlib import Path
from tkinter import filedialog
from typing import Callable

from peersync.app import own_addresses, set_full_speed
from peersync.node import Node
from peersync.ui import profile as profiles
from peersync.ui.profile import Profile
from peersync.ui.start import FORM, JoinForm, SettingsForm, remember_address, size_window, why_not
from peersync.ui.state import GuiState, Place
from peersync.ui.widgets import (CHAT, Button, Chat, FileList, Look, Room, SpeedPage, dress_window, prepare_windows)

log = logging.getLogger(__name__)

POLL_MS = 100                               # how often the window looks for events
BUSY_MS = 10                                # the same, while more events are waiting
EVENTS_PER_TICK = 50                        # more at once would freeze the window for a moment
CALM_S = 2.0                                # without work for this long: Windows may save power again
SPEED_EVERY_S = 0.5                         # how often speeds and the time left are shown again
ADDRESS_EVERY_S = 10.0                      # how often we look for a new address, after a change of the Wi-Fi
TOAST_MS = 4500
COPIED_MS = 1800
TAB_H = 44


class WindowError(OSError):
    """No window can be opened, for example because there is no display."""


def open_window() -> tk.Tk:
    """An empty window. Raises WindowError if there can't be one."""
    prepare_windows()
    try:
        return tk.Tk()
    except tk.TclError as e:
        raise WindowError(str(e)) from e


class Gui:

    def __init__(self, node: Node, root: tk.Tk | None = None, profile: Profile | None = None, home: Path | None = None):
        """`profile` and its folder `home` are None if the program was started with --name."""
        self.node, self.profile, self.home = node, profile, home
        self.root = root = open_window() if root is None else root
        self.state = GuiState(node.name)
        self.tab = "files"                  # what a narrow window shows: "files" or "chat"
        self.page = ""                      # "speed", "settings", "connect", or none: the files and the chat
        self._address, self._addresses = "", []
        self._picked_changed = False
        self._results: queue.SimpleQueue[tuple[Callable, tuple]] = queue.SimpleQueue()      # from other threads
        self._outbox: queue.SimpleQueue[tuple[Place, str | None, str] | None] = queue.SimpleQueue()
        self._threads: list[threading.Thread] = []
        self._closed = False
        self._chat_turn = False             # see _show_changes()
        self._full_speed = False            # see _choose_speed()
        self._last_work = self._last_speeds = 0.0
        self._last_address = time.monotonic()
        self._new_address(own_addresses())
        root.title(f"PeerSync – {node.name}")
        root.protocol("WM_DELETE_WINDOW", self.close)
        root.report_callback_exception = self._callback_failed
        self.look = Look(root, profile.colours if profile else "light")
        size_window(root, self.look)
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
        """All parts of the window, in the colours of self.look. Called again when the colours change."""
        root, look, state, c = self.root, self.look, self.state, self.look.c
        draft = self.entry.get() if hasattr(self, "entry") else ""
        for child in root.winfo_children():
            child.destroy()
        dress_window(root, look)
        self.room = Room(root, look, state, self._address, {
            "open": self.open_chat, "connect": lambda: self.show_page("connect"), "copy": self.copy_address,
            "speed": lambda: self.show_page("speed"), "settings": lambda: self.show_page("settings"),
            "download": self.download, "folder": self.open_folder})
        self.room.place(relwidth=1, relheight=1)
        self.files_head = tk.Frame(root, background=c.background)
        tk.Label(self.files_head, text="Files here", font=look.font(17, True), background=c.background, foreground=c.text,
                 borderwidth=0, padx=0).pack(side="left")
        self.share_button = Button(self.files_head, look, "Share a file", self.choose_file, "link")
        self.share_button.pack(side="right")
        self.files = FileList(root, look, state, self.pick, self.download)
        self.chat = Chat(root, look, state, self.send, lambda: self.show_page("connect"))
        self.entry, self.send_button = self.chat.entry, self.chat.send_button
        self.entry.insert(0, draft)
        self.tabs = {name: Button(root, look, title, lambda name=name: self.show_tab(name))
                     for name, title in (("files", "Files"), ("chat", "Chat"))}
        self.page_frame = tk.Frame(root, background=c.background)
        self.form: JoinForm | SettingsForm | None = None
        self.speed_page: SpeedPage | None = None
        self._toast = tk.Label(root, font=look.font(14), background=c.button, foreground=c.button_text, justify="left",
                               padx=look.p(16), pady=look.p(10))
        self._hide_toast: str | None = None
        self._size = (0, 0)
        self.room.bind("<Configure>", lambda event: self._resized())
        self._fill_page()
        self.chat.open()

    def _resized(self) -> None:
        size = self.root.winfo_width(), self.root.winfo_height()
        if size != self._size:
            self._size = size
            self._place()

    def _place(self) -> None:
        """Put every part in its place, for this size of the window, tab and page."""
        p, room, state = self.look.p, self.room, self.state
        (width, height), wide, panel = self._size, room.wide, room.panel
        bottom = 0 if wide else p(TAB_H)
        room.middle = width - (p(CHAT) if wide else 0) - p(22)
        state.reading = not self.page and (wide or self.tab == "chat")
        if state.reading and state.conversation(state.current).unread:
            state.open(state.current)
        left, top = room.grid_left, room.files_top
        self.files_head.place(x=left, y=top, width=room.middle - left, height=p(32))
        self.files.place(x=left - p(2), y=top + p(36), width=room.middle - left + p(4), height=max(p(40), height - top - p(46) - bottom))
        for number, (name, button) in enumerate(self.tabs.items()):
            if wide:
                button.place_forget()
            else:
                half = (width - panel) // 2
                button.place(x=panel + number * half, y=height - bottom, width=half, height=bottom)
                on = name == self.tab
                button.configure(background=self.look.c.button if on else self.look.c.soft,
                                 foreground=self.look.c.button_text if on else self.look.c.text)
        if wide:
            self.chat.place(x=width - p(CHAT), y=0, width=p(CHAT), height=height)
        elif self.tab == "chat":
            self.chat.place(x=panel, y=0, width=width - panel, height=height - bottom)
        else:
            self.chat.place_forget()
        if self.page:
            self.page_frame.place(x=panel, y=0, width=width - panel, height=height)
            tk.Misc.tkraise(self.page_frame)
        else:
            self.page_frame.place_forget()
        self.root.update_idletasks()        # the parts must have their new size before they are drawn
        room.show_all()
        self.files.show()
        self.chat.show_head()
        self._show_tabs()
        if self._toast.winfo_ismapped():
            self._place_toast()

    def _show_tabs(self) -> None:
        new = self.state.conversation(self.state.current).unread
        self.tabs["chat"]["text"] = f"Chat ({new} new)" if new else "Chat"

    # ------------------------------------------------------------------ pages

    def show_page(self, name: str) -> None:
        """Speed, settings or connect. The same button again goes back."""
        self.page = "" if name == self.page else name
        self._fill_page()
        self._place()

    def show_tab(self, name: str) -> None:
        self.tab, self.page = name, ""
        self._place()

    def _fill_page(self) -> None:
        for child in self.page_frame.winfo_children():
            child.destroy()
        self.form = self.speed_page = None
        self.room.page = self.page
        p, frame, look = self.look.p, self.page_frame, self.look
        if self.page == "speed":
            self.speed_page = SpeedPage(frame, look, self.state)
            self.speed_page.place(relwidth=1, relheight=1)
        elif self.page == "connect":
            last = self.profile.last_address if self.profile and not self.state.peers else ""
            self.form = JoinForm(frame, look, "Connect to a computer", self.connect, last or "")
            self.form.words(f"Or give the others your address: {self._address}", dim=True, space=10)
            if len(self._addresses) > 1:    # for example of a virtual network
                others = ", ".join(self._addresses[1:4])
                self.form.words(f"This computer has more than one address. If that one doesn't work, try: {others}",
                                13, dim=True, space=10)
            self.form.buttons(("Back", lambda: self.show_page("connect"), "plain"))
        elif self.page == "settings":
            self.form = SettingsForm(frame, look, self.node.name, self._address, self.profile, self._save_profile, self.set_colours)
        if self.form is not None:
            self.form.place(x=p(40), y=p(26), width=p(FORM))

    def _save_profile(self, profile: Profile) -> None:
        """Raises OSError if it can't be saved."""
        profile = dataclasses.replace(profile, last_address=self.profile.last_address)      # can be newer than the form
        profiles.save(profile, self.home)
        self.profile = profile
        self.state.notice("your settings are saved")

    def set_colours(self, name: str) -> None:
        if self.profile is not None:
            self.profile = dataclasses.replace(self.profile, colours=name)
            try:
                profiles.save(self.profile, self.home)
            except OSError as e:
                self.state.notice(f"your colours could not be saved: {e.strerror or e}", error=True)
        self.look = Look(self.root, name)
        picked = self.room.picked
        self._build()
        self.room.picked = self.files.chosen = picked
        self.root.update_idletasks()
        self._resized()

    # --------------------------------------------------------- what the user does

    def open_chat(self, key: str | None) -> None:
        """Show the conversation with this person, or with everyone (None)."""
        self.state.open(key)
        self.tab, self.page = "chat", ""
        self._fill_page()
        self.chat.open()
        self._place()
        self.entry.focus_set()

    def send(self) -> None:
        text, target = self.entry.get(), self.state.current
        if not text.strip():
            return
        # The text stays in the box if it can't be sent. It never goes to somebody else instead.
        if target is None and not self.state.peers:
            self.state.notice("nobody is connected, so nobody would get this message", error=True)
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

    def pick(self, file_id: str | None) -> None:
        """Show this file with its squares."""
        self.room.picked = self.files.chosen = file_id
        self.room.pieces_arrived()          # only new pieces of this file will move
        self.room.show_file()
        self.room.show_cables()
        self.files.show()

    def download(self) -> None:
        """Download the file on the screen, if that makes sense now."""
        file_id = self.room.picked
        file, row = self.state.files.get(file_id), self.state.download_of(file_id) if file_id else None
        if file is not None and file.holders and not file.mine and (row is None or row.state != "running"):
            self.state.requested(self.node.download(file_id), file.name, file_id)

    def open_folder(self) -> None:
        folder = str(self.node.data_dir / "downloads")
        if sys.platform == "win32":
            os.startfile(folder)
        else:
            subprocess.Popen(["open" if sys.platform == "darwin" else "xdg-open", folder])

    def copy_address(self) -> None:
        self.root.clipboard_clear()
        self.root.clipboard_append(self._address)
        self._copied(True)
        self.root.after(COPIED_MS, self._copied, False)

    def _copied(self, copied: bool) -> None:
        self.room.copied = copied
        self.room.show_panel()

    def connect(self, host: str, port: int) -> None:
        self._start_thread(self._connect, "gui-connect", host, port)

    def _connected(self, address: str) -> None:
        self.state.notice(f"connected to {address}")
        if self.profile is not None:
            self.profile = remember_address(self.profile, address, self.home)
        if self.page == "connect":
            self.show_page("connect")

    def _not_connected(self, text: str) -> None:
        if isinstance(self.form, JoinForm):
            self.form.failed(text)
        else:                               # the user has gone on to another page
            self.state.notice(text, error=True)

    # ------------------------------------------------ other threads: no Tkinter here

    def _start_thread(self, target: Callable, name: str, *args) -> None:
        thread = threading.Thread(target=target, name=name, args=args, daemon=True)
        thread.start()
        self._threads = [t for t in self._threads if t.is_alive()] + [thread]

    def _send_loop(self) -> None:
        """One thread sends all messages, so they stay in order."""
        while (job := self._outbox.get()) is not None:
            place, target, text = job
            try:
                msg_id = self.node.send_broadcast(text) if target is None else self.node.send_private(target, text)
            except Exception as e:          # too long, the peer has just left, ...
                log.info("message not sent: %s", e)
                self._results.put((self.state.not_sent, (place, str(e))))
            else:
                self._results.put((self.state.sent, (place, msg_id)))

    def _share(self, path: str) -> None:
        try:
            self.node.share_file(path)
        except Exception as e:              # it can't be read, it is too large, the node stops, ...
            log.warning("could not share %s: %s", path, e)
            self._results.put((self.state.notice, (f"could not share {path}: {e}", True)))
        else:
            self._results.put((self.state.notice, (f"sharing {path}",)))

    def _connect(self, host: str, port: int) -> None:
        try:
            self.node.connect(host, port)
        except Exception as e:              # no answer, not PeerSync, already connected, the node stops, ...
            log.info("can't connect to %s:%d: %s", host, port, e)
            self._results.put((self._not_connected, (why_not(e, host, port),)))
        else:
            self._results.put((self._connected, (f"{host}:{port}",)))

    def _look_for_address(self) -> None:
        addresses = own_addresses()
        if addresses != self._addresses:
            self._results.put((self._new_address, (addresses,)))

    # ------------------------------------------------------------ showing changes

    def _text_for(self, addresses: list[str]) -> str:
        return f"{addresses[0]}:{self.node.port}" if addresses else f"No network (port {self.node.port})"

    def _new_address(self, addresses: list[str]) -> None:
        self._addresses, self._address = addresses, self._text_for(addresses)
        if hasattr(self, "room"):
            self.room.address = self._address
            self.room.show_panel()

    def _tick(self) -> None:
        """Runs in the main thread every POLL_MS: handle what is new, then come back later."""
        more = False
        try:
            self._choose_speed()            # first, so that this work is already done at full speed
            more = self._handle_events()
            self.state.set_shared(self.node.shared_files())
            self._show_changes()
            self._show_toast()
            if time.monotonic() - self._last_address > ADDRESS_EVERY_S:
                self._last_address = time.monotonic()
                self._start_thread(self._look_for_address, "gui-address")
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
        """Draw the parts of the window that something new belongs to, each at most once."""
        state, room = self.state, self.room
        # The lines of other conversations are drawn when the user opens them.
        changes = [change for change in state.take_changes() if change[0] != "chat" or change[1][0] == state.current]
        if state.new_download is not None:
            self._pick_quietly(state.new_download)
            state.new_download = None
        elif room.picked is None or (room.picked not in state.files and state.download_of(room.picked) is None):
            self._pick_quietly(next(iter(state.files), None))
        row = state.download_of(room.picked) if room.picked else None
        chat = [change for change in changes if change[0] == "chat"]
        file = [change for change in changes if change[0] == "file" and change[1] == room.picked
                or change[0] == "transfer" and row is not None and change[1] == row.transfer_id]
        if chat and file:                   # the two slow parts take turns, so that no tick has to do both
            self._chat_turn = not self._chat_turn
            later = file if self._chat_turn else chat
            state.changed.update(dict.fromkeys(later))          # comes with the next tick
            changes = [change for change in changes if change not in later]
            chat, file = (chat, []) if self._chat_turn else ([], file)
        kinds = {what for what, _ in changes}
        now = time.monotonic()
        if any(t.state == "running" for t in state.transfers.values()) and now - self._last_speeds > SPEED_EVERY_S:
            self._last_speeds = now
            kinds |= {"speed"}
            file = file or [None]
        if chat:
            self.chat.add([place[1] for _, place in chat])
            if state.current is None or len(state.conversation(state.current).lines) <= len(chat):
                self.chat.show_head()       # the hint in an empty conversation has to go
        if file or self._picked_changed:
            self._picked_changed = False
            room.show_file()
            room.pieces_arrived()
        if kinds & {"peer", "transfer", "speed"}:
            room.show_panel()
            room.show_cables()
        if kinds & {"peer", "file", "transfer"}:
            self.files.show()
        if "peer" in kinds:
            self.chat.show_head()
            self._show_tabs()
        if self.speed_page is not None and kinds & {"peer", "transfer", "speed", "chat"}:
            self.speed_page.show()

    def _pick_quietly(self, file_id: str | None) -> None:
        """Another file for the screen. It is drawn in the same tick."""
        if file_id != self.room.picked:
            self.room.picked = self.files.chosen = file_id
            self._picked_changed = True

    def _show_toast(self) -> None:
        """A notice at the bottom, because the chat can be hidden."""
        if self.state.toast is None:
            return
        text, error = self.state.toast
        self.state.toast = None
        c, p = self.look.c, self.look.p
        self._toast.configure(text=text[:1].upper() + text[1:], wraplength=p(420), foreground=c.button_text)
        self._place_toast()
        if self._hide_toast is not None:
            self.root.after_cancel(self._hide_toast)
        self._hide_toast = self.root.after(TOAST_MS * (2 if error else 1), self._toast.place_forget)

    def _place_toast(self) -> None:
        p, wide = self.look.p, self.room.wide
        self._toast.place(x=self.room.panel + p(20), rely=1.0, y=-p(18 if wide else 18 + TAB_H), anchor="sw")
        tk.Misc.tkraise(self._toast)

    def _callback_failed(self, kind: type, error: BaseException, traceback) -> None:
        """Tkinter calls this if one of our functions fails. The window stays open."""
        if issubclass(kind, KeyboardInterrupt):         # Ctrl+C in the terminal
            self.close()
            return
        log.error("the window had a problem", exc_info=(kind, error, traceback))
        self.state.notice(f"something went wrong: {error}. The details are in node.log", error=True)
