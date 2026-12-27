"""The start pages, and the other forms: connect to a computer, settings (plan §10, P11b).

First start:  create a profile -> join the others, or start as the first person -> the window
Later:        welcome back -> join again through the same computer -> the window
"""

import dataclasses
import logging
import queue
import threading
import tkinter as tk
from pathlib import Path
from tkinter import filedialog
from typing import Callable

from peersync.app import own_addresses
from peersync.config import DEFAULT_PORT
from peersync.node import Node
from peersync.rate_limit import parse_rate
from peersync.ui import profile as profiles
from peersync.ui.profile import Profile, ProfileError, check_address, check_name, check_port
from peersync.ui.state import initials, shorten
from peersync.ui.widgets import Button, Field, Look, draw_logo, dress_window, fit, fitting

log = logging.getLogger(__name__)

FORM = 420                                  # width of a form at 100 % scaling
POLL_MS = 50
TASKBAR, TITLE_BAR = 48, 32                 # their heights in Windows 11, at 100 % scaling


def read_address(text: str) -> tuple[str, int]:
    """Like check_address(), but the port can be left out: almost everyone uses the same one."""
    text = text.strip()
    try:
        return check_address(text if ":" in text else f"{text}:{DEFAULT_PORT}")
    except ValueError:
        raise ValueError(f"An address looks like 192.168.1.5:{DEFAULT_PORT}") from None


def why_not(error: Exception, host: str, port: int) -> str:
    """Why a connection failed, and what helps."""
    if isinstance(error, TimeoutError):
        return (f"No answer from {host}:{port}. Check the address, that both computers are in the same network, "
                "and that the firewall there allows Python.")
    if isinstance(error, ConnectionRefusedError):
        return f"The computer {host} answers, but PeerSync isn't running there on port {port}."
    if isinstance(error, UnicodeError) or type(error).__name__ == "gaierror":       # its class is in the socket module
        return f"There is no computer with the address {host}. An address looks like 192.168.1.5:{DEFAULT_PORT}"
    return f"Could not connect to {host}:{port}: {getattr(error, 'strerror', None) or error}"


def rate_text(rate: float | None) -> str:
    """The upload limit as it is typed in."""
    if rate is None:
        return ""
    return f"{rate / 1e6:.12g}MB" if rate >= 1e6 else f"{rate / 1e3:.12g}KB"


class Form(tk.Frame):
    """Fields below each other, with a title, notes and one line for errors."""

    def __init__(self, parent: tk.Widget, look: Look):
        super().__init__(parent, background=look.c.background)
        self.look = look
        self.error = tk.Label(self)

    def title(self, title: str, below: str, size: int = 36) -> None:
        self.words(title, size, True)
        self.words(below, dim=True, space=16)

    def words(self, text: str, size: int = 14, bold: bool = False, dim: bool = False, space: int = 6) -> tk.Label:
        c, p = self.look.c, self.look.p
        label = tk.Label(self, text=text, font=self.look.font(size, bold), background=c.background, borderwidth=0, padx=0,
                         foreground=c.dim if dim else c.text, justify="left", anchor="w", wraplength=p(FORM))
        label.pack(fill="x", pady=(0, p(space)))
        return label

    def field(self, title: str, text: str = "", hint: str = "", note: str = "") -> Field:
        self.words(title, bold=True)
        field = Field(self, self.look, text, hint)
        field.pack(fill="x", pady=(0, self.look.p(4 if note else 14)))
        if note:
            self.words(note, 13, dim=True, space=14)
        return field

    def error_line(self) -> None:
        self.error = self.words("", space=0)
        self.error["foreground"] = self.look.c.error

    def fail(self, text: str) -> None:
        self.error["text"] = shorten(text, 240)
        self.error.pack_configure(pady=(0, self.look.p(10 if text else 0)))

    def buttons(self, *buttons: tuple[str, Callable, str]) -> list[Button]:
        """(text, what it does, kind) for each button in one row."""
        row = tk.Frame(self, background=self.look.c.background)
        row.pack(fill="x", pady=(0, self.look.p(10)))
        made = [Button(row, self.look, *button) for button in buttons]
        for button in made:
            button.pack(side="left", padx=(0, self.look.p(18)))
        return made

    def folder(self, title: str, path: str) -> None:
        """The folder, and a button to choose another one."""
        self.words(title, bold=True)
        row = tk.Frame(self, background=self.look.c.background)
        row.pack(fill="x", pady=(0, self.look.p(14)))
        self.path = path
        shown = tk.Label(row, font=self.look.font(14), background=self.look.c.background, foreground=self.look.c.dim, anchor="w",
                         width=1, borderwidth=0, padx=0)

        def show() -> None:
            text, room = str(Path(self.path) / "downloads"), self.look.p(FORM - 130)
            if self.look.font(14).measure(text) > room:         # the end says more than the beginning
                text = "…" + fit(text[::-1], self.look.font(14), room).removesuffix("…")[::-1]
            shown["text"] = text

        def change() -> None:
            chosen = filedialog.askdirectory(parent=self, title="Folder for PeerSync", initialdir=self.path)
            if chosen:
                self.path = str(Path(chosen))
                show()

        Button(row, self.look, "Change", change, "plain").pack(side="right", padx=(self.look.p(10), 0))
        shown.pack(side="left", fill="x", expand=True)
        show()


class JoinForm(Form):
    """Asks for the address of one computer. `submit` gets the host and the port, and must not wait."""

    def __init__(self, parent: tk.Widget, look: Look, title: str, submit: Callable[[str, int], None], last: str = ""):
        super().__init__(parent, look)
        self._submit = submit
        self.title(title, "Type the address of one person who is already online. PeerSync finds everyone else through that person.")
        self.address = self.field("Address", last, f"192.168.1.5:{DEFAULT_PORT}", "They find it at the bottom left of their window.")
        self.error_line()
        (self.button,) = self.buttons(("Connect", self.go, "main"))
        self.address.entry.bind("<Return>", lambda event: self.go())
        self.address.entry.focus_set()

    def go(self) -> None:
        if self.button["state"] == "disabled":
            return
        try:
            host, port = read_address(self.address.get())
        except ValueError as e:
            self.fail(str(e))
            return
        self.fail("")
        self.button.configure(state="disabled", text="Connecting…")
        self._submit(host, port)

    def failed(self, text: str) -> None:
        self.button.configure(state="normal", text="Connect")
        self.fail(text)


class SettingsForm(Form):
    """`profile` is None if the program was started with --name: then only the colours can be changed."""

    def __init__(self, parent: tk.Widget, look: Look, name: str, address: str, profile: Profile | None,
                 save: Callable[[Profile], None], set_colours: Callable[[str], None]):
        super().__init__(parent, look)
        c, p = look.c, look.p
        head = tk.Canvas(self, height=p(64), background=c.background, highlightthickness=0)
        head.pack(fill="x", pady=(0, p(16)))
        head.create_rectangle(0, 0, p(64), p(64), fill=c.you, width=0)
        head.create_text(p(32), p(32), text=initials(name), font=look.font(26, True), fill=c.you_text)
        head.create_text(p(80), p(20), text=fit(name, look.font(24, True), p(FORM - 80)), anchor="w", font=look.font(24, True),
                         fill=c.text)
        head.create_text(p(80), p(47), text=f"Others reach you at {address}", anchor="w", font=look.font(14), fill=c.dim)
        self._profile, self._save = profile, save
        row = tk.Frame(self, background=c.background)
        row.pack(fill="x", pady=(0, p(14)))
        tk.Label(row, text="Colours", font=look.font(14, True), background=c.background, foreground=c.text, borderwidth=0,
                 padx=0).pack(side="left", padx=(0, p(14)))
        for name, title in (("light", "Light"), ("dark", "Dark")):
            Button(row, look, title, lambda name=name: set_colours(name), "main" if name == look.name else "plain").pack(
                side="left", padx=(0, p(8)))
        if profile is None:
            self.words("You started PeerSync with --name, so your name, folder, port and upload limit come from that command.",
                       dim=True, space=16)
        else:
            row = tk.Frame(self, background=c.background)
            row.pack(fill="x")
            left, right = Form(row, look), Form(row, look)          # next to each other, so a low window shows everything
            right.pack(side="right", padx=(p(14), 0))
            left.pack(side="left", fill="x", expand=True)
            self.name = left.field("Your name", profile.name)
            self.port = right.field("Port", str(profile.port))
            self.port.entry.configure(width=8)
            self.folder("Downloads folder", profile.folder)
            self.limit = self.field("Upload limit", rate_text(profile.upload_limit), "No limit",
                                    "For example 500KB or 5MB per second. Leave it empty to send as fast as possible.")
            self.words("Changes here count from the next start of PeerSync.", 13, dim=True, space=8)
            self.error_line()
            self.buttons(("Save changes", self.save, "main"))

    def save(self) -> None:
        try:
            limit = self.limit.get().strip()
            profile = dataclasses.replace(self._profile, name=check_name(self.name.get()), folder=self.path,
                                          port=check_port(self.port.get().strip()), upload_limit=parse_rate(limit) if limit else None)
        except ValueError as e:             # also a ProfileError
            self.fail(_sentence(str(e)))
            return
        try:
            self._save(profile)
        except OSError as e:
            self.fail(f"Your settings could not be saved: {e.strerror or e}")
            return
        self._profile = profile
        self.fail("")


def _sentence(text: str) -> str:
    return text[:1].upper() + text[1:]


class StartWindow:
    """Shows the start pages until there is a running node, or the window is closed."""

    def __init__(self, root: tk.Tk, make_node: Callable[[Profile, int], Node], home: Path,
                 port: int = DEFAULT_PORT):
        """`make_node` creates and starts a node with this profile and port. It raises OSError if it can't.
        `home` is the folder of the profile, `port` the one for a new profile."""
        self.root, self.home, self._make_node, self._port = root, home, make_node, port
        self.node: Node | None = None
        self.profile: Profile | None = None
        self.finished = False               # True: go on with the main window
        self._closed = False
        self._results: queue.SimpleQueue[tuple[Callable, tuple]] = queue.SimpleQueue()     # from the connecting thread
        self._thread: threading.Thread | None = None
        problem = ""
        try:
            self.profile = profiles.load(home)
        except ProfileError as e:
            log.warning("%s", e)
            problem = f"{_sentence(str(e))}. Please create it again."
        self.look = Look(root, self.profile.colours if self.profile else "light")
        root.title("PeerSync")
        root.protocol("WM_DELETE_WINDOW", self.close)
        root.report_callback_exception = self._callback_failed
        self._build()
        if self.profile is None:
            self.show_profile(problem)
        else:
            self.show_back()
        self._poll()

    def run(self) -> Node | None:
        """The running node, or None if the user closed the window."""
        if not self.finished and not self._closed:
            self.root.mainloop()
        if self.finished:                   # a connection that is still being made can go on
            return self.node
        if self.node is not None:
            self.node.stop()                # wakes the thread, if it is still connecting
        if self._thread is not None:
            self._thread.join()
        return None

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self.root.after_cancel(self._next_poll)
            self.root.destroy()

    def _build(self) -> None:
        look, c = self.look, self.look.c
        size_window(self.root, look)
        dress_window(self.root, look)
        self._logo = tk.Canvas(self.root, background=c.panel, highlightthickness=0)
        self._logo.place(relwidth=0.42, relheight=1)
        self._logo.bind("<Configure>", lambda event: self._draw_logo(event.width, event.height))
        self._right = tk.Frame(self.root, background=c.background)
        self._right.place(relx=0.42, relwidth=0.58, relheight=1)
        self.form: Form | None = None

    def _draw_logo(self, width: int, height: int) -> None:
        self._logo.delete("all")
        size = min(width * 0.75, height * 0.62)
        draw_logo(self._logo, (width - size * 0.92) / 2, height * 0.13, size, self.look.c.logo, foot=height)

    def _new_form(self, form: Form) -> None:
        if self.form is not None:
            self.form.destroy()
        self.form = form
        form.place(relx=0.5, rely=0.5, anchor="center", width=self.look.p(FORM))

    # -------------------------------------------------------------- the pages

    def show_profile(self, problem: str = "") -> None:
        form, old = Form(self._right, self.look), self.profile
        form.title("Change your profile" if old else "Create your profile",
                   "It stays on this computer. PeerSync has no server, so you need no account and no password.")
        form.name = form.field("Your name", old.name if old else "", note="This is how the others see you.")
        form.folder("Save downloads in", old.folder if old else str(self.home))
        form.error_line()
        form.buttons(("Save my profile" if old else "Create profile", self.create, "main"))
        form.name.entry.bind("<Return>", lambda event: self.create())
        form.fail(problem)
        self._new_form(form)
        form.name.entry.focus_set()

    def create(self) -> None:
        """The button on the first page."""
        name = self.form.name.get()
        if not name.strip():
            self.form.fail("Type a name, so the others know who you are.")
            return
        try:
            if self.profile is None:
                profile = Profile(name, self.form.path, self._port)
            else:
                profile = dataclasses.replace(self.profile, name=name, folder=self.form.path)
            profiles.save(profile, self.home)
        except ProfileError as e:
            self.form.fail(_sentence(str(e)))
        except OSError as e:
            self.form.fail(f"The profile can't be saved in {self.home}: {e.strerror or e}")
        else:
            self.profile = profile
            self._start_node(self.show_join)

    def show_join(self) -> None:
        look, last = self.look, self.profile.last_address or ""
        form = JoinForm(self._right, look, "Join the others", self.connect, last)
        tk.Frame(form, background=look.c.line, height=1).pack(fill="x", pady=(look.p(8), look.p(16)))
        form.words("Nobody is online yet?", bold=True, space=2)
        addresses = own_addresses()
        where = f"{addresses[0]}:{self.node.port}" if addresses else f"port {self.node.port} of this computer"
        form.words(f"Start first and give the others your address, {where}.", dim=True, space=10)
        form.buttons(("Start as the first person", self.finish, "plain"))
        self._new_form(form)
        form.address.entry.focus_set()

    def show_back(self) -> None:
        profile = self.profile
        form = Form(self._right, self.look)
        form.title(f"Welcome back, {fitting(profile.name)}",
                   f"Last time you joined through {profile.last_address}." if profile.last_address else
                   "Join the others, or start as the first person.")
        form.error_line()
        if profile.last_address:
            (form.again,) = form.buttons(("Join again", lambda: self._start_node(self.join_again), "main"))
            form.buttons(("Use another address", lambda: self._start_node(self.show_join), "link"),
                         ("Start as the first person", lambda: self._start_node(self.finish), "link"))
        else:
            form.buttons(("Join the others", lambda: self._start_node(self.show_join), "main"),
                         ("Start as the first person", lambda: self._start_node(self.finish), "plain"))
        form.buttons(("Change my profile", self.show_profile, "link"))
        self._new_form(form)

    def join_again(self) -> None:
        self.show_join()
        self.form.go()

    # ------------------------------------------------------- node and connection

    def _start_node(self, then: Callable[[], None], port: int | None = None) -> None:
        """Start the node if it isn't running yet, and go on with the next page."""
        if self.node is None:
            port = self.profile.port if port is None else port
            try:
                self.node = self._make_node(self.profile, port)
            except OSError as e:
                log.warning("can't start on port %d: %s", port, e)
                form = self.form
                if e.filename is not None:              # not the port
                    form.fail(f"PeerSync can't use the folder {self.profile.folder}: {e.strerror or e}")
                    return
                form.fail(f"PeerSync can't start on port {port}: {e.strerror or e}. Is it already open in another window?")
                if not hasattr(form, "other_port"):
                    (form.other_port,) = form.buttons(("Use another free port", lambda: self._start_node(then, 0), "plain"))
                return
        then()

    def connect(self, host: str, port: int) -> None:
        """Connect in another thread, so the window goes on working while it waits for an answer."""
        self._thread = threading.Thread(target=self._connect, args=(host, port), name="gui-connect", daemon=True)
        self._thread.start()

    def _connect(self, host: str, port: int) -> None:       # no Tkinter in here
        try:
            self.node.connect(host, port)
        except Exception as e:              # no answer, not PeerSync, the window was closed, ...
            log.info("can't connect to %s:%d: %s", host, port, e)
            self._results.put((self._failed, (why_not(e, host, port),)))
        else:
            self._results.put((self._connected, (f"{host}:{port}",)))

    def _poll(self) -> None:
        while not self._results.empty():
            fn, args = self._results.get_nowait()
            fn(*args)
        if not self._closed and not self.finished:
            self._next_poll = self.root.after(POLL_MS, self._poll)

    def _failed(self, text: str) -> None:
        if isinstance(self.form, JoinForm):
            self.form.failed(text)

    def _connected(self, address: str) -> None:
        self.profile = remember_address(self.profile, address, self.home)
        self.finish()

    def finish(self) -> None:
        """Leave the root window empty for the main window."""
        self.finished = True
        self.root.after_cancel(self._next_poll)
        for child in self.root.winfo_children():
            child.destroy()
        self.root.quit()

    def _callback_failed(self, kind: type, error: BaseException, traceback) -> None:
        """Tkinter calls this if one of our functions fails. The window stays open."""
        if issubclass(kind, KeyboardInterrupt):         # Ctrl+C in the terminal
            self.close()
            return
        log.error("a start page had a problem", exc_info=(kind, error, traceback))
        if self.form is not None:
            self.form.fail(f"Something went wrong: {error}")


def remember_address(profile: Profile, address: str, home: Path) -> Profile:
    """The next start offers this address again. It is only a help, so a full disk doesn't matter."""
    profile = dataclasses.replace(profile, last_address=address)
    try:
        profiles.save(profile, home)
    except OSError as e:
        log.warning("could not save the profile: %s", e)
    return profile


def size_window(root: tk.Tk, look: Look) -> None:
    """As in the design, but never larger than the screen, and in the middle of it."""
    if root.winfo_viewable():               # the start pages were here before: stays where the user has put it
        return
    p = look.p
    width = min(p(1240), root.winfo_screenwidth() - p(40))
    height = min(p(720), root.winfo_screenheight() - p(100))
    # Left to itself, Windows can open it with the lower end behind the taskbar.
    x = (root.winfo_screenwidth() - width) // 2
    y = max(0, (root.winfo_screenheight() - p(TASKBAR + TITLE_BAR) - height) // 2)
    root.geometry(f"{width}x{height}+{x}+{y}")
    root.minsize(min(p(800), width), min(p(600), height))
