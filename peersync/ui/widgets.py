"""The drawn parts of the window (plan §10, P11b): people, cables, squares, files, chat and speeds.

Most parts are a canvas that draws only what is visible: with 2,000 files, a list draws only the
ten rows on the screen. That keeps every update far below 50 ms. A canvas doesn't know buttons, so
each part keeps a list of the places that can be clicked.

Everything here runs in the main thread, like all Tkinter code.
"""

import contextlib
import ctypes
import math
import time
import tkinter as tk
from pathlib import Path
from tkinter import font, ttk
from typing import Callable, Iterable

from peersync.config import Settings
from peersync.ui.cables import Cable, Space, route
from peersync.ui.cli import format_size
from peersync.ui.state import (EVERYONE, ChatLine, FileRow, GuiState, Squares, TransferRow,
                               initials, shorten)
from peersync.ui.theme import THEMES, Wire

FONTS = Path(__file__).parent / "fonts"
FAMILIES = ("Schibsted Grotesk", "Segoe UI")    # the first one that this computer has; else Tk's own
PANEL, PANEL_SMALL = 250, 226               # width of the panel, at 100 % scaling like all sizes here
ZONE, ZONE_SMALL = 190, 124                 # width of the space for the cables
CHAT = 344                                  # width of the chat
WIDE = 1160                                 # narrower windows show the files or the chat, not both
ROW, PORT_H = 60, 40                        # height of a person's line, and of a port
FILE_ROW = 38
PIECE = Settings().CHUNK_SIZE               # before a download, we can only expect that its pieces have this size
GRID_TOP, GRID_H = 112, 226                 # where the squares are
FLY_S, FLY_GAP_S, FLY_MS = 0.7, 0.18, 30    # a moving piece: its time, the distance to the next, one step
MAX_FLYING = 3                              # moving pieces per person
BUBBLES, BUBBLE_W = 24, 36                  # number of different widths of our own messages, and their distance

# The window icons: the logo on yellow, 48 and 24 pixels wide, as PNG in base64.
ICONS = (
    "iVBORw0KGgoAAAANSUhEUgAAADAAAAAwCAYAAABXAvmHAAAC6ElEQVR42u2aP2gUQRSHt5SDNFY2NmkC0SaxkMAVCkEsIiQLxkLQVNsImiYGAkKa"
    "gEgawSaQKnbameaIXbARbCwEm0AqmwVby/G+5eZ4ebeZ/Zvd2ZDiwd3c3sz73vzee7O3F5jTd4Gy3tCioQ2GFg/NtGzxyJdo5NsZf7XzoSdOu2DC"
    "8wAijx3XFmmAsEPOWwstQM9z2bjk1OuadCakFIwyvKsAg6Cj8hnLKKgywcnxhvn0YdXs7SyZ7Zd9px3sriTX/jparxWiMMC/3zuJM4sLN8yt6Wul"
    "7M7slHn1fN78+PKiWQCi9+jezdKOp9mz5ZlkJy8cgGgROe3A44fTmfKxhrNpczCGvC4MgMjrhd++vm/+/txOPv/zfSu5xmVcY+f79jlKYDRIGYgg"
    "j+albABhN3AeiP7c9ULaj57cNof7T5O5v35cm/h+UYhMABJWLoDzRLNKEmMExe6MnAvIIjmRCSCjT8TZkarO690EQu4E8qoFgEjIBVkICDlGDwAq"
    "byHYjO5OQLATyEnvdGUAtCq3nDEZKZwHEl1TjVzGNcgRWF3R7NwysekTlQFIKDshZZDElVHiPY4VkQ3yAxoIOU6w5C4AWDsAWy0X5RqiW1T7QLAT"
    "Uk4EgjG5M3mOHbUC4BDfSbP3bx6ccQ450Q90xOV8eUpqrQBZCwKhIy7n4z3reAsg5+N7jOkq5y0Azumeoss018mi0ApA3kTGecqwLqWySZIjXgLY"
    "fiB7Cvmh57eHRW8AiDK1Hudl06IC2cOhzpHGAbKO0zQw3TuQEp/rMtsKgOuGJu1ujnGdvEgr7/mqtSS2lYg5ZOksek/QCgD6R0r6OGEbXG03NHVK"
    "iCrDgc3mAq/1fQVgeaXTeBJjOI1s0m6Iyjjfeg7IHlDG+dYB0H+V34QaBaCE2t+QkFKeLtsKQNM/8F4BXAHUABB3GCB2PmLqAMDA+ZCvAwCR8zGr"
    "5wDjx6znPuj2HCC8VH81uBR/9ujk323+A+n9+pdPoWUJAAAAAElFTkSuQmCC",
    "iVBORw0KGgoAAAANSUhEUgAAABgAAAAYCAYAAADgdz34AAABTUlEQVR42mP4/6CLAYhFgLgfiF8D8X8K8WuoWSAzGWCGP6CCwegYZKYIA9S2/zTC"
    "/QzEBsvVXQVw/P1GK9HBxYBLEmTIop7A/74Osv+1lTgwsLEW7//8eKP/ZzZl47UEqwXPTlb9jwtQx2owNtxR5kiaBciG2xgKgQ1YNSUMjme2+oBd"
    "j2xJQ54NcRZsnhMN1wSyCF943z1U+t/FUgKufvfiBMIWwFwPcjnIcJDrsQULSB0oKEGWgOIDJkbQApgB5WnmYH6ohxLOsAfJgdSAggcmhu5jnBbA"
    "whRmASgoYHGAHEcgH4DEYHxQMibLAhD97mID2LC0cB3aWADSTCiIQI6gigXYIhlmIdkWUCWZEhMHFGU0UuKArKKCWAvILuzwWQDKRCBL0FMK1Swg"
    "p9LBqHCobMFrjCoTVhzAwhaU9EB8bEmQ2CqT5pU+TZstAL/1Q4WkEAu/AAAAAElFTkSuQmCC",
)


# --------------------------------------------------------------------- Windows

def prepare_windows() -> None:
    """Before the first window: sharp text on scaled screens, our font, and our own icon in the taskbar."""
    calls = (lambda: ctypes.WinDLL("shcore").SetProcessDpiAwareness(1),
             lambda: ctypes.WinDLL("shell32").SetCurrentProcessExplicitAppUserModelID("PeerSync"),
             # 0x10: only this program sees the font, and it is gone when the program ends.
             lambda: [ctypes.WinDLL("gdi32").AddFontResourceExW(str(file), 0x10, 0) for file in FONTS.glob("*.ttf")])
    for call in calls:
        with contextlib.suppress(AttributeError, OSError):      # not Windows, or an old one
            call()


def colour_title_bar(root: tk.Tk, background: str, text: str) -> None:
    """Windows 11 can draw the title bar in our colours. Elsewhere it stays as it is."""
    def number(colour: str) -> int:         # Windows wants blue, green, red
        return int(colour[5:7] + colour[3:5] + colour[1:3], 16)

    with contextlib.suppress(AttributeError, OSError, tk.TclError):
        user32, dwm = ctypes.WinDLL("user32"), ctypes.WinDLL("dwmapi")
        user32.GetParent.restype = ctypes.c_void_p
        window = ctypes.c_void_p(user32.GetParent(ctypes.c_void_p(root.winfo_id())))
        for what, colour in ((35, background), (36, text)):     # DWMWA_CAPTION_COLOR, DWMWA_TEXT_COLOR
            value = ctypes.c_int(number(colour))
            dwm.DwmSetWindowAttribute(window, what, ctypes.byref(value), ctypes.sizeof(value))


def dress_window(root: tk.Tk, look: "Look") -> None:
    """Our icon and colours for the frame that Windows draws around the window."""
    with contextlib.suppress(tk.TclError):
        root.peersync_icons = [tk.PhotoImage(master=root, data=data) for data in ICONS]     # Tk doesn't keep them
        root.iconphoto(True, *root.peersync_icons)
    root.configure(background=look.c.background)
    root.update_idletasks()                 # the frame must exist
    colour_title_bar(root, look.c.panel, look.c.panel_text)


def animations_on() -> bool:
    """False if the user has switched off animations in Windows."""
    on = ctypes.c_int(1)
    with contextlib.suppress(AttributeError, OSError):
        ctypes.WinDLL("user32").SystemParametersInfoW(0x1042, 0, ctypes.byref(on), 0)   # SPI_GETCLIENTAREAANIMATION
    return bool(on.value)


# ------------------------------------------------------------- how things look

class Look:
    """Colours, fonts and sizes of one window."""

    def __init__(self, root: tk.Tk, colours: str):
        self.name, self.c = colours, THEMES[colours]
        self.scale = round(root.winfo_fpixels("1i") / 96, 2)        # Tk measures 0.9989 instead of 1
        available = set(font.families(root))
        self.family = next((f for f in FAMILIES if f in available), font.nametofont("TkDefaultFont", root).actual("family"))
        self._root = root
        self._fonts: dict[tuple[int, bool], font.Font] = {}

    def p(self, size: float) -> int:
        """Pixels on this screen for a size at 100 % scaling."""
        return round(size * self.scale)

    def font(self, size: int = 14, bold: bool = False) -> font.Font:
        if (size, bold) not in self._fonts:
            self._fonts[size, bold] = font.Font(self._root, family=self.family, size=-self.p(size),
                                                weight="bold" if bold else "normal")
        return self._fonts[size, bold]

    def wire(self, number: int | None) -> Wire:
        return self.c.other if number is None else self.c.wires[number]


def fit(text: str, used: font.Font, width: int) -> str:
    """The text, shortened with "…" if it is wider than that."""
    if used.measure(text) <= width:
        return text
    low, high = 0, min(len(text), max(1, width))
    while low < high:                       # looks for the longest beginning that fits
        middle = (low + high + 1) // 2
        if used.measure(text[:middle] + "…") <= width:
            low = middle
        else:
            high = middle - 1
    return text[:low].rstrip() + "…"


def people(number: int) -> str:
    return f"{number} {'person' if number == 1 else 'people'}"


def names(who: list[str]) -> str:
    return " and ".join(filter(None, (", ".join(who[:-1]), who[-1]))) if who else ""


class Button(tk.Button):
    """kind: "main" (filled), "plain" (with a border) or "link" (underlined)."""

    def __init__(self, parent: tk.Widget, look: Look, text: str, command: Callable, kind: str = "main",
                 on_panel: bool = False):
        c = look.c
        ground = c.panel if on_panel else parent["background"]
        colours = {"main": (c.button, c.button_text), "plain": (ground, c.text),
                   "link": (ground, c.panel_text if on_panel else c.text)}[kind]
        used = font.Font(parent, family=look.family, size=-look.p(14), weight="bold", underline=kind == "link")
        self._font = used                   # a font without a reference disappears
        super().__init__(parent, text=text, command=command, font=used, background=colours[0], foreground=colours[1],
                         activebackground=colours[0], activeforeground=colours[1], disabledforeground=c.dim,
                         relief="solid" if kind == "plain" else "flat", borderwidth=1 if kind == "plain" else 0,
                         padx=look.p(0 if kind == "link" else 16), pady=look.p(0 if kind == "link" else 8),
                         cursor="hand2", highlightthickness=look.p(2), highlightbackground=ground, highlightcolor=c.text)
        self.bind("<Return>", lambda event: self.invoke())


class Field(tk.Frame):
    """An input field with a border, and a hint while it is empty."""

    def __init__(self, parent: tk.Widget, look: Look, text: str = "", hint: str = ""):
        c = look.c
        super().__init__(parent, background=c.edge, padx=1, pady=1)
        inner = tk.Frame(self, background=c.background)
        inner.pack(fill="both", expand=True)
        self.entry = tk.Entry(inner, font=look.font(14), background=c.background, foreground=c.text, relief="flat",
                              insertbackground=c.text, selectbackground=c.you, selectforeground=c.you_text,
                              highlightthickness=0, borderwidth=0, width=1)
        self.entry.pack(fill="both", expand=True, padx=look.p(12), pady=look.p(11))
        self.entry.insert(0, text)
        self._hint = tk.Label(inner, font=look.font(14), background=c.background, foreground=c.dim, anchor="w",
                              borderwidth=0, padx=0)
        self._place = dict(x=look.p(13), rely=0.5, anchor="w")
        self._hint.bind("<Button-1>", lambda event: self.entry.focus_set())
        self.set_hint(hint)
        self.entry.bind("<FocusIn>", lambda event: self.configure(background=c.text))
        self.entry.bind("<FocusOut>", lambda event: self.configure(background=c.edge))
        # Tcl calls this for every change, also for one that our own code makes.
        self.entry.configure(validate="key", validatecommand=(self.register(self._changed), "%P"))

    def set_hint(self, hint: str) -> None:
        self._hint["text"] = hint
        self._show_hint(self.entry.get())

    def _changed(self, text: str) -> bool:
        self._show_hint(text)
        return True

    def _show_hint(self, text: str) -> None:
        if text:
            self._hint.place_forget()
        else:
            self._hint.place(**self._place)

    def get(self) -> str:
        return self.entry.get()


class Clickable(tk.Canvas):
    """A canvas with places that can be clicked."""

    def __init__(self, parent: tk.Widget, look: Look, background: str):
        super().__init__(parent, background=background, highlightthickness=0, width=1, height=1)
        self.look, self.p = look, look.p
        self.places: dict[str, tuple[tuple[int, int, int, int], Callable]] = {}     # name -> (box, what a click does)
        self.bind("<Button-1>", self._clicked)
        self.bind("<Motion>", lambda event: self.configure(cursor="hand2" if self.place_at(event.x, event.y) else ""))

    def place_at(self, x: float, y: float) -> str | None:
        y = self.canvasy(y)
        return next((name for name, ((x0, y0, x1, y1), _) in self.places.items() if x0 <= x < x1 and y0 <= y < y1), None)

    def _clicked(self, event) -> None:
        name = self.place_at(event.x, event.y)
        if name is not None:
            self.places[name][1]()

    def text(self, x: float, y: float, text: str, size: int = 14, bold: bool = False, colour: str | None = None,
             width: int | None = None, anchor: str = "w", tag: str | tuple = ()) -> int:
        """A line of text, not wider than `width`."""
        used = self.look.font(size, bold)
        return self.create_text(x, y, text=text if width is None else fit(text, used, width), font=used, anchor=anchor,
                                fill=colour or self.look.c.text, tags=tag)

    def box(self, x0: float, y0: float, x1: float, y1: float, colour: str, tag: str | tuple = ()) -> int:
        return self.create_rectangle(x0, y0, x1, y1, fill=colour, width=0, tags=tag)

    def tile(self, x: float, y: float, w: float, h: float, wire: Wire, name: str = "", size: int = 12,
             tag: str | tuple = ()) -> None:
        """The colour of a person, with the initials. The name is left out for the small ones."""
        self.box(x, y, x + w, y + h, wire.colour, tag)
        if wire.striped:                    # white, with a border in the colour
            edge = max(2, w * 0.12) if name else w * 0.28
            self.box(x + edge, y + edge, x + w - edge, y + h - edge, "#FFFFFF", tag)
        if name:
            self.text(x + w / 2, y + h / 2, initials(name), size, True, wire.text, anchor="center", tag=tag)


def slim_scrollbar(parent: tk.Widget, look: Look, command: Callable) -> ttk.Scrollbar:
    """Without arrows and in our colours. Windows' own scrollbars can't be coloured."""
    style, name = ttk.Style(parent), "PeerSync.Vertical.TScrollbar"
    style.theme_use("clam")
    style.layout(name, [("Vertical.Scrollbar.trough", {"sticky": "ns", "children": [
        ("Vertical.Scrollbar.thumb", {"expand": "1", "sticky": "nswe"})]})])
    style.configure(name, background=look.c.edge, troughcolor=look.c.soft, bordercolor=look.c.soft, relief="flat", gripsize=0,
                    lightcolor=look.c.edge, darkcolor=look.c.edge, width=look.p(8), arrowsize=look.p(8), gripcount=0)
    style.map(name, background=[("active", look.c.dim)])
    return ttk.Scrollbar(parent, orient="vertical", command=command, style=name)


# -------------------------------------------------------------------- the logo

def _arc(cx: float, cy: float, r: float, start: float, end: float) -> list[tuple[float, float]]:
    steps = 48
    angles = (math.radians(start + (end - start) * i / steps) for i in range(steps + 1))
    return [(cx + r * math.cos(a), cy + r * math.sin(a)) for a in angles]


# Three parallel lines, bent into a P: the cables that run side by side. In a field of 92 x 100.
LOGO = tuple(((x, 100.0), *_arc(32, 32, 32 - x, 180, 270), *_arc(52, 40, r, -90, 90), (37.0, 40.0 + r))
             for x, r in ((8.0, 32.0), (19.5, 20.5))) + (((31.0, 100.0), (31.0, 31.0), *_arc(52, 40, 9, -90, 90), (37.0, 49.0)),)


def draw_logo(canvas: tk.Canvas, x: float, y: float, height: float, colour: str, tag: str = "", foot: float = 0.0) -> None:
    """`foot`: how much longer the lines are at the bottom."""
    unit = height / 100
    for line in LOGO:
        points = [(x + px * unit, y + py * unit + (foot if i == 0 else 0)) for i, (px, py) in enumerate(line)]
        canvas.create_line(points, width=(8.5 if height > 200 else 7.5) * unit,      # small: keeps the gaps visible
                            fill=colour, capstyle="butt", joinstyle="miter", tags=tag)


# --------------------------------------------------- people, cables and squares

class Room(Clickable):
    """The panel with the people on the left, and the file with its squares. The cables connect them."""

    def __init__(self, parent: tk.Widget, look: Look, state: GuiState, address: str, actions: dict[str, Callable]):
        """`actions`: what the buttons do: open (with the conversation), connect, copy, speed, settings, download, folder."""
        super().__init__(parent, look, look.c.background)
        self.state, self.address, self.actions = state, address, actions
        self.picked: str | None = None      # the file on the screen
        self.page = ""                      # the button at the bottom that is on: "speed", "settings" or none
        self.copied = False
        self.middle = 0                     # where the squares end on the right
        self.cables: dict[str, Cable] = {}
        self._first = 0                     # the first person that is visible
        self._rows = 0                      # how many are visible
        self._squares: list[int] = []       # canvas items
        self._stripes: list[int] = []       # the white part of each square, for striped wires
        self._shown: tuple = ()             # what the squares show now, so that only new ones are painted
        self._flying: list[tuple[str, float, int]] = []         # (person, start time, canvas item)
        self._seen: dict[str, int] = {}     # pieces per person that have already moved
        self._seen_of: str | None = None    # ... in this download
        self._next_step: str | None = None
        self._animate = animations_on()
        self.bind("<MouseWheel>", self._wheel)

    # ------------------------------------------------------------ measurements

    @property
    def wide(self) -> bool:
        return self.winfo_width() >= self.p(WIDE)

    @property
    def panel(self) -> int:
        return self.p(PANEL if self.wide else PANEL_SMALL)

    @property
    def grid_left(self) -> int:
        return self.panel + self.p((ZONE if self.wide else ZONE_SMALL) + 24)

    @property
    def grid_height(self) -> int:
        return min(self.p(GRID_H), round(self.winfo_height() * 0.3))

    @property
    def files_top(self) -> int:
        """Where the list of files begins."""
        return self.p(GRID_TOP) + self.grid_height + self.p(62)

    def _port_y(self, node_id: str, everyone: list[str]) -> float:
        """The middle of a port. People above or below the visible ones: outside the window."""
        number = everyone.index(node_id) - self._first
        if number < 0:
            return self.p(-ROW) * -number
        if number >= self._rows:
            return self.winfo_height() + self.p(ROW) * (number - self._rows + 1)
        return self.p(146 + ROW * number + 26)

    # --------------------------------------------------------------- the panel

    def show_panel(self) -> None:
        if not self.middle:                 # the window has no size yet; Gui draws everything when it has
            return
        p, c, state, width, height = self.p, self.look.c, self.state, self.panel, self.winfo_height()
        self.delete("panel")
        self.places = {name: place for name, place in self.places.items() if name in ("download", "folder")}
        self.box(0, 0, width, height, c.panel, "panel")
        draw_logo(self, p(14), p(25), p(36), c.logo, "panel")
        self.text(p(59), p(43), "PeerSync", 25, True, c.panel_text, tag="panel")
        others = state.people()
        online = len(state.peers)
        self._label("open:", 80, width - p(14), None, EVERYONE,
                    f"{people(online)} online" if online else "Nobody else is here yet")
        space = height - p(146 + ROW + 112)             # without the line to connect, and the part below
        self._rows = max(1, min(len(others), space // p(ROW)))
        if len(others) > self._rows and space - self._rows * p(ROW) < p(20):
            self._rows = max(1, self._rows - 1)         # makes room for the line "3 more"
        self._first = max(0, min(self._first, len(others) - self._rows))
        speeds = state.speeds(time.time())
        for number, node_id in enumerate(others[self._first:self._first + self._rows]):
            self._person(node_id, 146 + ROW * number, speeds)
        y = 146 + ROW * min(self._rows, len(others))
        if len(others) > self._rows:
            above, below = self._first, len(others) - self._first - self._rows
            text = ", ".join(filter(None, (f"{above} above" if above else "", f"{below} below" if below else "")))
            self.text(p(26), p(y + 6), f"{text}. Scroll here", 12, colour=c.panel_text, tag="panel")
            y += 18
        self._port(y + 6)
        for i in range(8):                              # the contacts of an empty port
            x = width - p(33) + i * p(19) / 7
            self.create_line(x, p(y + 19), x, p(y + 33), fill=c.pins, width=max(1, p(1.6)), tags="panel")
        room = width - p(26 + 54)
        text = next((t for t in ("Connect to a computer", "Connect to someone") if self.look.font(14, True).measure(t) <= room),
                    "Connect")
        self.text(p(26), p(y + 26), text, 14, True, c.panel_text, tag="panel")
        self._click("connect", (p(14), p(y), width, p(y + 52)))
        self._foot(width, height)

    def _click(self, action: str, box: tuple) -> None:
        name, _, argument = action.partition(":")
        run = self.actions[name]
        self.places[action] = box, (lambda: run(argument or None)) if name == "open" else run

    def _port(self, y: float) -> None:
        self.box(self.panel - self.p(46), self.p(y), self.panel, self.p(y + PORT_H), self.look.c.port, "panel")

    def _label(self, action: str, y: float, right: int, key: str | None, name: str, below: str) -> None:
        """The name strip of a person, or of everyone."""
        p, c, conversation = self.p, self.look.c, self.state.conversations.get(key)
        chosen = key == self.state.current and not self.page
        colour = c.selected_text if chosen else c.text
        self.box(p(14), p(y), right, p(y + 52), c.selected if chosen else c.label, "panel")
        end = right - p(10)
        if conversation is not None and conversation.unread:
            number = str(min(conversation.unread, 999)) + ("+" if conversation.unread > 999 else "")
            w = max(p(22), self.look.font(13, True).measure(number) + p(10))
            self.box(end - w, p(y + 16), end, p(y + 36), c.button if not chosen else c.panel, "panel")
            self.text(end - w / 2, p(y + 26), number, 13, True, c.button_text if not chosen else c.panel_text,
                      anchor="center", tag=("panel", f"unread:{key or ''}"))
            end -= w + p(8)
        self.text(p(26), p(y + 17), name, 14, True, colour, end - p(26), tag=("panel", f"name:{key or ''}"))
        self.text(p(26), p(y + 36), below, 13, False, colour, end - p(26), tag=("panel", f"about:{key or ''}"))
        self._click(action, (p(14), p(y), right, p(y + 52)))

    def _person(self, node_id: str, y: float, speeds: dict[str, float]) -> None:
        p, state, peer = self.p, self.state, self.state.peers.get(node_id)
        conversation = state.conversations.get(node_id)
        if peer is None:
            about = "Has left"
        elif conversation is not None and conversation.unread:
            about = conversation.lines[-1].text
        elif not peer.reachable:
            about = "Not answering"
        elif node_id in speeds:
            about = f"{speeds[node_id]:.1f} MB/s"
        else:
            about = "Online"
        name = state.peer_name(node_id)
        self._label(f"open:{node_id}", y, self.panel - p(54), node_id, name, about)
        self._port(y + 6)
        if peer is not None:
            self.tile(self.panel - p(40), p(y + 12), p(34), p(28), self.look.wire(state.wire(node_id)), name, 13, "panel")

    def _foot(self, width: int, height: int) -> None:
        p, c = self.p, self.look.c
        self.text(p(14), height - p(98), f"You are {self.state.name}", 14, True, c.panel_text, width - p(28), tag="panel")
        copy = "Copied" if self.copied else "Copy"
        used = self.look.font(14, True)
        link = self.text(width - p(14), height - p(74), copy, 14, True, c.panel_text, anchor="e", tag="panel")
        x0, _, x1, y1 = self.bbox(link)
        self.create_line(x0, y1 - 1, x1, y1 - 1, fill=c.panel_text, tags="panel")
        self._click("copy", (x0 - p(8), height - p(90), width, height - p(60)))
        self.text(p(14), height - p(74), self.address, 14, False, c.panel_text, x0 - p(22), tag=("panel", "address"))
        half = (width - p(28)) // 2
        for i, (name, title) in enumerate((("speed", "Speed"), ("settings", "Settings"))):
            x, y, on = p(14) + i * (half + p(4)), height - p(58), self.page == name
            colour = c.selected_text if on else c.panel_text
            if on:
                self.box(x, y, x + half - p(4), y + p(44), c.selected, "panel")
            wide = p(18) + p(8) + used.measure(title)
            left, middle = x + (half - p(4) - wide) / 2, y + p(22)
            self._icon(name, left, middle, colour)
            self.text(left + p(26), middle, title, 14, True, colour, tag="panel")
            self._click(name, (x, y, x + half - p(4), y + p(44)))

    def _icon(self, name: str, x: float, y: float, colour: str) -> None:
        lines = {"speed": ((0, -5.5, 9, -5.5), (0, 0, 18, 0), (0, 5.5, 13, 5.5)),
                 "settings": ((0, -4, 9, -4), (14, -4, 18, -4), (0, 4, 3, 4), (8, 4, 18, 4), (11.5, -8, 11.5, 0),
                              (5.5, 0, 5.5, 8))}[name]
        for line in lines:
            points = [(x if i % 2 == 0 else y) + v * self.look.scale for i, v in enumerate(line)]
            self.create_line(points, fill=colour, width=self.p(2.4), tags="panel")

    def _wheel(self, event) -> None:
        if event.x < self.panel and len(self.state.people()) > self._rows:
            self._first += -1 if event.delta > 0 else 1
            self.show_panel()
            self.show_cables()

    # ---------------------------------------------------------------- the file

    def show_file(self) -> None:
        """The title, the squares and what is said below them."""
        if not self.middle:
            return
        p, c = self.p, self.look.c
        self.delete("file")
        for name in ("download", "folder"):
            self.places.pop(name, None)
        row = self.state.download_of(self.picked) if self.picked else None
        file = self.state.files.get(self.picked)
        left, bottom = self.grid_left, p(GRID_TOP) + self.grid_height
        width = min(self.middle - left, p(460))
        if row is None and file is None:
            self._squares, self._stripes, self._shown = [], [], ()
            self.delete("square")
            empty = not self.state.files
            self.create_text(left, p(34), anchor="nw", width=width, fill=c.text, font=self.look.font(24, True), tags="file",
                             text=("Nothing is shared yet" if self.state.peers else "Nobody is connected yet") if empty
                             else "Choose a file below")
            self.create_text(left, p(72), anchor="nw", width=width, fill=c.dim, font=self.look.font(14), tags="file",
                             text="" if not empty else "Share a file. Everyone who is here can then download it."
                             if self.state.peers else
                             "Connect to one computer, or give the others your address. Their files appear here.")
            return
        title, below, button = self._words(file, row)
        self.text(left, p(26), row.name if row and row.name else file.name if file else "", 15, tag=("file", "name"),
                  width=self.middle - left)
        size = 24 if self.look.font(24, True).measure(title) < 1.8 * width else 20
        for i, line in enumerate(_two_lines(title, self.look.font(size, True), width).split("\n")):
            self.text(left, p(52 + 28 * i), line, size, True, tag=("file", "title"))
        self.box(left - p(24), p(GRID_TOP), left - p(8), bottom, c.port, "file")
        self._show_squares(file, row)
        space = self.middle - left
        if button:
            action, text = button
            wide = self.look.font(14, True).measure(text) + p(36)
            self.box(self.middle - wide, bottom + p(10), self.middle, bottom + p(48), c.button, "file")
            self.text(self.middle - wide / 2, bottom + p(29), text, 14, True, c.button_text, anchor="center",
                      tag=("file", "button"))
            self._click(action, (self.middle - wide, bottom + p(10), self.middle, bottom + p(48)))
            space -= wide + p(14)
        failed = row is not None and row.state == "failed"
        used = self.look.font(13)
        lines = _two_lines(below, used, space)
        self.create_text(left, bottom + p(10), anchor="nw", text=lines, font=used, tags=("file", "below"),
                         fill=c.error if failed else c.dim)

    def _words(self, file: FileRow | None, row: TransferRow | None) -> tuple[str, str, tuple[str, str] | None]:
        """What is said about the file: the title, the text below, and (action, text) of the button."""
        state = self.state
        holders = [p for p in file.holders if p in state.peers] if file else []
        get = "download", f"Download from {fitting(state.peer_name(holders[0])) if len(holders) == 1 else people(len(holders))}"
        if row is None or row.state == "failed" and file is not None and file.mine:
            if file.mine:
                return "You share this file. Everyone can download it.", "Yellow squares are on your computer.", None
            return (f"{format_size(file.size)} from {fitting(state.peer_name(holders[0])) if len(holders) == 1 else people(len(holders))}",
                    "Each square is a piece of the file. Different people send different pieces.", get if holders else None)
        if row.state == "failed":
            return "The download did not work", row.detail.removeprefix("failed: "), get if holders else None
        count = sum(row.per_peer.values())
        sent = names([f"{fitting(state.peer_name(p))} sent {n}" for p, n in
                      sorted(row.per_peer.items(), key=lambda item: -item[1])])
        if row.state == "done":
            return (f"All {count} pieces are here and correct. It took {row.duration_s:.1f} seconds.", sent, ("folder", "Open folder"))
        if row.waiting_s is not None:
            here = f"{count} of {row.squares.pieces} pieces are here. " if row.squares is not None and row.squares.pieces else ""
            return ("Waiting for the others to come back",
                    f"{here}The download goes on by itself. It stops if nobody is back within {row.waiting_s / 60:g} minutes.", None)
        if row.squares is None or not row.squares.pieces:
            return "Asking who has this file", "The download starts as soon as somebody answers.", None
        total, each = row.squares.pieces, row.squares.per_square
        below = ("Each square is one piece of the file, in the colour of the cable it came through." if each == 1 else
                 f"Each square is {each} pieces, in the colour of the person who sent most of them.")
        left = [p for p in row.per_peer if p not in state.peers]
        if left:
            below = f"{names([fitting(state.peer_name(p)) for p in left])} left. The others send the rest."
        if count >= total:
            return f"All {total} pieces are here. Checking the file", below, None
        speed = sum(row.speeds(time.time()).values())
        rest = f", {_seconds((total - count) / total * row.size / 1e6 / speed)} left" if speed else ""
        return f"{count} of {total} pieces are here{rest}", below, None

    def _show_squares(self, file: FileRow | None, row: TransferRow | None) -> None:
        """Paint the squares. If only some have arrived since the last time, only these."""
        p, c = self.p, self.look.c
        mine = file is not None and file.mine and row is None
        if row is not None and row.squares is not None:
            squares = row.squares
        else:                               # how many pieces it has is known when the download starts
            squares = Squares(max(1, -(-(file.size if file else 0) // PIECE)))
        owners, count = squares.owners, max(1, squares.count)
        left, top, height, width = self.grid_left, p(GRID_TOP), self.grid_height, self.middle - self.grid_left
        key = (self.picked, row.transfer_id if row else "", count, mine, left, height, width, c.background)
        if self._shown[:-1] != key:
            self.delete("square")
            gap = max(1, p(4 if count <= 60 else 3 if count <= 120 else 2))
            columns = min(count, max(5, math.ceil(math.sqrt(count * width / height / 1.6))))
            rows = math.ceil(count / columns)
            w, h = (width + gap) / columns, min(p(46), (height + gap) / rows)
            self._squares, self._stripes = [], []
            for i in range(count):
                x, y = left + i % columns * w, top + i // columns * h
                self._squares.append(self.box(x, y, x + w - gap, y + h - gap, c.you if mine else c.empty, "square"))
                edge = min(w - gap, h - gap) * 0.25
                self._stripes.append(self.create_rectangle(x + edge, y + edge, x + w - gap - edge, y + h - gap - edge, width=0,
                                                           fill="#FFFFFF", state="hidden", tags="square"))
            painted = 0
        else:
            painted = self._shown[-1]
        for i in range(painted, len(owners)):
            wire = self.look.wire(self.state.wire(owners[i]))
            self.itemconfigure(self._squares[i], fill=wire.colour)
            if wire.striped:
                self.itemconfigure(self._stripes[i], state="normal")
        self._shown = *key, len(owners)

    # -------------------------------------------------------------- the cables

    def show_cables(self) -> None:
        """A cable to the file for everyone who sends pieces of it now. The others have a loose end."""
        if not self.middle:
            return
        p, state = self.p, self.state
        self.delete("cable")
        others = state.people()
        row = state.download_of(self.picked) if self.picked else None
        speeds = {n: s for n, s in (row.speeds(time.time()) if row else {}).items() if n in state.peers and n in others}
        zone = p(ZONE if self.wide else ZONE_SMALL)
        first, room = p(GRID_TOP + 22), self.grid_height - p(44)
        space = Space(self.panel, self.panel + zone - p(24), first, min(p(38), room / max(1, len(speeds) - 1)), self.look.scale)
        self.cables = route(space, {n: self._port_y(n, others) for n in speeds}, speeds)
        for node_id, cable in self.cables.items():
            wire = self.look.wire(state.wire(node_id))
            self._line(cable.points, cable.width, wire, f"cable:{node_id}")
            (x, y), high = cable.points[-1], min(p(24), space.gap - p(4) if len(speeds) > 1 else p(24))
            self.box(x - p(6), y - high / 2, x + p(12), y + high / 2, wire.colour, "cable")
            self.box(x + p(12), y - high * 0.3, x + p(24), y + high * 0.3, wire.colour, "cable")
        for node_id in others[self._first:self._first + self._rows]:
            if node_id in state.peers and node_id not in self.cables:
                self._loose(self._port_y(node_id, others), self.look.wire(state.wire(node_id)))
        self.tag_raise("flying")

    def _line(self, points: Iterable, width: float, wire: Wire, name: str) -> None:
        self.create_line(*points, width=width, fill=wire.colour, capstyle="butt", joinstyle="round", tags=("cable", name))
        if wire.striped:
            self.create_line(*points, width=max(1, width * 0.34), fill="#FFFFFF", capstyle="butt", joinstyle="round",
                             tags="cable")

    def _loose(self, y: float, wire: Wire) -> None:
        p, x = self.p, self.panel
        self._line([(x, y), (x + p(14), y), (x + p(20), y + p(3)), (x + p(22), y + p(10)), (x + p(22), y + p(15))], p(6), wire, "")
        self.box(x + p(13), y + p(13), x + p(31), y + p(27), wire.colour, "cable")
        self.box(x + p(18), y + p(27), x + p(26), y + p(31), wire.colour, "cable")

    # ------------------------------------------------------------ moving pieces

    def pieces_arrived(self) -> None:
        """Let a piece move for each real one that has arrived in the download on the screen."""
        row = self.state.download_of(self.picked) if self.picked else None
        if row is None or row.transfer_id != self._seen_of:
            self._seen_of, self._seen = (row.transfer_id, dict(row.per_peer)) if row else (None, {})
            self.stop_moving()
            return
        now = time.monotonic()
        for node_id, count in row.per_peer.items():
            new, self._seen[node_id] = count - self._seen.get(node_id, 0), count
            own = [start for who, start, _ in self._flying if who == node_id]
            for _ in range(min(new, MAX_FLYING - len(own)) if self._animate and self.winfo_viewable() else 0):
                own.append(max([now, *(start + FLY_GAP_S for start in own)]))
                self._flying.append((node_id, own[-1], self.create_rectangle(-9, -9, -9, -9, fill="#FFFFFF", width=0,
                                                                             tags="flying", state="hidden")))
        if self._flying and self._next_step is None:
            self._next_step = self.after(FLY_MS, self.move)

    def move(self) -> None:
        """One step of the animation. Goes on only while something moves."""
        now, staying = time.monotonic(), []
        self._next_step = None
        for node_id, start, item in self._flying:
            part, cable = (now - start) / FLY_S, self.cables.get(node_id)
            if part >= 1 or cable is None:
                self.delete(item)
                continue
            staying.append((node_id, start, item))
            if part >= 0:
                x, y = cable.at(part)
                half = max(self.p(4), cable.width - self.p(3)) / 2
                self.coords(item, x - half, y - half, x + half, y + half)
                self.itemconfigure(item, state="normal")
        self._flying = staying
        if staying:
            self._next_step = self.after(FLY_MS, self.move)

    def stop_moving(self) -> None:
        self.delete("flying")
        self._flying = []

    def show_all(self) -> None:
        self.show_file()
        self.show_panel()
        self.show_cables()


def fitting(name: str) -> str:
    return shorten(name, 24)


def _seconds(value: float) -> str:
    value = max(1, math.ceil(value))
    if value >= 120:
        return f"about {round(value / 60)} minutes"
    return f"about {value} second{'s' * (value != 1)}"


def _two_lines(text: str, used: font.Font, width: int) -> str:
    """The text on at most two lines. The second one ends with "…" if there is more."""
    if used.measure(text) <= width:
        return text
    first, comma, rest = text.partition(", ")
    if comma and max(used.measure(first + ","), used.measure(rest)) <= width:
        return f"{first},\n{rest}"          # reads better than a break somewhere
    first = ""
    for word in text.split(" "):
        if used.measure(f"{first} {word}".strip()) > width:
            break
        first = f"{first} {word}".strip()
    return f"{first}\n{fit(text[len(first):].strip(), used, width)}" if first else fit(text, used, width)


# --------------------------------------------------------------- list of files

class FileList(Clickable):
    """All files, one per line. Only the visible lines are drawn."""

    def __init__(self, parent: tk.Widget, look: Look, state: GuiState, picked: Callable, download: Callable):
        super().__init__(parent, look, look.c.background)
        self.state, self.chosen = state, None
        self._picked, self._first = picked, 0
        self.bar = slim_scrollbar(self, look, self.scroll)
        self.configure(takefocus=1, highlightthickness=look.p(2), highlightbackground=look.c.background,
                       highlightcolor=look.c.edge)
        self.bind("<MouseWheel>", lambda event: self.scroll("scroll", -1 if event.delta > 0 else 1, "units"))
        self.bind("<Double-1>", lambda event: download())
        self.bind("<Return>", lambda event: download())
        self.bind("<Up>", lambda event: self._step(-1))
        self.bind("<Down>", lambda event: self._step(1))
        self.bind("<Configure>", lambda event: self.show())

    @property
    def visible(self) -> int:
        return max(1, self.winfo_height() // self.p(FILE_ROW))

    def scroll(self, what: str, value, unit: str = "") -> None:
        """Called by the mouse wheel and by the scrollbar."""
        if what == "moveto":
            self._first = round(float(value) * len(self.state.files))
        else:
            self._first += int(value) * (self.visible if unit == "pages" else 1)
        self.show()

    def _step(self, by: int) -> None:
        files = list(self.state.files)
        if files:
            at = files.index(self.chosen) + by if self.chosen in self.state.files else 0
            self.choose(files[max(0, min(at, len(files) - 1))])

    def choose(self, file_id: str) -> None:
        self.focus_set()
        at = list(self.state.files).index(file_id)
        if not self._first <= at < self._first + self.visible:
            self._first = at if at < self._first else at - self.visible + 1
        self._picked(file_id)

    def show(self) -> None:
        p, c, state, width = self.p, self.look.c, self.state, self.winfo_width()
        self.delete("all")
        self.places = {}
        total = len(state.files)
        if not total:
            self.text(0, p(24), "Files that you or the others share appear here.", 14, colour=c.dim, width=width)
        self._first = max(0, min(self._first, total - self.visible))
        if total > self.visible:
            self.bar.set(self._first / total, (self._first + self.visible) / total)
            self.bar.place(relx=1.0, y=0, relheight=1.0, anchor="ne")
            width -= p(14)
        else:
            self.bar.place_forget()
        files = list(state.files.values())[self._first:self._first + self.visible]
        for i, file in enumerate(files):
            y = i * p(FILE_ROW)
            if file.file_id == self.chosen:
                self.box(0, y, width, y + p(FILE_ROW), c.soft)
            self.create_line(0, y, width, y, fill=c.line)
            self._row(file, y + p(FILE_ROW) / 2, width)
            self.places[file.file_id] = (0, y, width, y + p(FILE_ROW)), lambda f=file.file_id: self.choose(f)

    def _row(self, file: FileRow, y: float, width: int) -> None:
        p, c = self.p, self.look.c
        row, tag = self.state.download_of(file.file_id), f"row:{file.file_id}"
        status = "Not yet"
        if row is not None and row.state == "running":
            status = f"{math.floor(row.percent)}%"
        elif row is not None and row.state == "done":
            status = "You have it"
        elif file.mine:
            status = "Yours"
        elif row is not None:
            status = "Failed"
        self.text(width - p(8), y, status, 13, colour=c.dim, anchor="e", tag=(tag, "status"))
        x = width - p(94)
        if file.mine and (row is None or row.state != "done"):
            self.box(x - p(16), y - p(8), x, y + p(8), c.you)
        else:
            holders = [n for n in self.state.people() if n in file.holders]
            more = len(holders) - 3
            for node_id in reversed(holders[:3]):
                self.tile(x - p(16), y - p(8), p(16), p(16), self.look.wire(self.state.wire(node_id)))
                x -= p(19)
            if more > 0:
                self.text(width - p(94) - p(60), y, f"+{more}", 12, colour=c.dim, anchor="e", tag=tag)
        right = width - p(94) - p(82)
        size = self.text(right, y, format_size(file.size), 13, colour=c.dim, anchor="e", tag=(tag, "size"))
        self.text(p(8), y, file.name, 14, True, width=max(p(20), self.bbox(size)[0] - p(20)), tag=(tag, "name"))


# -------------------------------------------------------------------- the chat

class Chat(tk.Frame):
    """The conversation on the screen. Each message is exactly two lines of the text widget."""

    def __init__(self, parent: tk.Widget, look: Look, state: GuiState, send: Callable, connect: Callable):
        c, p = look.c, look.p
        super().__init__(parent, background=c.soft)
        self.look, self.state = look, state
        self._from = self._to = 0           # numbers of the messages in the widget
        tk.Frame(self, background=c.line, width=1).pack(side="left", fill="y")
        head = tk.Frame(self, background=c.soft)
        head.pack(fill="x", padx=p(24), pady=(p(9), p(8)))
        self.head = tk.Label(head, font=look.font(17, True), background=c.soft, foreground=c.text, anchor="w", width=1)
        self.head.pack(fill="x")
        self.about = tk.Label(head, font=look.font(13), background=c.soft, foreground=c.dim, anchor="w", width=1)
        self.about.pack(fill="x")
        tk.Frame(self, background=c.line, height=1).pack(fill="x")
        bottom = tk.Frame(self, background=c.soft)
        bottom.pack(side="bottom", fill="x", padx=p(20), pady=(p(6), p(16)))
        self.send_button = Button(bottom, look, "Send", send)
        self.send_button.pack(side="right", fill="y")
        self.field = Field(bottom, look)
        self.field.pack(side="left", fill="x", expand=True, padx=(0, p(8)))
        self.entry = self.field.entry
        self.entry.bind("<Return>", lambda event: send())
        frame = tk.Frame(self, background=c.soft)
        frame.pack(fill="both", expand=True)
        self.text = tk.Text(frame, wrap="word", state="disabled", relief="flat", borderwidth=0, highlightthickness=0,
                            padx=p(24), pady=p(12), width=1, height=1, font=look.font(14), background=c.soft,
                            foreground=c.text, cursor="arrow", selectbackground=c.edge, selectforeground=c.background)
        bar = slim_scrollbar(frame, look, self.text.yview)
        self.text.configure(yscrollcommand=bar.set)
        bar.pack(side="right", fill="y")
        self.text.pack(fill="both", expand=True)
        self.empty = tk.Frame(frame, background=c.soft)
        self._empty_text = tk.Label(self.empty, font=look.font(14), background=c.soft, foreground=c.dim, wraplength=p(260),
                                    justify="center")
        self._empty_text.pack()
        self._empty_button = Button(self.empty, look, "Connect to a computer", connect)
        self._tags()
        self.text.bind("<Configure>", lambda event: self._resized(event.width))

    def _tags(self) -> None:
        c, p, text, small = self.look.c, self.look.p, self.text, self.look.font(13)
        for number, wire in enumerate((*c.wires, c.other)):
            text.tag_configure(f"edge{number}", background=wire.colour)
            text.tag_configure(f"tile{number}", foreground=wire.text, font=self.look.font(12, True),
                               background="#FFFFFF" if wire.striped else wire.colour)
        text.tag_configure("name", font=self.look.font(14, True))
        text.tag_configure("time", font=small, foreground=c.dim)
        # The space is always below a text: the space above it would get the colour of the tile, too.
        text.tag_configure("head", spacing3=p(4))
        text.tag_configure("said", spacing3=p(16))
        text.tag_configure("status", font=small, foreground=c.dim, justify="right", lmargin1=p(30), lmargin2=p(30),
                           spacing1=p(4), spacing3=p(16))
        text.tag_configure("own", background=c.you, foreground=c.you_text, spacing1=p(7), spacing3=p(7))
        with contextlib.suppress(tk.TclError):          # Tk before 8.6.6 paints the margin yellow, too
            text.tag_configure("own", lmargincolor=c.soft)
        text.tag_configure("info", font=small, foreground=c.dim, spacing3=p(9))
        text.tag_configure("error", font=small, foreground=c.error, spacing3=p(9))
        self._tiny = font.Font(self, size=-1)
        text.tag_configure("gap", font=self._tiny)
        text.tag_raise("sel")

    def _resized(self, width: int) -> None:
        """Our own messages start further left if they are longer. Tk has no such tag, so there is one per width."""
        room = width - 2 * self.look.p(24)
        for i in range(1, BUBBLES + 1):
            margin = max(round(room * 0.14), room - i * self.look.p(BUBBLE_W))
            self.text.tag_configure(f"own{i}", lmargin1=margin, lmargin2=margin)
        # Without this, a smaller window hides the newest line, and then stops following new ones.
        self.text.yview_moveto(1.0)

    def open(self) -> None:
        """Show the conversation that is chosen now. Even 1,000 long messages take less than 50 ms."""
        conversation = self.state.conversation(self.state.current)
        self.text["state"] = "normal"
        self.text.delete("1.0", "end")
        self._from = self._to = conversation.first_line
        self.add(range(conversation.first_line, conversation.first_line + len(conversation.lines)))
        self.text.yview_moveto(1.0)
        self.show_head()

    def show_head(self) -> None:
        state, key, width = self.state, self.state.current, max(self.look.p(100), self.winfo_width() - self.look.p(52))
        name = EVERYONE if key is None else state.peer_name(key)
        peer, online = state.peers.get(key), len(state.peers)
        if key is None:
            about = ("Nobody is connected" if not online else "One person sees these messages" if online == 1 else
                     "Both people see these messages" if online == 2 else
                     f"All {people(online)} see these messages")
        else:
            about = ("Has left. You can still read the messages" if peer is None else "Not answering at the moment"
                     if not peer.reachable else f"Only {name} sees these messages")
        self.head["text"] = fit(name, self.look.font(17, True), width)
        self.about["text"] = fit(about, self.look.font(13), width)
        self.field.set_hint(fit("Write to everyone" if key is None else f"Write to {name}", self.look.font(14),
                                max(self.look.p(60), self.entry.winfo_width())))
        alone = key is None and not online
        if state.conversation(key).lines:
            self.empty.place_forget()
        else:
            self._empty_text["text"] = ("You are the first one here. Give the others your address, or connect to one of "
                                        "them." if alone else "No messages yet.")
            if alone:
                self._empty_button.pack(pady=(self.look.p(14), 0))
            else:
                self._empty_button.pack_forget()
            self.empty.place(relx=0.5, rely=0.45, anchor="center")

    def add(self, numbers: Iterable[int]) -> None:
        """Show new messages, and the changed ones again."""
        conversation, text = self.state.conversation(self.state.current), self.text
        at_end = text.yview()[1] == 1.0     # don't scroll away from what the user is reading
        text["state"] = "normal"
        new: list = []
        for number in numbers:
            line = conversation.line(number)
            if number >= self._to:
                self._to = number + 1
                if line is not None:
                    new += [*self._parts(line), "\n", ("gap",) if line.kind in ("info", "error") else ()]
                else:
                    new += ["\n\n", ()]     # already too old; removed below
            elif line is not None:
                at = 2 * (number - self._from) + 1
                text.delete(f"{at}.0", f"{at + 1}.end")
                text.insert(f"{at}.0", *self._parts(line))
        if new:
            text.insert("end", *new)
        if conversation.first_line > self._from:
            text.delete("1.0", f"{2 * (conversation.first_line - self._from) + 1}.0")
            self._from = conversation.first_line
        text["state"] = "disabled"
        if at_end:
            text.yview_moveto(1.0)          # see("end") does the same, but takes 18 ms instead of 0.4

    def _parts(self, line: ChatLine) -> list:
        """Text and tag of each part of a message, as Text.insert() wants them. Exactly one line break inside."""
        if line.kind in ("info", "error"):
            return [line.text, (line.kind,), "\n", (line.kind,), " ", ("gap",)]
        if line.kind == "own":
            # Long texts fill the whole width anyway, so only the beginning is measured.
            width = self.look.font(14).measure(line.text[:200]) + self.look.p(18)
            bubble = f"own{min(BUBBLES, math.ceil(width / self.look.p(BUBBLE_W)))}"
            failed = line.status.startswith("not sent")
            return [f" {line.text}\n", ("own", bubble), f"{line.time}  {line.status}",
                    ("status", "error") if failed else ("status",)]
        number = self.state.wire(line.from_id)
        number = len(self.look.c.wires) if number is None else number
        return [" ", ("head", f"edge{number}"), f" {initials(line.who)} ", ("head", f"tile{number}"),
                " ", ("head", f"edge{number}"), f"  {shorten(line.who, 60)}  ", ("head", "name"), f"{line.time}\n", ("head", "time"),
                line.text, ("said",)]

    def shown(self) -> list[str]:
        """The texts of the messages in the widget."""
        lines = self.text.get("1.0", "end").splitlines()[:2 * (self._to - self._from)]
        return ["\n".join(filter(None, (a.strip(), b.strip()))) for a, b in zip(lines[::2], lines[1::2])]


# -------------------------------------------------------------------- speeds

class SpeedPage(Clickable):
    """Are more senders really faster? The answer from the downloads since the program started."""

    def __init__(self, parent: tk.Widget, look: Look, state: GuiState):
        super().__init__(parent, look, look.c.background)
        self.state = state
        self.bind("<Configure>", lambda event: self.show())
        self.bind("<MouseWheel>", lambda event: self.yview_scroll(-1 if event.delta > 0 else 1, "units")
                  if self.bbox("all") and self.bbox("all")[3] > self.winfo_height() else None)

    def show(self) -> None:
        p, c, width = self.p, self.look.c, self.winfo_width()
        self.delete("all")
        speeds = self.state.average_speeds()
        most, best = (max(speeds), max(speeds.values())) if speeds else (0, 0.0)
        if len(speeds) > 1 and 1 in speeds:
            times = speeds[most] / speeds[1]
            title = f"{people(most)} sent {times:.1f} times as fast as 1"
        else:
            title = f"Average speed so far: {best:.1f} MB/s" if speeds else "No downloads to compare yet"
        below = ("Average download speed by the number of people who sent, since you started PeerSync" if speeds else
                 "Download files from one, two and three people. Their speeds appear here side by side.")
        x = p(24)
        self.text(x, p(38), title, 30, True, width=width - 2 * x, tag="title")
        self.text(x, p(70), below, 14, colour=c.dim, width=width - 2 * x)
        y = p(104)
        label = self.look.font(14).measure(people(10)) + p(14)
        for number, speed in speeds.items():
            strands = min(number, 8)
            high, gap = p(12 if strands <= 4 else 7), p(4 if strands <= 4 else 3)
            whole = strands * (high + gap) - gap
            self.text(x, y + whole / 2, people(number), 14)
            end = x + label + (width - 2 * x - label - p(120)) * speed / best
            for i in range(strands):        # as many lines as people
                self.box(x + label, y + i * (high + gap), end, y + i * (high + gap) + high, c.button, "bar")
            self.text(end + p(12), y + whole / 2, f"{speed:.1f} MB/s", 19, True, tag="speed")
            y += whole + p(20)
        y += p(16)
        two = width >= p(900)
        half = (width - 2 * x - p(40)) // 2 if two else width - 2 * x
        end = self._downloads(x, y, half)
        end = max(end, self._people(x + half + p(40), y, half) if two else self._people(x, end + p(30), half))
        self.configure(scrollregion=(0, 0, width, max(end + p(20), self.winfo_height())), yscrollincrement=p(30))

    def _table(self, x: int, y: int, width: int, title: str, columns: dict[str, float]) -> list[float]:
        """The title and the head of a table. Returns where the columns begin."""
        p, c, places, at = self.p, self.look.c, [], float(x)
        self.text(x, y, title, 17, True)
        for name, share in columns.items():
            self.text(at, y + p(28), name, 13, colour=c.dim, width=round(width * share) - p(8))
            places.append(at)
            at += width * share
        return [*places, x + width]

    def _downloads(self, x: int, y: int, width: int) -> float:
        p, c = self.p, self.look.c
        at = self._table(x, y, width, "Your downloads", {"File": 0.36, "Size": 0.15, "From": 0.19, "Time": 0.12, "Speed": 0.18})
        y += p(44)
        for done in list(self.state.finished)[:-9:-1]:          # the newest eight, the last one on top
            self.create_line(x, y, x + width, y, fill=c.line)
            row = y + p(20)
            senders = sorted((n for n, pieces in done.per_peer.items() if pieces), key=lambda n: -done.per_peer[n])
            texts = (done.name, format_size(done.size), None, f"{done.duration_s:.1f} s", f"{done.size / 1e6 / done.duration_s:.1f} MB/s")
            for i, text in enumerate(texts):
                if text is not None:
                    self.text(at[i], row, text, 14 if i in (0, 4) else 13, i == 4, width=round(at[i + 1] - at[i] - p(8)), tag="done")
            fitting_in = int((at[3] - at[2]) // p(25))
            for i, node_id in enumerate(senders[:fitting_in]):
                self.tile(at[2] + i * p(25), row - p(11), p(22), p(22), self.look.wire(self.state.wire(node_id)),
                          self.state.peer_name(node_id), 10)
            y += p(40)
        if not self.state.finished:
            self.text(x, y + p(16), "None yet.", 14, colour=c.dim)
            y += p(40)
        return y

    def _people(self, x: int, y: int, width: int) -> float:
        p, c, now = self.p, self.look.c, self.state.speeds(time.time())
        at = self._table(x, y, width, "People", {"Name": 0.28, "Address": 0.3, "Message delay": 0.23, "Sends you": 0.19})
        y += p(44)
        for peer in self.state.peers.values():
            self.create_line(x, y, x + width, y, fill=c.line)
            row = y + p(20)
            self.tile(x, row - p(11), p(22), p(22), self.look.wire(self.state.wire(peer.node_id)), peer.name, 10)
            delay = "No answer" if not peer.reachable else f"{peer.delay_ms:.1f} ms" if peer.delay_ms is not None else "None yet"
            speed = f"{now[peer.node_id]:.1f} MB/s" if peer.node_id in now else "Nothing"
            for i, text in enumerate((peer.name, peer.address, delay, speed)):
                left = at[i] + (p(30) if i == 0 else 0)
                self.text(left, row, text, 14 if i == 0 else 13, i == 3, width=round(at[i + 1] - left - p(8)), tag="person")
            y += p(40)
        if not self.state.peers:
            self.text(x, y + p(16), "Nobody is connected.", 14, colour=c.dim)
            y += p(40)
        return y
