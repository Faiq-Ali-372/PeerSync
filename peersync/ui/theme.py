"""The colours of the window, light and dark (plan §10, P11b). No Tkinter in here.

People get the colours of the wires in a network cable, in the order in which they join. So the
colour of a cable, of a square and of a name always means the same person. Yellow is always "you".
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Wire:
    """The colour of one person."""
    colour: str
    text: str                               # for the initials on it
    striped: bool = False                   # with white stripes; the initials then stand on white


@dataclass(frozen=True)
class Colours:
    panel: str                              # the yellow panel with the people
    panel_text: str
    logo: str
    label: str                              # the name strips on the panel
    selected: str                           # what is chosen on the panel
    selected_text: str
    port: str
    pins: str                               # the contacts in an empty port
    you: str                                # our own messages and files
    you_text: str
    background: str
    soft: str                               # behind the chat, and the chosen file
    line: str
    edge: str                               # around input fields and buttons
    text: str
    dim: str                                # less important text
    error: str
    button: str
    button_text: str
    empty: str                              # a square whose piece hasn't arrived
    wires: tuple[Wire, ...]
    other: Wire                             # everyone after the eighth person


def _wires(*plain: tuple[str, str]) -> tuple[Wire, ...]:
    return (*(Wire(colour, text) for colour, text in plain), *(Wire(colour, "#000000", True) for colour, _ in plain))


LIGHT = Colours(
    panel="#FFE9A3", panel_text="#2B2208", logo="#2B2208", label="#FFFFFF", selected="#2B2208",
    selected_text="#FFE9A3", port="#2B2208", pins="#FFD45C", you="#FFE08A", you_text="#000000",
    background="#FFFFFF", soft="#F7F5EF", line="#DEDEDA", edge="#8C8C86", text="#141414", dim="#5E5E5A",
    error="#B3261E", button="#2B2208", button_text="#FFFFFF", empty="#DADAD5",
    wires=_wires(("#1B58B8", "#FFFFFF"), ("#D95F02", "#000000"), ("#2A9D5C", "#000000"), ("#6B3F22", "#FFFFFF")),
    other=Wire("#5E5E5A", "#FFFFFF"))

DARK = Colours(
    panel="#2B2512", panel_text="#F2F2F0", logo="#FFE9A3", label="#262625", selected="#FFE08A",
    selected_text="#2B2208", port="#5A4D20", pins="#FFD45C", you="#FFE08A", you_text="#000000",
    background="#1B1B1A", soft="#242423", line="#3A3A38", edge="#7C7C76", text="#F2F2F0", dim="#B0B0AA",
    error="#FF9288", button="#F2F2F0", button_text="#141414", empty="#41413E",
    wires=_wires(("#5B93F0", "#000000"), ("#E8730C", "#000000"), ("#35B06B", "#000000"), ("#AD7650", "#000000")),
    other=Wire("#B0B0AA", "#000000"))

THEMES = {"light": LIGHT, "dark": DARK}


def contrast(a: str, b: str) -> float:
    """How well one colour can be read on the other: 1 (not at all) to 21. Normal text needs 4.5 (WCAG)."""
    def brightness(colour: str) -> float:
        parts = [int(colour[i:i + 2], 16) / 255 for i in (1, 3, 5)]
        red, green, blue = (p / 12.92 if p <= 0.04045 else ((p + 0.055) / 1.055) ** 2.4 for p in parts)
        return 0.2126 * red + 0.7152 * green + 0.0722 * blue
    dark, light = sorted((brightness(a), brightness(b)))
    return (light + 0.05) / (dark + 0.05)
