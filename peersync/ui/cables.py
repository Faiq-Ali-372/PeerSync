"""Where the cables run (plan §10, P11b). Only numbers, no Tkinter.

A cable goes to the right, turns, goes up or down in a lane of its own, turns again and enters
the file, like the lines of the logo:

    port ────╮
             │  lane
             ╰──────── file
"""

import math
from dataclasses import dataclass

BEND_STEPS = 6                              # straight pieces that draw one bend
WIDEST, THINNEST = 16.0, 6.0                # of a cable that carries pieces, in pixels at 100 % scaling
BETWEEN = 4.0                               # free space between two cables


@dataclass(frozen=True)
class Space:
    """The room between the panel and the file."""
    left: float                             # where the ports are
    right: float                            # where the file is
    first: float                            # height of the first socket of the file
    gap: float                              # between two sockets
    scale: float = 1.0                      # of the screen: 1.5 for 150 %


@dataclass(frozen=True)
class Cable:
    points: tuple[tuple[float, float], ...]
    width: float

    def at(self, part: float) -> tuple[float, float]:
        """The place after this part of the way: 0 = at the person, 1 = at the file."""
        lengths = [math.dist(a, b) for a, b in zip(self.points, self.points[1:])]
        rest = min(1.0, max(0.0, part)) * sum(lengths)
        for (x0, y0), (x1, y1), length in zip(self.points, self.points[1:], lengths):
            if rest <= length:
                share = rest / length if length else 0.0
                return x0 + (x1 - x0) * share, y0 + (y1 - y0) * share
            rest -= length
        return self.points[-1]


def route(space: Space, ports: dict[str, float], speeds: dict[str, float]) -> dict[str, Cable]:
    """One cable for every sender in `speeds`. `ports` gives the height of each person's port.

    The senders keep their order at the file. A cable that goes down has to pass the ones below it,
    so there the highest cable takes the lane on the right. For cables that go up it is the other way
    round. With this rule no two cables cross.
    """
    senders = sorted(speeds, key=ports.__getitem__)
    sockets = {s: space.first + i * space.gap for i, s in enumerate(senders)}
    down = [s for s in senders if sockets[s] > ports[s]]
    up = [s for s in senders if sockets[s] <= ports[s]]
    most = max(len(down), len(up), 1)
    step = (space.right - space.left) / (most + 1)
    widest = max(1.0, min(WIDEST * space.scale, step - BETWEEN, space.gap - BETWEEN))
    thinnest = min(THINNEST * space.scale, widest)
    fastest = max(speeds.values(), default=0) or 1
    cables = {}
    for group in (down[::-1], up):
        for number, sender in enumerate(group, 1):
            points = _path(space.left, ports[sender], space.left + number * step, space.right, sockets[sender], step / 2)
            cables[sender] = Cable(points, thinnest + (widest - thinnest) * speeds[sender] / fastest)
    return cables


def _path(x0: float, y0: float, lane: float, x1: float, y1: float, bend: float) -> tuple[tuple[float, float], ...]:
    way = 1 if y1 > y0 else -1
    r = min(bend, abs(y1 - y0) / 2)
    points = [(x0, y0)]
    for i in range(BEND_STEPS + 1):         # out of the first direction, into the lane
        angle = math.pi / 2 * i / BEND_STEPS
        points.append((lane - r + r * math.sin(angle), y0 + way * r * (1 - math.cos(angle))))
    for i in range(BEND_STEPS + 1):         # out of the lane, towards the file
        angle = math.pi / 2 * i / BEND_STEPS
        points.append((lane + r * (1 - math.cos(angle)), y1 - way * r * (1 - math.sin(angle))))
    return (*points, (x1, y1))
