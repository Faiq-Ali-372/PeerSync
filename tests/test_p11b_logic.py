"""Gate G11, new window: squares, cables, conversations and colours. No window is opened here."""

import itertools
import math
import random
import unittest
from collections import Counter

from peersync.events import Event
from peersync.ui.cables import BETWEEN, Space, route
from peersync.ui.state import MAX_CHAT_LINES, MAX_CONVERSATIONS, MAX_SQUARES, SPEED_S, GuiState, Squares
from peersync.ui.theme import THEMES, contrast
from tests.helpers import slow
from tests.test_p11_gui import acked, done, joined, left, message, progress, started

PEERS = [f"{i:032x}" for i in range(12)]


def at(ts: float, event: Event) -> Event:
    """The same event, created at another time."""
    return Event(event.kind, event.data, ts)


class TestSquares(unittest.TestCase):

    @slow
    def test_random_downloads(self):
        """G11.8: squares match per_peer, never change their colour, and a finished file has no empty square."""
        rng = random.Random(118)
        for run in range(1000):
            total = (0, 1, 240, 241, 5000)[run % 5] if run % 2 else rng.randrange(1, 1500)
            senders = rng.sample(PEERS, rng.randrange(1, 9))
            one_by_one = rng.random() < 0.5             # then we know which piece came from whom
            what = f"seed 118, run {run}: {total} pieces, one by one: {one_by_one}"
            state, per_peer, order, before, colours = GuiState("Me"), {}, [], [], Counter()
            state.apply(started("t", "f", senders))
            while len(order) < total:
                for _ in range(1 if one_by_one else rng.randrange(1, max(2, total // 5))):
                    if len(order) < total:
                        sender = rng.choice(senders)
                        order.append(sender)
                        per_peer[sender] = per_peer.get(sender, 0) + 1
                if len(order) == total and rng.random() < 0.5:
                    break                               # transfer_done alone brings the last pieces
                state.apply(progress("t", len(order), total, dict(per_peer)))
                squares = state.transfers["t"].squares
                self.assertTrue(squares.owners[:len(before)] == before, f"{what}: a filled square changed")
                size = squares.per_square
                full = squares.count if len(order) == total else len(order) // size
                self.assertEqual(len(squares.owners), full, what)
                colours.update(squares.owners[len(before):])
                if size == 1:
                    self.assertEqual(colours, per_peer, what)
                elif one_by_one and full > len(before):
                    in_square = Counter(order[(full - 1) * size:full * size])
                    self.assertEqual(in_square[squares.owners[-1]], max(in_square.values()), f"{what}: wrong colour")
                before = list(squares.owners)
            state.apply(done("t", dict(per_peer)))
            squares = state.transfers["t"].squares
            self.assertEqual(squares.owners[:len(before)], before, f"{what}: a filled square changed at the end")
            self.assertEqual(len(squares.owners), squares.count, f"{what}: an empty square in a finished file")
            self.assertLessEqual(squares.count, MAX_SQUARES, what)
            self.assertEqual(squares.count, 0 if total == 0 else math.ceil(total / math.ceil(total / 240)), what)
            self.assertLessEqual(set(squares.owners), set(per_peer), what)

    def test_strange_counts(self):
        """G11.8: a count that goes back, or is higher than the file, breaks nothing."""
        squares = Squares(3)
        for per_peer in ({"a": 2}, {"a": 1}, {}, {"a": 2, "b": 1}, {"a": 900, "b": 900}):
            squares.update(per_peer)
        self.assertEqual(squares.owners, ["a", "a", "b"])

    def test_speed_per_person(self):
        """G11.8: the speed of a person is that of the last 2 seconds, and falls to nothing when nothing comes."""
        a, b = PEERS[:2]
        state = GuiState("Me")
        state.apply(at(100, Event("transfer_started", dict(transfer_id="t", file_id="f", name="f", size=50_000_000,
                                                            sources=[a, b]))))
        row = state.transfers["t"]
        self.assertEqual(row.speeds(100), {})
        for i in range(1, 21):                          # 1 MB per piece: a sends 10 MB/s, b sends 5 MB/s for 1 s
            state.apply(at(100 + i / 5, progress("t", 0, 50, {a: 2 * i, b: min(i, 5)})))
            speeds = row.speeds(100 + i / 5)
            self.assertAlmostEqual(speeds[a], 10, places=6, msg=f"after {i / 5} s")
            if i <= 5:
                self.assertAlmostEqual(speeds[b], 5, places=6)
        self.assertEqual(set(speeds), {a}, "b has sent nothing for 3 s")
        self.assertAlmostEqual(row.speeds(105)[a], 5, places=6, msg="10 MB in 2 s, nothing in the second one")
        self.assertEqual(row.speeds(104 + SPEED_S), {}, "nothing for 2 s")
        self.assertLess(len(row.samples), 15, "old values are forgotten")
        for ts in (50, 50.2, 53):                       # the clock was set back
            state.apply(at(ts, progress("t", 0, 50, {a: 41, b: 5})))
            self.assertTrue(all(0 <= s < 50 for s in row.speeds(ts).values()), row.speeds(ts))
        state.apply(at(53.2, progress("t", 0, 50, {a: 42, b: 5})))
        self.assertEqual(set(row.speeds(53.4)), {a}, "works again after the change")
        state.apply(at(53.5, done("t", {a: 45, b: 5})))
        self.assertEqual(row.speeds(53.5), {}, "finished")

    def test_speed_page(self):
        """G11.8: average speeds count MB and seconds, by the number of people who really sent something."""
        a, b = PEERS[:2]
        state = GuiState("Me")

        def finish(name, size, seconds, per_peer):
            mbps = size / 1e6 / seconds if seconds else 0.0
            state.apply(Event("transfer_started", dict(transfer_id=name, file_id=name, name=name, size=size, sources=[a, b])))
            state.apply(Event("transfer_done", dict(transfer_id=name, path=name, duration_s=seconds, verify_s=0.0,
                                                    throughput_MBps=mbps, verified=True, per_peer=per_peer, failures={})))

        finish("small", 10_000_000, 1.0, {a: 10})
        finish("big", 90_000_000, 3.0, {a: 90, b: 0})   # b was a source, but sent nothing
        finish("two", 100_000_000, 2.0, {a: 50, b: 50})
        finish("empty", 0, 0.5, {})
        finish("no time", 10, 0.0, {a: 1})
        self.assertEqual({n: round(s, 6) for n, s in state.average_speeds().items()}, {1: 25.0, 2: 50.0})
        self.assertEqual([(f.name, f.size, f.duration_s) for f in state.finished],
                         [("small", 10_000_000, 1.0), ("big", 90_000_000, 3.0), ("two", 100_000_000, 2.0)])


def distance(p, q, r, s) -> float:
    """Between the lines p-q and r-s; 0 if they cross."""
    def side(a, b, c):
        return (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])

    def to_line(a, b, c):
        length = math.dist(a, b) ** 2
        t = max(0, min(1, ((c[0] - a[0]) * (b[0] - a[0]) + (c[1] - a[1]) * (b[1] - a[1])) / length)) if length else 0
        return math.dist(c, (a[0] + t * (b[0] - a[0]), a[1] + t * (b[1] - a[1])))

    if side(p, q, r) * side(p, q, s) < 0 and side(r, s, p) * side(r, s, q) < 0:
        return 0.0
    return min(to_line(p, q, r), to_line(p, q, s), to_line(r, s, p), to_line(r, s, q))


def far_apart(s, t, need) -> bool:
    """One of the two lines is completely above, below, left or right of the other, with enough room."""
    return any(max(s[0][i], s[1][i]) + need < min(t[0][i], t[1][i]) or max(t[0][i], t[1][i]) + need < min(s[0][i], s[1][i])
               for i in (0, 1))


class TestCables(unittest.TestCase):

    def test_every_combination(self):
        """G11.9: for all 255 groups of senders among 8 people, cables never touch and connect the right places."""
        rng = random.Random(119)
        for scale in (1.0, 1.5):
            for scrolled in (0, -240, 180):             # the panel can be scrolled, the file stays where it is
                ports = {p: (172 + 60 * i + scrolled) * scale for i, p in enumerate(PEERS[:8])}
                for (left, right, height), n in itertools.product(((250, 416, 182), (226, 326, 136)), range(1, 9)):
                    # As in a wide window and in the smallest one.
                    space = Space(left * scale, right * scale, 134 * scale, min(38, height / max(1, n - 1)) * scale, scale)
                    for senders in itertools.combinations(ports, n):
                        speeds = {p: rng.choice((0, 0.1, 1, 50, 112)) for p in rng.sample(senders, n)}
                        self.check(space, ports, speeds, route(space, ports, speeds), f"seed 119, {scale=}, {scrolled=}")

    def check(self, space, ports, speeds, cables, what):
        what = f"{what}, senders {[int(p, 16) for p in speeds]}"
        self.assertEqual(set(cables), set(speeds), what)
        in_order = sorted(cables, key=ports.__getitem__)
        for i, sender in enumerate(in_order):
            points = cables[sender].points
            self.assertEqual(points[0], (space.left, ports[sender]), f"{what}: starts at the wrong port")
            self.assertEqual(points[-1], (space.right, space.first + i * space.gap), f"{what}: wrong socket")
            for (x0, _), (x1, _) in zip(points, points[1:]):
                self.assertGreaterEqual(x1, x0 - 1e-9, f"{what}: goes back")
            self.assertGreaterEqual(cables[sender].width, 1, f"{what}: can't be seen")
        by_speed = sorted(speeds, key=speeds.__getitem__)
        for slow, fast in zip(by_speed, by_speed[1:]):
            self.assertLessEqual(cables[slow].width, cables[fast].width, f"{what}: the faster one is thinner")
        for a, b in itertools.combinations(in_order, 2):
            need = cables[a].width / 2 + cables[b].width / 2 + BETWEEN / 2
            for s in zip(cables[a].points, cables[a].points[1:]):
                for t in zip(cables[b].points, cables[b].points[1:]):
                    if far_apart(s, t, need):           # saves most of the work
                        continue
                    self.assertGreaterEqual(distance(*s, *t), need, f"{what}: {int(a, 16)} and {int(b, 16)} touch")

    def test_moving_piece(self):
        """G11.9: a piece starts at the person, ends at the file, stays on the cable and never jumps."""
        ports = {p: 90.0 + 46 * i for i, p in enumerate(PEERS[:8])}
        ports[PEERS[8]] = 120.0 + 26 * 2                # exactly as high as its socket: a straight cable
        space = Space(250, 400, 120, 26)
        for senders in (PEERS[:8], [PEERS[0], PEERS[1], PEERS[8]], [PEERS[7]]):
            for sender, cable in route(space, ports, dict.fromkeys(senders, 1.0)).items():
                length = sum(math.dist(a, b) for a, b in zip(cable.points, cable.points[1:]))
                way = [cable.at(i / 500) for i in range(501)]
                self.assertEqual(way[0], (space.left, ports[sender]))
                self.assertAlmostEqual(math.dist(way[-1], cable.points[-1]), 0, places=6)
                for here, there in zip(way, way[1:]):
                    self.assertLessEqual(math.dist(here, there), length / 500 + 1e-6, "a jump")
                    off = min(distance(here, here, *part) for part in zip(cable.points, cable.points[1:]))
                    self.assertLess(off, 1e-6, "next to the cable")
                self.assertEqual((cable.at(-1), cable.at(2)), (cable.at(0), cable.at(1)), "too early and too late")

    def test_no_senders(self):
        """G11.9: without senders there are no cables."""
        self.assertEqual(route(Space(0, 100, 0, 10), {}, {}), {})


class TestConversations(unittest.TestCase):

    def test_random_events(self):
        """G11.10: after 5,000 random events, every message is in its conversation, and unread counts are exact."""
        rng, state = random.Random(1110), GuiState("Me")
        expected, unread, online = {None: []}, Counter(), set()     # what a slow and simple bookkeeping says
        waiting, status, acks = [], {}, 0
        for i in range(5000):
            what, peer = rng.random(), rng.choice(PEERS)
            if what < 0.05 and peer not in online:
                state.apply(joined(peer, peer))
                online.add(peer)
                expected[None].append(f"{peer} joined")
            elif what < 0.08 and peer in online:
                state.apply(left(peer, peer))
                online.discard(peer)
                expected[None].append(f"{peer} left")
            elif what < 0.60:                           # also a late one from somebody who has just left
                key = peer if rng.random() < 0.5 else None
                state.apply(message(peer, f"text {i}", private=key is not None))
                expected.setdefault(key, []).append(f"text {i}")
                unread[key] += key != state.current
            elif what < 0.70:
                state.open(rng.choice([None, *expected]))
                unread[state.current] = 0
            elif what < 0.90:                           # the user can switch before the answer comes
                key = state.current
                waiting.append((state.add_own(f"own {i}", key), f"m{i}"))
                expected.setdefault(key, []).append(f"own {i}")
            elif waiting:
                place, msg_id = waiting.pop(rng.randrange(len(waiting)))
                state.sent(place, msg_id)
                state.apply(acked(msg_id, peer, i))
                status[f"own {msg_id[1:]}"] = f"{i}.0 ms"
                acks += 1
            self.assertEqual({k: c.unread for k, c in state.conversations.items() if c.unread}, dict(+unread),
                             f"seed 1110, unread after event {i}")
        self.assertGreater(acks, 200)
        self.assertEqual({k: [line.text for line in c.lines] for k, c in state.conversations.items() if c.lines},
                         {k: texts[-MAX_CHAT_LINES:] for k, texts in expected.items() if texts}, "seed 1110")
        for conversation in state.conversations.values():
            for line in conversation.lines:
                if line.text in status:
                    self.assertTrue(line.status.endswith(status[line.text]), f"seed 1110: {line}")
                elif line.kind == "own":
                    self.assertEqual(line.status, "sending…", f"seed 1110: {line}")

    def test_forgotten_conversations(self):
        """G11.10: conversations of people who left are limited, and a late delivery never marks another message."""
        state = GuiState("Me")
        first, online = "f" * 32, "e" * 32
        state.apply(joined(online, "here"))
        state.apply(message(online, "keep", private=True))
        old = state.add_own("old", first)               # to somebody who then leaves for good
        for i in range(3 * MAX_CONVERSATIONS):
            state.apply(message(f"{i:032x}", "bye", private=True))
            self.assertLessEqual(len(state.conversations), MAX_CONVERSATIONS)
        self.assertNotIn(first, state.conversations)
        self.assertIn(("peer", first), state.take_changes(), "the window has to know")
        self.assertEqual(state.conversation(online).lines[0].text, "keep")
        new = state.add_own("new", first)               # the same person is back
        state.sent(old, "m1")
        state.apply(acked("m1", first, 1.0))
        self.assertEqual(state.line(new).status, "sending…")
        self.assertIsNone(state.line(old))
        self.assertIsNone(state.conversations[None].line(-1))

    def test_wire_colours(self):
        """G11.10: people get their colours in order; nobody online shares one, and from the ninth on it is grey."""
        state = GuiState("Me")
        for p in PEERS[:9]:
            state.apply(joined(p, p))
        self.assertEqual([state.wire(p) for p in PEERS[:9]], [*range(8), None])
        state.apply(left(PEERS[2], "x"))
        self.assertEqual([state.wire(p) for p in PEERS[:9]], [*range(8), None], "nobody changes colour")
        state.apply(joined(PEERS[9], "x"))
        self.assertEqual(state.wire(PEERS[9]), 2, "the free one")
        state.apply(joined(PEERS[2], "x"))
        self.assertIsNone(state.wire(PEERS[2]), "its colour is taken")
        state = GuiState("Me")
        for event in (joined(PEERS[0], "x"), joined(PEERS[1], "x"), left(PEERS[0], "x"), joined(PEERS[2], "x")):
            state.apply(event)
        self.assertEqual(state.wire(PEERS[2]), 2, "a new colour, as long as there is one: the old squares keep theirs")
        rng, state, online = random.Random(1111), GuiState("Me"), set()
        for i in range(3000):
            p = rng.choice(PEERS)
            before = {q: state.wire(q) for q in online}
            if p in online:
                state.apply(left(p, p))
                online.discard(p)
            else:
                had, taken = state.wire(p), set(before.values())
                state.apply(joined(p, p))
                online.add(p)
                if had is not None and had not in taken:
                    self.assertEqual(state.wire(p), had, f"seed 1111, event {i}: back, but in another colour")
            colours = [state.wire(q) for q in online if state.wire(q) is not None]
            self.assertEqual(len(colours), len(set(colours)), f"seed 1111, event {i}: a colour is used twice")
            for q in online & before.keys():
                self.assertEqual(state.wire(q), before[q], f"seed 1111, event {i}: a colour changed")


class TestTheme(unittest.TestCase):

    def test_contrast(self):
        """G11.14: every text can be read on its background: at least 4.5:1, in light and dark."""
        self.assertAlmostEqual(contrast("#000000", "#FFFFFF"), 21)
        self.assertAlmostEqual(contrast("#777777", "#FFFFFF"), 4.48, places=2)          # known values
        for name, t in THEMES.items():
            texts = {"panel": (t.panel_text, t.panel), "logo": (t.logo, t.panel), "label": (t.text, t.label),
                     "selected": (t.selected_text, t.selected), "you": (t.you_text, t.you),
                     "button": (t.button_text, t.button)}
            for ground in ("background", "soft"):
                for text in ("text", "dim", "error"):
                    texts[f"{text} on {ground}"] = getattr(t, text), getattr(t, ground)
            for i, wire in enumerate((*t.wires, t.other)):
                texts[f"wire {i}"] = wire.text, "#FFFFFF" if wire.striped else wire.colour
            for what, pair in texts.items():
                self.assertGreaterEqual(contrast(*pair), 4.5, f"{name}, {what}: {pair}")
            # Things that aren't text need 3:1 to be seen.
            for i, wire in enumerate(t.wires):
                self.assertGreaterEqual(contrast(wire.colour, t.background), 3, f"{name}, cable {i}")
            self.assertEqual((len(t.wires), len({(w.colour, w.striped) for w in t.wires})), (8, 8), name)


if __name__ == "__main__":
    unittest.main()
