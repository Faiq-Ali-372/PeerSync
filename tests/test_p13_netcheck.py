"""Gate G13, the parts that one computer can test. The rest needs several laptops (plan §10 P13)."""

import contextlib
import io
import re
import socket
import threading
import time
import unittest
from unittest import mock

from bench import netcheck
from bench.netcheck import NetCheck
from peersync import app
from tests.helpers import ThreadLeakCheck, free_port, wait_until

HOST = "127.0.0.1"


class TestNetCheck(unittest.TestCase):

    def setUp(self):
        check = ThreadLeakCheck()
        check.__enter__()
        self.addCleanup(check.__exit__, None, None, None)
        for name, value in (("TRY_S", 0.5), ("PAUSE_S", 0.05)):
            patch = mock.patch.object(netcheck, name, value)
            patch.start()
            self.addCleanup(patch.stop)

    def start(self, check: NetCheck, peers, timeout=5.0):
        """Run it in a thread, as if on another laptop. Returns a function that waits for its result."""
        result = []
        thread = threading.Thread(target=lambda: result.append(check.run(peers, timeout)))
        thread.start()
        self.addCleanup(thread.join, 10)

        def wait():
            thread.join(10)
            return result[0]
        return wait

    def test_three_laptops(self):
        """G13.1: three laptops started one after the other: every pair works in both directions."""
        checks = [NetCheck(HOST, 0) for _ in range(3)]
        everyone = [(HOST, c.port) for c in checks]
        results = []
        for i, check in enumerate(checks):
            results.append(self.start(check, [a for a in everyone if a != everyone[i]]))
            wait_until(lambda: check.port, 1, "started")
        self.assertEqual([wait() for wait in results], [True] * 3)
        for i, check in enumerate(checks):
            others = set(everyone) - {everyone[i]}
            self.assertEqual((check.reached, check.called_by), (others, others))
            self.assertEqual(check._listener.fileno(), -1, "the port must be free for PeerSync afterwards")

    def test_one_direction_is_not_enough(self):
        """G13.1: if calls get out but none come in, or the other way round, the check fails and says which."""
        a, b = NetCheck(HOST, 0), NetCheck(HOST, 0)
        b._call = lambda peer: None                     # b's calls are blocked
        with_b, with_a = self.start(a, [(HOST, b.port)], 1), self.start(b, [(HOST, a.port)], 1)
        self.assertEqual((with_b(), with_a()), (False, False))
        self.assertEqual((a.reached, a.called_by), ({(HOST, b.port)}, set()))
        self.assertEqual((b.reached, b.called_by), (set(), {(HOST, a.port)}))

    def test_other_programs(self):
        """G13.1: another program on the port, a silent caller and a stranger don't count and don't stop the check."""
        def answer_wrong():
            with contextlib.suppress(OSError):
                while True:
                    sock, _ = server.accept()
                    with sock:
                        sock.recv(100)
                        sock.sendall(b"HTTP/1.1 400 Bad Request\n")

        server = socket.create_server((HOST, 0))
        thread = threading.Thread(target=answer_wrong)
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.close)
        stranger = server.getsockname()
        a, b = NetCheck(HOST, 0), NetCheck(HOST, 0)
        with socket.create_connection((HOST, a.port), 2), socket.create_connection((HOST, a.port), 2) as rude:
            rude.sendall(b"x" * len(netcheck.GREETING) + b"123\n")      # the first one says nothing at all
            results = [self.start(a, [(HOST, b.port), stranger], 3), self.start(b, [(HOST, a.port)], 5)]
            self.assertEqual([wait() for wait in results], [False, True])
        self.assertEqual((a.reached, a.called_by), ({(HOST, b.port)},) * 2)
        self.assertIn("another program", a.problems[stranger])

    def test_late_start(self):
        """G13.1: the laptops can be started one after the other; nobody there yet is no failure."""
        netcheck.TRY_S = 3                              # Windows needs 2 s to say that nobody is there
        port = free_port()
        a = NetCheck(HOST, 0)
        result = self.start(a, [(HOST, port)], 9)
        wait_until(lambda: a.problems, 5, "the first call to fail")
        self.assertIn("isn't running", a.problems[HOST, port])
        b = NetCheck(HOST, port)
        self.assertEqual((self.start(b, [(HOST, a.port)])(), result()), (True, True))

    def test_program(self):
        """G13.1: the same command on every laptop: the own address is skipped, the result and exit code are right."""
        def run(*argv, mine=("10.0.0.1",)):
            out = io.StringIO()
            with contextlib.redirect_stdout(out), mock.patch.object(netcheck, "own_addresses", lambda: list(mine)):
                code = netcheck.main([*argv, "--host", HOST])
            return code, out.getvalue()

        other, port = NetCheck(HOST, 0), free_port()
        result = self.start(other, [(HOST, port)])
        code, out = run("10.0.0.1", "10.0.0.1:%d" % port, f"{HOST}:{other.port}", f"{HOST}:{other.port}", "--port", str(port))
        self.assertTrue(result())
        self.assertEqual((code, out.count("ok"), out.count(f"{HOST}:{other.port}")), (0, 2, 1), out)
        self.assertTrue(out.endswith("RESULT: PASS\n"), out)
        code, out = run(f"{HOST}:{free_port()}", "--port", str(port), "--wait", "0.3")
        self.assertEqual((code, len(re.findall("FAILED", out))), (1, 2), out)
        self.assertTrue(out.endswith("RESULT: FAIL\n"), out)
        self.assertEqual(run()[0], 2)
        with socket.create_server((HOST, 0)) as busy:
            code, out = run(f"{HOST}:{port}", "--port", str(busy.getsockname()[1]))
            self.assertEqual(code, 1)
            self.assertIn("Close PeerSync", out)

    def test_own_addresses(self):
        """G13.1: the address that others can reach comes first, before the networks of virtual machines."""
        real, virtual = "192.168.1.5", "172.31.176.1"
        for name, route, names, expected in (
                ("virtual machine", real, [virtual, real, "127.0.0.1"], [real, virtual]),
                ("not in the list of names", real, [virtual], [real, virtual]),
                ("no route", OSError(), [real, "127.0.0.1"], [real]),
                ("name unknown", real, OSError(), [real]),
                ("no network", OSError(), OSError(), []),
                ("only this computer", "127.0.0.1", ["127.0.0.1"], []),
                ("no address yet", "0.0.0.0", ["0.0.0.0", real], [real])):
            with self.subTest(name), mock.patch.object(app.socket, "socket") as fake, \
                    mock.patch.object(app.socket, "gethostbyname_ex") as lookup:
                sock = fake.return_value.__enter__.return_value
                fake.return_value.__exit__.return_value = False
                if isinstance(route, OSError):
                    sock.connect.side_effect = route
                sock.getsockname.return_value = (route, 50000)
                lookup.side_effect = [names if isinstance(names, OSError) else ("pc", [], names)]
                self.assertEqual(app.own_addresses(), expected)
                self.assertEqual((sock.send.called, sock.sendto.called), (False, False), "it must send nothing")

    def test_time_limit(self):
        """G13.1: a laptop that never answers ends the check when the time is up, and not later."""
        check, t0 = NetCheck(HOST, 0), time.monotonic()
        self.assertFalse(check.run([("192.0.2.1", 50500)], 0.5))        # an address that belongs to nobody
        self.assertLess(time.monotonic() - t0, 3)


if __name__ == "__main__":
    unittest.main()
