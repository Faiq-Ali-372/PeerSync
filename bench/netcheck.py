"""Can the laptops reach each other? Run this before the demo (gate G13.1).

Start the same command on every laptop, with the addresses of all of them:

    py -m bench.netcheck                              shows this computer's address
    py -m bench.netcheck 192.168.1.5 192.168.1.6 192.168.1.7

Every laptop calls all others and waits for their calls. Both directions are needed: a firewall
often lets a computer call out, but blocks calls from outside. It uses the port of PeerSync, so
what works here works there too. Close PeerSync first.
"""

import argparse
import contextlib
import os
import socket
import sys
import threading
import time

from peersync.config import DEFAULT_PORT

GREETING = b"PeerSync netcheck "            # followed by the caller's own port and a line break
ANSWER = b"PeerSync netcheck ok\n"
TRY_S = 3                                   # for one call
PAUSE_S = 0.5                               # before calling again
WAIT_S = 120                                # time to start the program on all laptops
MAX_LINE = 64

Address = tuple[str, int]


class NetCheck:

    def __init__(self, host: str, port: int):
        self.lock = threading.Lock()        # protects the three tables
        self.reached: set[Address] = set()              # they answered our call
        self.called_by: set[Address] = set()            # their call came in, and they got our answer
        self.problems: dict[Address, str] = {}          # why our last call failed
        self._stopping = threading.Event()
        self._listener = socket.socket()
        try:
            if os.name == "nt":             # or a second program could share the port unnoticed
                self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            self._listener.bind((host, port))
            self._listener.listen()
            self._listener.settimeout(PAUSE_S)          # so the thread notices the end
        except OSError:
            self._listener.close()
            raise
        self.port = self._listener.getsockname()[1]

    def run(self, peers: list[Address], timeout: float) -> bool:
        """Test all peers at the same time, until both directions work with everyone or time is up."""
        threads = [threading.Thread(target=self._answer_calls, name="netcheck-listen", daemon=True)]
        threads += [threading.Thread(target=self._call, args=(peer,), name=f"netcheck-{peer[0]}", daemon=True)
                    for peer in peers]
        end = time.monotonic() + timeout
        for thread in threads:
            thread.start()
        try:
            while not self.all_ok(peers) and time.monotonic() < end:
                self._stopping.wait(PAUSE_S)
            return self.all_ok(peers)
        finally:
            self._stopping.set()
            for thread in threads:
                thread.join(2 * TRY_S)
            self._listener.close()

    def all_ok(self, peers: list[Address]) -> bool:
        with self.lock:
            return self.reached >= set(peers) and self.called_by >= set(peers)

    def _call(self, peer: Address) -> None:
        while not self._stopping.is_set():
            try:
                with socket.create_connection(peer, TRY_S) as sock:
                    sock.sendall(GREETING + b"%d\n" % self.port)
                    if _read_line(sock) != ANSWER:
                        raise OSError("another program answered. Is PeerSync still running there?")
            except TimeoutError:
                problem = "no answer. Its firewall or the Wi-Fi blocks it, or the address is wrong"
            except ConnectionRefusedError:
                problem = "the computer is there, but netcheck isn't running on it"
            except OSError as e:
                problem = str(e)
            else:
                with self.lock:
                    self.reached.add(peer)
                return
            with self.lock:
                self.problems[peer] = problem
            self._stopping.wait(PAUSE_S)

    def _answer_calls(self) -> None:
        while not self._stopping.is_set():
            try:
                sock, (host, _) = self._listener.accept()
            except OSError:                 # nobody called, or the caller was gone at once
                continue
            # One caller after the other. A silent one can delay the others by TRY_S, but not stop them.
            with sock, contextlib.suppress(OSError, ValueError):
                sock.settimeout(TRY_S)
                line = _read_line(sock)
                if not line.startswith(GREETING):
                    continue
                port = int(line[len(GREETING):])
                sock.sendall(ANSWER)
                with self.lock:
                    self.called_by.add((host, port))


def _read_line(sock: socket.socket) -> bytes:
    line = b""
    while not line.endswith(b"\n") and len(line) < MAX_LINE:
        data = sock.recv(MAX_LINE)
        if not data:
            break
        line += data
    return line


def own_addresses() -> list[str]:
    """This computer's addresses in the local network."""
    with contextlib.suppress(OSError):
        return [a for a in socket.gethostbyname_ex(socket.gethostname())[2] if not a.startswith("127.")]
    return []


def address(text: str) -> Address:
    host, colon, port = text.partition(":")
    try:
        return socket.gethostbyname(host), int(port) if colon else 0           # 0: the same port as here
    except (OSError, ValueError):
        raise argparse.ArgumentTypeError(f"{text!r} is not an address like 192.168.1.5") from None


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="bench.netcheck", description="Test the network between all laptops, both ways.")
    p.add_argument("peers", nargs="*", type=address, metavar="ADDRESS", help="all laptops; this one may be in the list")
    p.add_argument("--host", default="0.0.0.0", help="network address to listen on (default: all)")
    p.add_argument("--port", type=int, default=DEFAULT_PORT, help="default %(default)s, as in PeerSync; use the same on all laptops")
    p.add_argument("--wait", type=float, default=WAIT_S, help="seconds until it gives up (default %(default)s)")
    args = p.parse_args(argv)
    mine = own_addresses()
    print("this computer:", ", ".join(mine) or "no address found. Is it connected to the network?")
    peers = [(host, port or args.port) for host, port in args.peers]
    peers = [peer for peer in dict.fromkeys(peers) if not (peer[0] in mine and peer[1] == args.port)]
    if not peers:
        print("now start it again on every laptop, with the addresses of all of them")
        return 2
    try:
        check = NetCheck(args.host, args.port)
    except OSError as e:
        print(f"can't listen on port {args.port}: {e.strerror}. Close PeerSync and try again")
        return 1
    print(f"waiting up to {args.wait:g} s for {len(peers)} other computers...", flush=True)
    try:
        ok = check.run(peers, args.wait)
    except KeyboardInterrupt:
        print("stopped")
        return 1
    for peer in peers:
        out = "ok" if peer in check.reached else f"FAILED: {check.problems.get(peer, 'no answer yet')}"
        came = "ok" if peer in check.called_by else "FAILED: no call came in. Allow Python in the firewall of this computer"
        print(f"{peer[0]}:{peer[1]}\n  from here to there: {out}\n  from there to here: {came}")
    print("RESULT: PASS" if ok else "RESULT: FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
