"""TokenBucket: limits how fast a node uploads (plan §10, P9).

The bucket fills with tokens at a steady rate, one per byte, up to `burst_bytes`. Sending
costs one token per byte. When there are too few, the sender waits.

All rates are in bytes per second, and 1 MB is 1,000,000 bytes, as in the measured throughput.
"""

import math
import re
import threading
import time

_RATE_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)(KB|MB)")
_UNITS = {"KB": 1000, "MB": 1000 * 1000}


class TokenBucket:
    """A limit shared by all threads that call consume(): a total, not a limit for each."""

    def __init__(self, rate_bps: float | None, burst_bytes: float, stopping: threading.Event | None = None):
        """rate_bps=None means unlimited. Setting `stopping` ends every wait at once."""
        if rate_bps is not None and not (math.isfinite(rate_bps) and rate_bps > 0):
            raise ValueError(f"the rate must be more than 0, got {rate_bps}")
        if not (math.isfinite(burst_bytes) and burst_bytes > 0):
            raise ValueError(f"the burst must be more than 0, got {burst_bytes}")
        self.rate = rate_bps
        self.burst = burst_bytes
        self.lock = threading.Lock()        # protects the two fields below
        self._tokens = float(burst_bytes)   # below 0: already promised to threads that are waiting
        self._updated = time.monotonic()
        self._stopping = stopping or threading.Event()

    def consume(self, n: int) -> None:
        """Take n tokens, and wait until they are really there. n may be larger than the burst.

        The tokens are taken first and waited for afterwards, without the lock. So threads are
        served in the order in which they came, and one that waits never blocks the others from
        asking. If the system wakes us late, the bucket fills meanwhile, so the average stays right.
        """
        if n < 0:
            raise ValueError(f"can't consume {n} bytes")
        if self.rate is None:
            return
        with self.lock:
            now = time.monotonic()
            self._tokens = min(self.burst, self._tokens + (now - self._updated) * self.rate)
            self._updated = now
            self._tokens -= n
            wait_s = -self._tokens / self.rate
        if wait_s > 0:
            self._stopping.wait(wait_s)


def parse_rate(text: str) -> float:
    """"500KB" or "1.5MB" (per second) as bytes per second. Raises ValueError for anything else.

    The unit must be written exactly like that: "Mb" usually means megabits, which is 8 times less.
    """
    match = _RATE_RE.fullmatch(text)
    rate = float(match[1]) * _UNITS[match[2]] if match else 0.0
    if not (math.isfinite(rate) and rate > 0):
        raise ValueError(f"invalid rate {text!r:.50}: use a number above 0 with KB or MB, for example 500KB or 1.5MB")
    return rate
