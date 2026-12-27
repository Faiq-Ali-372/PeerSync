"""Events sent from the core and features to the UI (plan §6).

The UI reads them from `node.events`, a thread-safe queue. This is the only way
the network side reaches the UI, so Tkinter is never touched from another thread.
"""

import time
from dataclasses import dataclass, field

PEER_JOINED = "peer_joined"
PEER_LEFT = "peer_left"
PEER_STATUS = "peer_status"
MESSAGE = "message"
MESSAGE_ACKED = "message_acked"
FILE_AVAILABLE = "file_available"
TRANSFER_STARTED = "transfer_started"
TRANSFER_PROGRESS = "transfer_progress"
TRANSFER_PEER_FAILED = "transfer_peer_failed"
TRANSFER_WAITING = "transfer_waiting"
TRANSFER_DONE = "transfer_done"
TRANSFER_FAILED = "transfer_failed"
LOG = "log"

ALL_KINDS = frozenset({
    PEER_JOINED, PEER_LEFT, PEER_STATUS, MESSAGE, MESSAGE_ACKED, FILE_AVAILABLE,
    TRANSFER_STARTED, TRANSFER_PROGRESS, TRANSFER_PEER_FAILED, TRANSFER_WAITING,
    TRANSFER_DONE, TRANSFER_FAILED, LOG,
})


@dataclass
class Event:
    kind: str
    data: dict
    ts: float = field(default_factory=time.time)

    def __post_init__(self) -> None:
        if self.kind not in ALL_KINDS:
            raise ValueError(f"unknown event kind: {self.kind!r}")
