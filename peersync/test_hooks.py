"""TestHooks: fault injection for tests (plan §11).

Every field is off by default and a normal node gets `test_hooks=None`, so these
faults can never happen in real use. Each hook is read by the module named here.
"""

import threading
from dataclasses import dataclass, field


@dataclass
class TestHooks:
    # heartbeat
    pause_pong: bool = False                            # stop answering PING, keep the socket open
    # chunk_server
    delay_per_chunk_s: float = 0.0                      # wait before sending each chunk
    corrupt_chunk_indices: frozenset[int] = frozenset() # flip a byte in these chunks
    corrupt_probability: float = 0.0                    # corrupt this fraction of chunks
    seed: int = 0                                       # makes corrupt_probability reproducible
    wrong_index: bool = False                           # label chunks with the wrong index
    wrong_length: int = 0                               # bytes added to (+) or cut from (-) each chunk
    drop_connection_after_n_chunks: int | None = None
    freeze_after_n_chunks: int | None = None            # stop replying until `unfreeze` is set
    unfreeze: threading.Event = field(default_factory=threading.Event)
