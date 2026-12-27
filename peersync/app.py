"""build_node(): creates a Node and plugs the features into it (plan §5).

Every program and test creates nodes here. Adding a feature means adding one
`node.attach(...)` line; `node.py` doesn't change.
"""

import contextlib
import ctypes

from peersync.chunk_server import ChunkServer
from peersync.config import Settings
from peersync.discovery import Discovery
from peersync.downloader import DownloadManager
from peersync.file_store import FileStore
from peersync.heartbeat import Heartbeat
from peersync.messaging import Messaging
from peersync.node import Node
from peersync.test_hooks import TestHooks


def build_node(name: str, port: int, data_dir: str, host: str = "0.0.0.0",
               upload_limit_bps: float | None = None, settings: Settings = Settings(),
               test_hooks: TestHooks | None = None) -> Node:
    """Same arguments as Node. The returned node is not started yet."""
    node = Node(name, port, data_dir, host=host, upload_limit_bps=upload_limit_bps,
                settings=settings, test_hooks=test_hooks)
    node.attach("discovery", Discovery(node))
    node.attach("heartbeat", Heartbeat(node))
    node.attach("messaging", Messaging(node))
    files = FileStore(node)
    node.attach("files", files)
    node.attach("chunk_server", ChunkServer(node, files))
    node.attach("downloads", DownloadManager(node, files))
    return node


def set_full_speed(on: bool) -> None:
    """Forbid Windows to slow this program down, or let it decide again.

    On battery, Windows 11 runs programs in the background on less than half the speed and
    interrupts them often ("efficiency mode"). Other systems don't have this call, and go on as before.
    The window uses this while there is work, and the benchmark while it measures.
    """
    process_power_throttling, execution_speed = 4, 1        # names and numbers from the Windows API
    # Version, which settings we decide ourselves, and their value: 0 = don't slow down.
    state = (ctypes.c_ulong * 3)(1, execution_speed if on else 0, 0)
    with contextlib.suppress(AttributeError, OSError):          # not Windows, or an old one
        this_process = ctypes.c_void_p(-1)
        ctypes.WinDLL("kernel32").SetProcessInformation(this_process, process_power_throttling, state,
                                                        ctypes.sizeof(state))
