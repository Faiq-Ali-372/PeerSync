# PeerSync: Development Plan

This is the group's agreed plan for building PeerSync: the system architecture, the protocol every node uses, who owns which files, and the build phases in order. Read it before starting a task.

**Rule zero: contract first.** If a change affects another member's code, update this document and agree on it *before* writing the code. Such changes include the protocol (§4), the Node API (§5), events (§6), shared data structures (§7), config values (§8), the gate tests (§10) and the CSV format (§12).

**Rule one: gate before moving on.** Every phase ends with a gate: a set of hard tests (§10), plus every earlier phase's tests, run repeatedly (§11). The next phase starts only when the gate is green and recorded in the gate log.

| | |
|---|---|
| Project | PeerSync: decentralized LAN messaging and parallel multi-source file sharing |
| Course | Parallel and Distributed Computing Lab |
| Proposal | `PeerSync_PDC_Project_Proposal_Revised.docx` (this is the version to follow) |
| Instructor's conditions | Parallel work: multi-threaded, chunked download from several peers. Measure throughput against number of peers and against file size. |
| Language | Python 3.10+ (developed on 3.15). Standard library only, except `matplotlib` for charts. |
| Status | **Gates G1–G10 are ✅**, audited 2026-12-26. P0 still needs teammates' installs. **G12 is ✅.** All automatic tests of G11 pass. **Open: G11.6**, the checklist that a person has to do. **P13 is in progress**: the network check and the benchmark for several laptops are written and tested on one PC. G13 itself needs the laptops. **P11b (the new window) is built** and its automatic tests passed 5 of 5; later the same day G11.2 and G11.13 failed on battery power, and G11.2 once on mains power (gate log). G11.6 is missing. **Added 2026-12-28:** a download waits for lost sources and goes on; a second window has its own folder. |

---

## Contents

1. [Scope](#1-scope)
2. [Ground rules for avoiding conflicts](#2-ground-rules-for-avoiding-conflicts)
3. [Architecture](#3-architecture)
4. [Protocol specification](#4-protocol-specification)
5. [Node API](#5-node-api)
6. [Events (core → UI)](#6-events-core--ui)
7. [Shared data structures, threads and locks](#7-shared-data-structures-threads-and-locks)
8. [Configuration and command line](#8-configuration-and-command-line)
9. [Repository layout and file ownership](#9-repository-layout-and-file-ownership)
10. [Development phases](#10-development-phases)
11. [Testing strategy and phase gates](#11-testing-strategy-and-phase-gates)
12. [Benchmark plan and CSV format](#12-benchmark-plan-and-csv-format)
13. [Git workflow](#13-git-workflow)
14. [Risks](#14-risks)
15. [Decision log and open questions](#15-decision-log-and-open-questions)

---

## 1. Scope

### Must have (in the proposal)
- Start a node and connect to a known peer by IP:port
- Peer discovery through exchanging peer lists; a visible list of reachable peers
- Broadcast and private text messages
- Publish a file. Its ID is a SHA-256 hash derived from its content (§4), so any peer holding a complete copy can serve it.
- **Parallel multi-source download:** chunks fetched from several peers at once, one worker thread per source, a shared chunk queue (dynamic load balancing)
- A SHA-256 check for each chunk and for the whole file; a failed chunk is fetched again from another peer
- Recovery when a source leaves in the middle of a download. If all of them are lost, the download waits for them and then goes on (as long as the program stays open)
- Messaging and transfers run at the same time; the UI never freezes
- An upload rate limit for each peer (needed for the experiments)
- A peer automatically serves a file after downloading it completely
- Terminal UI and Tkinter GUI
- Benchmarks (CSV) and charts (Matplotlib)

### Out of scope (do not build)
- Internet-scale discovery, NAT traversal, cloud sync, distributed consensus
- Serving partially downloaded files (BitTorrent-style partial sharing)
- Encryption or authentication. Document the lack of them as limitations.

---

## 2. Ground rules for avoiding conflicts

1. **Each file has one owner** (§9). Only the owner edits it. Others open an issue or ask in the group chat.
2. **Shared contracts live in this document:** the protocol, Node API, events, data structures, config and CSV format. To change one, update this document in its own small PR first, get one teammate to approve, then change the code.
3. **Features plug in; they don't edit the core.** `node.py` never grows `if msg_type == ...` branches for features. Each feature module registers its own handlers with `node.register_handler(msg_type, fn)` (§5). That way messaging, discovery and file code never touch the same lines.
4. **UI code never touches sockets.** The UI calls the Node API and reads the event queue, nothing else.
5. **Network code never touches Tkinter.** The core puts `Event`s on a queue, and the GUI polls it with `root.after()`. Tkinter is not thread-safe.
6. **All tunable numbers live in `config.py`.** Don't write magic numbers in other modules.
7. **Run the whole suite after every feature**, not only at the end of a phase (§11, "When to run what"). A feature that breaks an earlier test isn't finished.
8. **One branch per phase or task**, merged by pull request (§13). Never push straight to `main`.
9. **No phase starts until the previous phase's gate passes** (§11). A gate means that phase's tests *and every earlier phase's tests*, run repeatedly, all passing. The gate tests in §10 are a minimum and part of the contract. Nobody weakens, skips or deletes one without group agreement recorded in this document.

---

## 3. Architecture

### Layers (dependencies point downward only)

```
┌────────────────────────────────────────────────────────────┐
│  UI layer          ui/   main.py   bench/                  │   calls Node API, reads events
├────────────────────────────────────────────────────────────┤
│  Assembly layer    app.py                                   │   build_node(): Node + features
├────────────────────────────────────────────────────────────┤
│  Feature layer     discovery  heartbeat  messaging         │   register handlers on Node
│                    file_store  chunk_server  downloader     │
│                    rate_limit  manifest                     │
├────────────────────────────────────────────────────────────┤
│  Core layer        node.py   connection.py   events.py      │   listener, peer table, dispatch
├────────────────────────────────────────────────────────────┤
│  Wire layer        protocol.py                              │   framing and message types
├────────────────────────────────────────────────────────────┤
│  Python stdlib     socket  threading  hashlib  queue  json  │
└────────────────────────────────────────────────────────────┘
```

A module may import only from its own layer or layers below it, never from a layer above. `config.py` and `test_hooks.py` hold plain data used everywhere, so they count as wire layer.

### Network topology: full mesh
Every node keeps **one control connection** to every other known node. Broadcast means "send to every control connection". Nodes don't forward messages, so no routing is needed. Every message still carries a `msg_id`, and receivers drop IDs they have already seen.

### Two kinds of TCP connection
| Kind | Opened by | Lifetime | Carries |
|---|---|---|---|
| **control** | either node | while both are up | HELLO, PEER_LIST, PING/PONG, chat, ACK, FILE_ANNOUNCE, WHO_HAS/HAVE, BYE |
| **data** | the downloader, one for each source peer in each download | one download | MANIFEST_REQUEST/MANIFEST, CHUNK_REQUEST/CHUNK_DATA/CHUNK_ERROR |

Both kinds connect to the same listening port. The first frame is always `HELLO` with `"kind": "control"` or `"kind": "data"`. The node's listener passes data connections to `chunk_server.handle_data_connection(sock, hello)` and never adds them to the peer table.

**Why separate data connections:** a 500 MB transfer on the control connection would block every chat message and PING behind it. With separate connections, chat stays responsive (Objective 07), and each source gets its own parallel stream (Objective 05).

### How a parallel download runs (overview)
```
Downloader D                                         Sources S1, S2, S3
─────────────                                        ──────────────────
1. WHO_HAS(file_id)  ──── control, to all peers ──▶
                     ◀──── HAVE(file_id) ─────────── S1, S2, S3
2. open data conn to S1 ── MANIFEST_REQUEST ──────▶ S1
                     ◀──── MANIFEST ──────────────── S1
   check: hash of the manifest == file_id, else ask another source
3. create empty file of full size; ChunkQueue ← [0 … N-1]
4. start one worker thread per source:
     worker(Si): loop { take indexes and send CHUNK_REQUEST(idx) until
                          REQUESTS_IN_FLIGHT (2) are on their way ──▶ Si
                        ◀── CHUNK_DATA(oldest idx)+bytes ──────────── Si
                        verify sha256 == manifest.chunk_hashes[idx]
                        write at offset idx*chunk_size }
     on failure: put idx back in the queue; after repeated failures, stop using Si
     a worker with nothing to take waits: another worker may still give a chunk back
5. all chunks done → whole-file SHA-256 == manifest.file_sha256 → register as shared (auto-serve)
```

---

## 4. Protocol specification

Implemented in `peersync/protocol.py`. **This section is the contract.**

### Frame format
```
| header_len: uint32 BE | payload_len: uint32 BE | header: UTF-8 JSON | payload: raw bytes |
```
- `header_len` must be between 1 and 1 MiB. `payload_len` must be between 0 and 64 MiB. Anything else → `ProtocolError` → close the connection.
- The header is a JSON object with a string `type`. `make_msg()` always adds `msg_id` (a uuid4 hex string) and `ts` (sender's `time.time()`).
- **`ts` is for display only.** Lab computers' clocks are not synchronized, so never subtract timestamps from different machines. Measure delay as **round-trip time (RTT)** using `ACK`.
- When several threads send on one connection, they must share that connection's `send_lock`.

### Message types

Fields listed are *in addition to* `type`, `msg_id` and `ts`.

#### Connection and discovery (owner: Member A)
| Type | Conn | Fields | Meaning / reply |
|---|---|---|---|
| `HELLO` | both | `node_id`, `name` (1 to 255 characters), `listen_port`, `kind` (`"control"`/`"data"`), `version` (=1) | First frame on every connection. A control HELLO is answered with HELLO, then PEER_LIST. |
| `PEER_LIST` | control | `peers`: `[{node_id, name, host, port}]` | Known peers. **Both sides** send it when they connect, so two separate groups merge. The receiver connects to any it isn't connected to, using at most `MAX_PEERS` entries. |
| `PING` | control | none | Liveness check. Reply: `PONG`. |
| `PONG` | control | `reply_to` (the PING's msg_id) | |
| `BYE` | control | none | Clean disconnect. The receiver removes the peer straight away. |

#### Messaging (owner: Member A)
| Type | Conn | Fields | Meaning / reply |
|---|---|---|---|
| `BROADCAST` | control | `from_id`, `from_name`, `text` | Sent to every peer. Reply: `ACK`. |
| `PRIVATE` | control | `from_id`, `from_name`, `to_id`, `text` | Sent to one peer. Reply: `ACK`. |
| `ACK` | control | `reply_to` | The sender computes RTT = now − send time of `reply_to`. |

#### Files and parallel download (owner: Member B)
| Type | Conn | Fields | Meaning / reply |
|---|---|---|---|
| `FILE_ANNOUNCE` | control | `file_id`, `name`, `size` | Sent to all peers when a file is shared (or auto-shared after download), and to each peer that joins later |
| `WHO_HAS` | control | `file_id` | Asks every peer. Holders reply `HAVE`. |
| `HAVE` | control | `file_id`, `name`, `size` | "I can serve this file" |
| `MANIFEST_REQUEST` | data | `file_id` | Reply: `MANIFEST`, or `ERROR` if the file is unknown |
| `MANIFEST` | data | `file_id`, `name`, `size`, `chunk_size`, `file_sha256`, `chunk_hashes` (list of hex strings) | The downloader checks it against `file_id` (see Rules) before using it |
| `CHUNK_REQUEST` | data | `file_id`, `index` | Reply: `CHUNK_DATA` or `CHUNK_ERROR` |
| `CHUNK_DATA` | data | `file_id`, `index`; **payload = chunk bytes** | The last chunk may be shorter than the others |
| `CHUNK_ERROR` | data | `file_id`, `index`, `reason` | The downloader puts the chunk back in the queue |
| `ERROR` | both | `reason`, optional `reply_to` | Generic failure |

### Rules
- A node replies to `HELLO` only after checking `version == 1`. Otherwise it sends `ERROR` and closes the connection.
- **Duplicate control connections:** if A and B connect to each other at the same time, keep the connection *opened by the node with the smaller `node_id`* and close the other.
- **Reconnecting:** a peer that is lost without a `BYE` is dialled again `RECONNECT_TRIES` times, after `RECONNECT_WAIT_S` and then twice as long each time. Both sides do this; the duplicate rule above sorts out the result. A node that refuses a new connection because it still has an old one sends a `PING` on the old one: if that one is dead, this shows it.
- **Peer address:** the host comes from the socket (`getpeername()[0]`) and the port from `HELLO.listen_port`. A connection's source port is random, so never use it as an address.
- **Unknown message types** are logged and ignored, not treated as errors. That way a newer node doesn't crash an older one.
- **Chunk bytes travel only in the payload**, never as base64 inside JSON.
- **File ID** ([ADR 0008](docs/adr/0008-file-id-protects-the-chunk-list.md)): `file_id` = SHA-256 hex of the UTF-8 text `json.dumps({"size", "chunk_size", "file_sha256", "chunk_hashes"}, sort_keys=True, separators=(",", ":"))`. The name is left out. A manifest whose recomputed ID differs from the requested `file_id` is thrown away, that source is dropped, and the manifest is requested from another source.

---

## 5. Node API

Owner: Member A. The UI, benchmarks and feature modules use **only** these methods. Stub them in Phase 2 so the other members can start coding against them.

```python
class Node:
    def __init__(self, name: str, port: int, data_dir: str,
                 host: str = "0.0.0.0", upload_limit_bps: float | None = None,
                 settings: Settings = Settings(),        # §8; tests pass fast timings
                 test_hooks: TestHooks | None = None): ...  # §11 fault injection; None in normal runs

    # lifecycle
    def start(self) -> None                      # start listener, heartbeat; load shared files
    def stop(self) -> None                       # send BYE, close everything, join threads
    def connect(self, host: str, port: int) -> None   # bootstrap to a known peer

    # identity and peers
    node_id: str                                 # uuid4 hex, created at start
    name: str
    def peers(self) -> list[PeerInfo]            # snapshot copy, safe to read from the UI

    # messaging (Phase 4)
    def send_broadcast(self, text: str) -> str               # returns msg_id
    def send_private(self, node_id: str, text: str) -> str   # returns msg_id

    # files (Phases 5–8, implemented by Member B's modules, exposed here)
    def share_file(self, path: str) -> str                   # returns file_id
    def shared_files(self) -> list[SharedFile]
    def remote_files(self) -> list[RemoteFile]               # files peers have announced
    def download(self, file_id: str) -> str                  # returns transfer_id; non-blocking
    def transfers(self) -> list[TransferStatus]

    # events for the UI
    events: queue.Queue[Event]

    # extension points for feature modules
    def attach(self, role: str, feature) -> None   # role: "discovery", "heartbeat", "messaging",
                                                   # "files", "chunk_server", "downloads"
    def register_handler(self, msg_type: str, fn: Callable[[Connection, dict, bytes], None]) -> None
    def send_to(self, node_id: str, msg: dict, payload: bytes = b"") -> None
    def broadcast(self, msg: dict, wait: bool = True) -> None   # send to every control connection;
                                                   # wait=False skips busy connections (used by PING)
    def check_reachable(self, timeout_s: float) -> float   # used by heartbeat: marks silent peers, returns
                                                   # the seconds until the next one could time out
    def has_left(self, node_id: str) -> bool               # said BYE; discovery won't dial it again
    def on_join(self, fn: Callable[[str], None]) -> None   # call fn(node_id) after each peer joins
    def on_leave(self, fn: Callable[[PeerInfo, str], None]) -> None   # call fn(peer, reason) after each peer leaves
    def reply(self, conn: Connection, msg: dict) -> None   # answer from a handler; never blocks, never loses it
    def data_connection(self, node_id: str)                # context manager: a socket to this peer, after a data
                                                   # HELLO; stop() closes it
    def spawn(self, target, name: str, *args) -> Thread    # run a feature's thread; stop() joins it
```

**Connecting the file modules to Node without conflicts:** `node.py` never imports a feature module (that would break the layer rule in §3). Instead, `build_node(...)` in `peersync/app.py` takes the same arguments as `Node`, creates the `Node`, creates each feature object, and plugs it in with `node.attach(role, feature)`. `main.py`, `bench/` and `local_cluster` always create nodes through `build_node`. `Node.start()` and `stop()` start and stop every attached feature, and `share_file`, `download`, `send_broadcast` and so on forward to the attached feature. If that feature isn't attached yet, they raise `NotImplementedError`. Adding a feature therefore means one new line in `app.py` and no change to `node.py`.

---

## 6. Events (core → UI)

`events.py` (shared; change only through §2 rule 2):

```python
@dataclass
class Event:
    kind: str          # one of the constants below
    data: dict
    ts: float          # time.time() when created
```

| `kind` | `data` fields | Emitted by |
|---|---|---|
| `peer_joined` | `node_id, name, host, port` | node / discovery |
| `peer_left` | `node_id, name, reason` (`"bye"`, `"timeout"`, `"error"`) | node / heartbeat |
| `peer_status` | `node_id, reachable: bool, last_seen` | heartbeat |
| `message` | `msg_id, from_id, from_name, text, private: bool` | messaging |
| `message_acked` | `msg_id, peer_id, rtt_ms` | messaging |
| `file_available` | `file_id, name, size, holders: list[node_id]` | file_store |
| `transfer_started` | `transfer_id, file_id, name, size, sources: list[node_id]` | downloader |
| `transfer_progress` | `transfer_id, done_chunks, total_chunks, bytes_done, per_peer: {node_id: chunks}` | downloader (at most 5 times per second) |
| `transfer_peer_failed` | `transfer_id, node_id, reason` | downloader (while a download waits, not again for a source that comes back and is lost again) |
| `transfer_waiting` | `transfer_id, timeout_s` | downloader: all sources are lost. It fails after `timeout_s` without a new chunk. The next `transfer_progress` means that it goes on |
| `transfer_done` | `transfer_id, path, duration_s, verify_s, throughput_MBps, verified: bool, per_peer, failures: {node_id: count}` (`failures` counts bad answers and lost connections; `duration_s` starts when the sources are known, so it doesn't include the `WHO_HAS` wait, and ends at the last verified chunk; `verify_s` is the whole-file check) | downloader |
| `transfer_failed` | `transfer_id, reason` | downloader |
| `log` | `level, text` | anyone |

---

## 7. Shared data structures, threads and locks

### Data structures (`dataclasses` in the module named)
| Name | Module | Fields |
|---|---|---|
| `PeerInfo` | node.py | `node_id, name, host, port, reachable, last_seen` |
| `Manifest` | manifest.py | `file_id, name, size, chunk_size, file_sha256, chunk_hashes: list[str]` (plus `num_chunks` property) |
| `SharedFile` | file_store.py | `manifest: Manifest, path, mtime_ns` |
| `RemoteFile` | file_store.py | `file_id, name, size, holders: set[node_id]` |
| `TransferStatus` | downloader.py | `transfer_id, file_id, name, size, state` (`running`/`done`/`failed`), `done_chunks, total_chunks, per_peer, started_at, finished_at` |

### Threads
| Thread | Count | Created in | Does |
|---|---|---|---|
| main / UI | 1 | main.py | CLI input loop or Tkinter mainloop |
| listener | 1 per node | node.py | `accept()`, starts a handshake thread |
| handshake | 1 per incoming connection | node.py | reads HELLO, answers it; for a data connection it becomes the chunk server thread |
| control reader | 1 per peer | connection.py | `recv_frame` loop → dispatch to handlers |
| chunk server | 1 per incoming data connection | chunk_server.py | answers MANIFEST/CHUNK requests |
| heartbeat | 1 per node | heartbeat.py | PING every interval, marks timeouts |
| dial | 1 per address from a PEER_LIST | discovery.py | connects to that peer |
| reconnect | 1 per lost peer | discovery.py | dials it again a few times |
| share-folder | 1 per node, at startup | file_store.py | hashes and shares `shared/` and `downloads/` |
| hash | 1 per `share_file()` call | file_store.py | hashes that file |
| GUI sender, GUI share, GUI connect | 1; 1 per file being shared; 1 per attempt to connect (P11b) | ui/gui.py | calls that may take long, so the window never waits. They never touch Tkinter |
| reply sender | at most 1 per peer, only while that peer's connection is busy | node.py | sends waiting replies (ACK, HAVE), so a reader never blocks on a send (two blocked readers would deadlock) |
| download coordinator | 1 per download | downloader.py | WHO_HAS, manifest, start workers, finish |
| download worker | 1 per source in each download | downloader.py | the chunk request loop |

All threads except main are `daemon=True`, and each stops when the node's `stopping` `threading.Event` is set.

### Locks (who holds what)
| Lock | Protects | Owner |
|---|---|---|
| `Connection.send_lock` | sending frames on one socket | connection.py |
| `Connection._state_lock` | whether it is closed, and why | connection.py |
| `Node.peers_lock` | peer table, connection map, handler table, threads, waiting replies | node.py |
| `Discovery._lock` | running connection attempts | discovery.py |
| `Messaging._lock` | IDs already seen, messages waiting for an ACK | messaging.py |
| `FileStore.lock` | shared and remote file tables, running searches | file_store.py |
| `DownloadManager._lock` | table of downloads | downloader.py |
| `Download.lock` | per-peer counters, status, progress | downloader.py |
| `ChunkQueue._changed` (a Condition) | which chunks are waiting, failed or left | downloader.py |
| `TokenBucket` lock | when the next bytes may go out | rate_limit.py |

**Rules:**
- Never hold a lock while doing network I/O, except `send_lock` itself.
- Never hold two locks at once.
- Handlers must return quickly. Long work (such as hashing a large file) runs in its own thread.

**Writing chunks:** each worker opens its own file handle (`open(path, "r+b")`), then `seek` + `write`. Chunks never overlap, so writing the file needs no lock.

---

## 8. Configuration and command line

### `peersync/config.py` (shared; change through §2 rule 2)
All tunable values live in one frozen `Settings` dataclass. Every `Node` receives a `Settings` object, so tests can pass fast timings without editing global constants. For example, `Settings(PING_INTERVAL_S=0.2, PEER_TIMEOUT_S=0.8)` keeps heartbeat tests under a second.

```python
PROTOCOL_VERSION = 1
DEFAULT_PORT     = 50500

@dataclass(frozen=True)
class Settings:
    CHUNK_SIZE: int            = 1 * 1024 * 1024   # 1 MiB
    CONNECT_TIMEOUT_S: float   = 5      # TCP connect to a peer
    HANDSHAKE_TIMEOUT_S: float = 5      # a new connection must send HELLO within this time
    PING_INTERVAL_S: float     = 5
    PEER_TIMEOUT_S: float      = 15     # unreachable after this long with no traffic
    CHUNK_TIMEOUT_S: float     = 10     # a source must answer a CHUNK_REQUEST within this time
    MAX_CHUNK_RETRIES: int     = 3      # per chunk, before the download fails
    MAX_PEER_FAILURES: int     = 3      # bad answers in a row from one source, before it is dropped
    REQUESTS_IN_FLIGHT: int    = 2      # chunks asked from one source before the first arrives (ADR 0009)
    WHO_HAS_WAIT_S: float      = 1.0    # how long to collect HAVE replies
    SOURCE_WAIT_S: float       = 120    # all sources lost: fail after this long without a new chunk
    SOURCE_RETRY_S: float      = 2.0    # while waiting for a source: ask again after this long
    PROGRESS_EVENT_HZ: float   = 5
    MAX_TEXT_BYTES: int        = 64 * 1024  # longest chat message
    SOCKET_BUF_BYTES: int      = 4 * 1024 * 1024
    MAX_PEERS: int             = 100    # PEER_LIST entries used, and connection attempts at once
    UPLOAD_BURST_S: float      = 0.1    # with an upload limit: seconds of upload that may go out at once
    RECONNECT_TRIES: int       = 6      # attempts to reach a peer that was lost without a BYE
    RECONNECT_WAIT_S: float    = 2.0    # before the first attempt; then twice as long each time
    LEAVE_WAIT_S: float        = 1.0    # how long stop() waits for peers to read our BYE
    MAX_SEEN_MESSAGES: int     = 10_000 # message IDs remembered to drop duplicates
```
`Settings.__post_init__` rejects invalid combinations, for example `PEER_TIMEOUT_S <= 2 * PING_INTERVAL_S` or `CHUNK_SIZE > protocol.MAX_PAYLOAD_BYTES`.

### `main.py` arguments
```
py main.py --name A --port 5001 --dir nodes/A [--connect 127.0.0.1:5000]
           [--host 0.0.0.0] [--upload-limit 5MB] [--ui cli|gui] [--log-level INFO]
```
A node locks its folder with the file `node.lock` while it runs, so a second program with the same `--dir` stops with a clear message. The operating system removes the lock when the program ends, also after a crash.

From P11b on, `py main.py --ui gui` also works without `--name` and `--dir`: the start page asks for them. With `--name`, the window opens as before, without a start page and without reading or writing a profile. The terminal UI still needs both.

### The profile (P11b)
`profile.json` in the folder `PeerSync` in the user's home folder. While a first window is open, a second one on the same computer uses `PeerSync-2`, a third one `PeerSync-3`, and so on, each with its own profile, downloads and log. (`window.lock` in each folder shows that it is taken.) It isn't an account: it stays on this computer, and nothing in it proves who someone is.

| Field | Meaning |
|---|---|
| `name` | the name others see, 1 to `MAX_NAME_CHARS` characters |
| `folder` | this node's own folder, as `--dir`; default: the folder of the profile |
| `port` | default `DEFAULT_PORT`; in `PeerSync-2` one more, and so on |
| `upload_limit` | bytes per second, or `null` |
| `last_address` | `HOST:PORT` of the last computer that was typed in, or `null` |
| `colours` | `"light"` or `"dark"` |

A new name, folder, port or upload limit counts from the next start, because a `Node` gets them when it is created. The file is written to a temporary name and then renamed, so a crash can't leave half a profile.

### Per-node data folder (`--dir`); every node needs its own
```
nodes/A/
├── shared/       # files placed here are shared at startup
├── downloads/    # completed downloads (auto-shared, also after a restart)
└── node.log
```
`nodes/` is git-ignored.

### Running several nodes on one PC
Use a different `--port` and `--dir` for each node and connect them all to `127.0.0.1`. Peers are identified by `node_id` and `host:port`, **never by IP alone**, because every node on one PC has the same IP.

---

## 9. Repository layout and file ownership

Member roles are **A**: core and networking, **B**: files and parallel download, **C**: UI and evaluation. Write each member's name next to their role once you've agreed who does what.

| Path | Purpose | Owner | Phase |
|---|---|---|---|
| `DEVELOPMENT_PLAN.md` | this plan | all (through PR) | n/a |
| `README.md` | how to install, run and test | C | 0, 13 |
| `main.py` | entry point, argument parsing | C | 10 |
| `peersync/config.py` | constants (§8) | **shared** | 0 |
| `peersync/events.py` | `Event` and event kinds (§6) | **shared** | 2 |
| `peersync/protocol.py` | framing and message types | A | 1 |
| `peersync/connection.py` | `Connection`: socket, send lock, reader thread | A | 2 |
| `peersync/node.py` | `Node`: listener, peer table, handler registry, API | A | 2 |
| `peersync/app.py` | `build_node()`: creates a `Node` and attaches the features (§5) | **shared** | 2 |
| `peersync/discovery.py` | HELLO/PEER_LIST handling, connect to new peers | A | 3 |
| `peersync/heartbeat.py` | PING/PONG, reachability | A | 3 |
| `peersync/messaging.py` | BROADCAST/PRIVATE/ACK, RTT | A | 4 |
| `peersync/manifest.py` | chunking, per-chunk and whole-file SHA-256 | B | 5 |
| `peersync/file_store.py` | shared and remote file tables, ANNOUNCE/WHO_HAS/HAVE | B | 5 |
| `peersync/chunk_server.py` | serves data connections | B | 6 |
| `peersync/downloader.py` | `DownloadManager`, coordinator, workers | B | 6–8 |
| `peersync/rate_limit.py` | `TokenBucket` upload limiter | B | 9 |
| `peersync/ui/cli.py` | terminal UI | C | 10 |
| `peersync/ui/gui.py` | Tkinter GUI: the window, its tick and its threads | C | 11, 11b |
| `peersync/ui/state.py` | what the window should show, without Tkinter (`GuiState`, moved out of `gui.py`) | C | 11b |
| `peersync/ui/cables.py` | the paths of the cables and of the moving pieces, without Tkinter | C | 11b |
| `peersync/ui/theme.py` | colours (light and dark), sizes and font names, without Tkinter | C | 11b |
| `peersync/ui/profile.py` | read, check and save the profile (§8), without Tkinter | C | 11b |
| `peersync/ui/widgets.py` | the drawn parts: panel with cables, squares, logo, buttons, chat | C | 11b |
| `peersync/ui/start.py` | the start pages: create a profile, join, welcome back | C | 11b |
| `peersync/ui/fonts/` | Schibsted Grotesk (3 files, about 280 KB) and its licence, the SIL Open Font License | C | 11b |
| `bench/make_files.py` | generate test files | C | 12 |
| `bench/launch.py` | start N local nodes as subprocesses | C | 12 |
| `bench/run_matrix.py` | throughput experiments → CSV | C (with B) | 12 |
| `bench/rtt_test.py` | message-delay experiments → CSV | C (with A) | 12 |
| `bench/plot.py` | charts from CSV | C | 12 |
| `bench/netcheck.py` | test the network between the laptops (G13.1) | C | 13 |
| `bench/laptops.py` | throughput experiments with the sources on other laptops → CSV | C | 13 |
| `tests/helpers.py` | shared test tools: `wait_until`, `local_cluster`, random files, leak checks (§11) | **shared** | 0 |
| `tests/run_gate.py` | phase-gate runner: full suite, repeats, warnings as errors (§11) | **shared** | 0 |
| `tests/test_architecture.py` | checks the layer and ownership rules automatically (G0) | **shared** | 0 |
| `peersync/test_hooks.py` | `TestHooks` dataclass for fault injection (§11) | **shared** | 2 |
| `tests/test_*.py` | gate tests; the file for phase N is `test_p<N>_*.py` | owner of the module under test | each |
| `results/raw/`, `results/charts/` | CSVs and PNGs | C | 12–13 |

---

## 10. Development phases

Sizes: **S** ≈ a few hours, **M** ≈ 1–2 days, **L** ≈ 3+ days.

### Dependency graph and parallel tracks
```
P0 Setup
 └─▶ P1 Protocol
      └─▶ P2 Node core (+ API stubs) ─┬─▶ P3 Discovery & heartbeat ─▶ P4 Messaging ─────────────┐
                                      │                                                          │
                                      ├─▶ P5 Manifest & file store ─▶ P6 Single-source chunks    │
                                      │      ─▶ P7 Parallel multi-source ─▶ P8 Fault tolerance   │
                                      │      P9 Rate limiter (independent, can start any time)   │
                                      │                                                          ▼
                                      └─▶ P10 CLI ─▶ P11 GUI ─▶ P11b  P12 Benchmarks (after P7–P9)
                                                                           └─▶ P13 Multi-laptop tests, demo, report
```
After P2, **three tracks run in parallel**: A on P3–P4, B on P5–P9, C on P10–P11 and then P12. Each track touches only its own files (§9).

---

### How to read each phase
- **Tasks:** what to build.
- **Gate G\<n\>:** the tests that must pass before the next phase starts. They're written to *break* the code: edge cases, bad input, crashes, race conditions, leaks. Tags show the kind of test:
  `[edge]` boundaries · `[bad-input]` malformed or hostile data · `[fault]` crashes and disconnects · `[race]` concurrency · `[stress]` volume · `[leak]` threads, sockets, memory · `[perf]` timing proof · `[security]` path traversal and similar
- **Exit criteria:** what has to be true, beyond the tests, to close the phase.
- Every gate also re-runs **all earlier gates** (regression). The procedure is in §11.

---

### P0: Setup and test infrastructure (S) · everyone
**Tasks**
- [ ] Everyone installs Python 3.10+ and confirms `py -c "import tkinter"` works
- [x] `py -m pip install matplotlib`
- [x] Add `.gitignore` (`nodes/`, `__pycache__/`, `*.pyc`, `results/raw/*.tmp`, `.part` files). The git and GitHub repos are created in P13
- [x] Create the folder layout from §9 with empty modules
- [x] `peersync/config.py` with the `Settings` dataclass and validation (§8)
- [x] `tests/helpers.py` (§11): `wait_until`, `make_random_file`, `sha256_file`, `ThreadLeakCheck`, `free_port`, `@slow`, `FAST`
- [x] `tests/run_gate.py` (§11): runs the whole suite with repeats, warnings as errors, a per-test timeout, and a summary
- [x] `tests/test_architecture.py` (G0.3–G0.5)

**Gate G0**
| ID | Test | Pass criteria |
|---|---|---|
| G0.1 | Environment check | Python ≥ 3.10; `tkinter` and `matplotlib` import; `py -m tests.run_gate` runs and reports |
| G0.2 `[bad-input]` | `Settings` validation | Defaults are valid. `PEER_TIMEOUT_S <= 2*PING_INTERVAL_S`, `CHUNK_SIZE <= 0`, `CHUNK_SIZE > MAX_PAYLOAD_BYTES` and a negative timeout each raise `ValueError` |
| G0.3 | **Layer rule enforced** | An `ast` scan of every module in `peersync/` finds no import from a higher layer (§3). The test fails if, for example, `protocol.py` imports `node`, or `node.py` imports `ui` |
| G0.4 | **Thread-safety boundaries enforced** | Only `ui/gui.py` imports `tkinter`; from P11b on also `ui/widgets.py` and `ui/start.py`. `ui/*` never imports `socket`. `main.py` doesn't import `socket` either; the wire, core and feature layers and `bench/` may. Nothing imports `asyncio` or `multiprocessing` (D2) |
| G0.5 | No magic timeouts | The `ast` scan finds no numeric literal passed to `settimeout(`, `sleep(` or `join(timeout=` outside `config.py` and `tests/` |
| G0.6 | Helpers test themselves | `wait_until` returns as soon as the condition is true and raises `TimeoutError` with a clear message when it isn't. `ThreadLeakCheck` *fails* on a deliberately leaked thread. `make_random_file` with the same seed gives the same SHA-256 |

**Exit criteria:** `py -m tests.run_gate` is green 5 times in a row on the development PC. Each member's own green run moves to P13, after the repo exists.

---

### P1: Wire protocol (S) · A
**Tasks**
- [x] `protocol.py`: framing, `make_msg`, `send_frame`, `recv_frame`, `recv_exact`, message-type constants *(drafted)*
- [x] `make_msg` must refuse to let `fields` overwrite the reserved keys `type`, `msg_id` and `ts`. G1.12 checks this.
- [x] `tests/test_p1_protocol.py` with every test below

**Gate G1**
| ID | Test | Pass criteria |
|---|---|---|
| G1.1 | Round trip of a header plus payload | Unicode text (Urdu, emoji), nested objects, empty and non-empty binary payloads all come back identical |
| G1.2 `[stress]` | **Frames stuck together** | 1,000 frames with random payload sizes from 0 to 256 KiB (fixed seed) are sent in **one** `sendall`. All 1,000 are received in order, and every payload matches byte for byte |
| G1.3 `[stress]` | **Frames split up** | The same stream is sent in random pieces of 1–65,536 bytes. A second stream of 1,000 frames (0–1 KiB payloads) is sent in pieces of 1–7 bytes. Both have tiny pauses between pieces. (The full stream in 1–7 byte pieces would take about 35 minutes.) Everything is reassembled identically |
| G1.4 `[fault]` | **Truncation at every byte** | For a 300-byte frame, for every cut point *i* from 0 to 299: send the first *i* bytes, then close. *i* = 0 gives a clean `ConnectionClosed`; every other *i* also gives `ConnectionClosed`. Never a hang, never a wrong message |
| G1.5 `[bad-input]` | Lying lengths | `header_len` = 0, `header_len` = limit + 1, `payload_len` = limit + 1 and `header_len` = 4 GiB each raise `ProtocolError` **immediately**: within 100 ms, without waiting for body bytes and without allocating the claimed size (checked with `tracemalloc`) |
| G1.6 `[edge]` | Exact limits | With the limits patched small, a header or payload of exactly the limit is accepted and limit + 1 is rejected, on both encode and decode |
| G1.7 `[bad-input]` | Bad headers | Invalid UTF-8, a JSON array, `null`, a number, a missing `type` and `type: 5` each raise `ProtocolError` |
| G1.8 | **Stream stays aligned after a bad header** | A frame with valid lengths but bad JSON, followed by a good frame: the first raises `ProtocolError`, and the next `recv_frame` returns the good frame correctly |
| G1.9 `[bad-input]` | Encoding refuses bad input | A non-dict, a dict without `type`, a non-JSON-serializable value, an oversized header and an oversized payload each raise **before any byte is sent** (the socket mock records zero sends) |
| G1.10 `[race]` | **Concurrent senders with a lock** | 8 threads × 500 frames on one socket, sharing a lock. The receiver gets 4,000 valid frames, and each thread's frames arrive in that thread's order |
| G1.11 `[stress]` | Full-duplex over real TCP | On `127.0.0.1`, both sides send 50 MiB to each other **at the same time**, each with its own reader thread. No deadlock, finished within 30 s, SHA-256 matches in both directions |
| G1.12 `[bad-input]` | Reserved fields | `make_msg(PING, type="X")`, `msg_id=...` and `ts=...` raise `ValueError`. An unknown type raises `ValueError` |
| G1.13 | Unique IDs | 100,000 calls to `make_msg` give 100,000 unique `msg_id`s |

**Exit criteria:** G0 and G1 pass 5 times in a row.

---

### P2: Node core (M) · A, with C on `events.py`
**Tasks**
- [x] `events.py`: `Event` dataclass and the kind constants from §6
- [x] `test_hooks.py`: `TestHooks` dataclass (all fields off by default; see §11)
- [x] `connection.py`: `Connection(sock, kind, peer_id)` with `send()` under `send_lock`, a reader thread, `close()` that is safe to call twice, and `TCP_NODELAY`
- [x] `node.py`:
  - [x] Listener thread. A new connection must send `HELLO` within `HANDSHAKE_TIMEOUT_S` or it is closed. Handshakes run **in their own thread**, so a slow client never blocks `accept()`
  - [x] Route `control` vs `data` connections. Data connections go to a callback that Member B's `ChunkServer` sets; until then, they are closed
  - [x] Peer table under `peers_lock`; `register_handler` (registering the **same type twice raises `ValueError`**, so two modules can't silently override each other); `send_to`; `broadcast`
  - [x] A handler that raises an exception is logged and does **not** kill the reader thread
  - [x] Exclusive port bind on Windows (`SO_EXCLUSIVEADDRUSE`), so two nodes can never share a port
  - [x] `start`/`stop` using the `stopping` event; `stop()` is safe to call twice and joins every thread
  - [x] Stubs for every §5 method not yet implemented (raise `NotImplementedError`)
- [x] `app.py`: `build_node()` (§5)
- [x] `tests/helpers.py`: add `local_cluster` and `count_open_sockets` (§11)
- [x] `tests/test_p2_node.py`

**Gate G2**
| ID | Test | Pass criteria |
|---|---|---|
| G2.1 | Handshake | B connects to A. Both `peers()` lists contain the other with the correct `node_id` and name, and the **listening** port (not the connection's random source port). A `peer_joined` event is emitted on both sides |
| G2.2 `[bad-input]` | First frame isn't HELLO | The connection is closed, the node logs it, and a normal peer can still connect straight afterwards |
| G2.3 `[bad-input]` | Garbage bytes | 10 KB of random bytes sent to the listener: that connection is closed, the node survives, and other peers are unaffected |
| G2.4 `[fault]` | **Silent client** | A client connects and sends nothing. It is closed after `HANDSHAKE_TIMEOUT_S` (±0.5 s). **Meanwhile, a real peer connects successfully** (proves accept isn't blocked) |
| G2.5 `[bad-input]` | Version mismatch | `HELLO` with `version: 99` gets an `ERROR` reply, then the connection is closed |
| G2.6 `[fault]` | Handler crash | A registered handler raises on its first call. The next 100 frames on the same connection are still processed |
| G2.7 | Unknown type | A frame with an unknown `type` is logged and ignored, and the connection stays open |
| G2.8 `[bad-input]` | Duplicate handler | Registering the same message type twice raises `ValueError` |
| G2.9 `[race]` | **Many peers joining at once** | 20 nodes connect to one hub at the same moment (a barrier releases them together). The hub has exactly 20 peers, with no duplicates and no lost entries. Repeated 5 times |
| G2.10 `[race]` | Concurrent sends | 10 threads each call `send_to(B, ...)` 200 times. B receives 2,000 valid frames, and none is corrupted |
| G2.11 `[fault]` | Send to a missing peer | `send_to` an unknown `node_id` raises a clear error. Sending to a peer that just disconnected raises or reports the failure, and that peer is removed from the table |
| G2.12 `[leak]` | **Clean shutdown** | After `stop()`, every node thread has exited within 2 s, the thread count is back to its starting value, and no `ResourceWarning` (unclosed socket) appears. `stop()` twice doesn't fail |
| G2.13 `[leak]` | Port released | Straight after `stop()`, a new node binds **the same port** successfully. While the first node is running, a second bind of that port fails |
| G2.14 | Stubs | Every not-yet-built §5 method raises `NotImplementedError` (not `AttributeError`) |
| G2.15 `[bad-input]` | Long names | A name of 255 characters works. A HELLO with a longer name gets an `ERROR`; `Node` and `--name` refuse one with a clear message. 100 peers with the longest name still fit in one `PEER_LIST` |

**Exit criteria:** G0–G2 pass 5 times in a row with `-W error::ResourceWarning`.

---

### P3: Discovery and liveness (M) · A
**Tasks**
- [x] `discovery.py`: on a control HELLO, reply with HELLO + PEER_LIST; on PEER_LIST, connect to unknown peers; ignore yourself; duplicate-connection tie-break (§4)
- [x] Emit `peer_joined` / `peer_left`
- [x] `heartbeat.py`: PING every `PING_INTERVAL_S`; **any** frame counts as "seen"; a peer is unreachable after `PEER_TIMEOUT_S`; removed on socket close or `BYE`
- [x] Test hook `pause_pong` (a node stops answering but keeps its socket open)
- [x] `tests/test_p3_discovery.py` (fast `Settings`: ping 0.2 s, timeout 0.8 s)

**Gate G3**
| ID | Test | Pass criteria |
|---|---|---|
| G3.1 | **Chain bootstrap** | 6 nodes; each connects only to the previous one. Within 3 s, every node has exactly 5 peers |
| G3.2 `[race]` | **Everyone joins at once** | 10 nodes join through the same bootstrap at the same moment. Full mesh, and each node has **exactly 9 control connections** (sockets counted, not just table entries). Repeated 5 times |
| G3.3 `[race]` | **Two nodes connect to each other at once** | A→B and B→A started at the same instant, repeated 50 times. Each time exactly one connection survives, both sides agree on which, and neither side reports a `peer_left` for the surviving peer |
| G3.4 `[edge]` | Connect to yourself | `connect()` to your own address, and your own entry inside a received `PEER_LIST`, are both ignored. No self-connection appears |
| G3.5 `[fault]` | Abrupt crash | A node's sockets are closed without `BYE`. The others emit `peer_left(reason="error")` within 1 s |
| G3.6 `[fault]` | **Frozen peer** | A node with `pause_pong` and an open socket is marked unreachable after `PEER_TIMEOUT_S` (±0.3 s), **not earlier** |
| G3.7 | No false alarms under load | While the control link carries 2,000 chat frames per second for 3 s, no peer is wrongly marked unreachable |
| G3.8 | Clean leave | `stop()` sends `BYE`. The others emit `peer_left(reason="bye")` within 0.5 s and don't try to reconnect |
| G3.9 `[edge]` | Rejoin on the same port | A node stops and restarts on the same port with a new `node_id`. The others drop the old entry and add the new one, and no ghost entry is left |
| G3.10 `[fault]` | Bootstrap dies | After the mesh forms, the bootstrap node stops. The remaining nodes stay fully connected to each other |
| G3.11 `[bad-input]` | Bad PEER_LIST | Entries with a missing port, port 0, port 70000, a non-string host, or 10,000 entries are each rejected or capped. The node doesn't crash or open thousands of connections |
| G3.12 `[fault]` | **Reconnecting** | The connection between 2 of 3 live nodes breaks: they find each other again without help, with one connection each, and the files of the other are announced again. A peer that is down is dialled exactly `RECONNECT_TRIES` times, with growing pauses. No attempt after `BYE`, or once the node stops |

**Exit criteria:** G0–G3 pass 5 times in a row. G3.2 and G3.3 pass 20 times in a row (race detection).

---

### P4: Messaging (S) · A
**Tasks**
- [x] `messaging.py`: `send_broadcast`, `send_private`, ACK replies, RTT measured with **`time.perf_counter()`** on the sender (before Python 3.13, `monotonic` moves in steps of about 16 ms on Windows) (never with `ts` from another machine), `msg_id` de-duplication with a bounded memory (say, the last 10,000 IDs)
- [x] Emit `message` and `message_acked(rtt_ms)`
- [x] Reject text longer than `MAX_TEXT_BYTES` before sending
- [x] `tests/test_p4_messaging.py`

**Gate G4**
| ID | Test | Pass criteria |
|---|---|---|
| G4.1 `[race]` `[stress]` | **Everyone broadcasts at once** | 5-node mesh. Every node sends 200 broadcasts at the same time. Every node receives **exactly** 800 messages from the others: none lost, none duplicated, and each sender's messages in that sender's order |
| G4.2 | Private message stays private | A private message from A to C reaches only C. After 0.5 s of quiet, B, D and E have received nothing |
| G4.3 `[fault]` | Private message to an offline or unknown peer | Raises a clear error, or emits a failure event. No crash, and the other peers are unaffected |
| G4.4 `[bad-input]` | Duplicate delivery | The same `msg_id` is injected 3 times. It is delivered to the UI once |
| G4.5 | ACK and RTT | Every one of 500 messages gets an ACK. Each RTT is above 0 and below 500 ms on localhost |
| G4.6 `[edge]` | **Clock jump** | With `time.time` patched to jump 1 hour backwards in the middle of a test, RTTs are still positive and correct (proves `perf_counter` is used, not the clock) |
| G4.7 `[edge]` | Large and unusual text | A 64 KB message, an empty message, Urdu text, emoji and newlines arrive intact. `MAX_TEXT_BYTES + 1` is rejected before sending |
| G4.8 `[leak]` | Bounded de-duplication memory | After 50,000 messages, the de-duplication store holds no more than its cap |

**Exit criteria:** G0–G4 pass 5 times in a row.

---

### P5: Manifest and file store (M) · B
**Tasks**
- [x] `manifest.py`: `build_manifest(path, chunk_size)` reads the file **once**, computing per-chunk hashes and the whole-file hash in the same pass (`file_id` as defined in §4 Rules); `manifest_id(manifest)` recomputes the ID; `verify_chunk(manifest, index, data)`; `chunk_range(manifest, index) → (offset, length)`
- [x] An empty file has 0 chunks and `file_sha256 = sha256(b"")`
- [x] `file_store.py`: `share(path)` (hashing in a background thread), the shared table (`file_id → SharedFile`), the remote table (`file_id → RemoteFile` with holders); handlers for `FILE_ANNOUNCE`, `WHO_HAS` and `HAVE`; announce on share; share everything in `shared/` at startup; remove a holder when that peer leaves
- [x] Record each shared file's size and modification time, so later phases can detect that it changed
- [x] Emit `file_available`
- [x] `tests/test_p5_files.py`

**Gate G5**
| ID | Test | Pass criteria |
|---|---|---|
| G5.1 `[edge]` | **Size boundaries** | Sizes 0, 1, CHUNK−1, CHUNK, CHUNK+1, 3×CHUNK and 3×CHUNK+1 give the correct `num_chunks` and last-chunk length. The `chunk_range`s cover the file exactly, with no gaps or overlaps |
| G5.2 | Independent hash check | Every chunk hash, `file_sha256` and `file_id` match a separate `hashlib` calculation. `file_sha256` matches the known test vector (`sha256(b"abc")`) |
| G5.3 `[perf]` | **One read pass** | With file reads wrapped and counted, building a manifest of a 50 MB file reads exactly 50 MB, once |
| G5.4 `[leak]` | Bounded memory | Building the manifest of a 500 MB file keeps peak Python memory under 20 MB (`tracemalloc`) |
| G5.5 `[edge]` | ID depends on content only | The same bytes under two names give the same `file_id`. Changing one byte changes the `file_id`, `file_sha256` and **only** that chunk's hash. A different chunk size gives a different `file_id` |
| G5.6 `[bad-input]` | Bad paths | Sharing a missing path, a directory, or an empty path raises a clear error. The node keeps running |
| G5.7 | Correct holders | 4 nodes, 2 of which share file X. `WHO_HAS(X)` gets `HAVE` from exactly those 2. When one of them leaves, it is removed from the holders within the heartbeat timeout |
| G5.8 `[perf]` | **Hashing doesn't block chat** | While a 1 GB file is being hashed for sharing, broadcast RTT stays below 200 ms (p95 over 50 messages) |
| G5.9 `[race]` | Concurrent sharing | 10 threads each share a different file at the same moment. The shared table has exactly 10 correct entries, and 10 `FILE_ANNOUNCE`s go out |
| G5.10 `[bad-input]` | Bad announcements | `FILE_ANNOUNCE` or `HAVE` with a non-hex `file_id`, a negative size or missing fields is ignored and logged, never stored |
| G5.11 | Restart | A node that restarts shares the complete files in its `downloads/` again, but no `.part` file |

**Exit criteria:** G0–G5 pass 5 times in a row.

---

### P6: Single-source chunked download (M) · B
**Tasks**
- [x] `chunk_server.py`: `ChunkServer.handle_data_connection(sock, hello)`; serves `MANIFEST_REQUEST` and `CHUNK_REQUEST`; reads only the requested range from disk; replies `CHUNK_ERROR` for an unknown file, a bad index, or a file that changed on disk (size or modification time differs from when it was shared)
- [x] `downloader.py` (first version): one data connection, get the manifest, write to `downloads/<name>.part` (pre-allocated), request chunks in order, verify each, write at its offset. After the whole-file check passes, rename to the final name. On failure, delete the `.part`
- [x] Clean the downloaded file name: take the base name only; strip `..`, drive letters, `\0` and reserved Windows names (`CON`, `NUL` and so on). If the name already exists, add ` (1)`, ` (2)` and so on
- [x] Check every `CHUNK_DATA` reply: right `file_id`, the index that was asked for, the right length, the right hash
- [x] Test hooks in `ChunkServer`: `corrupt_chunk_indices`, `wrong_length`, `wrong_index`
- [x] `tests/test_p6_single_source.py`

**Gate G6**
| ID | Test | Pass criteria |
|---|---|---|
| G6.1 `[edge]` | Byte-identical results | Sizes 0, 1, CHUNK−1, CHUNK, CHUNK+1 and 100 MB download byte for byte identical (SHA-256 compared) |
| G6.2 `[security]` | **Path traversal** | Manifest names `../../evil.txt`, `..\\..\\evil.txt`, `C:\\Windows\\x.txt`, `/etc/x`, `CON`, `a\0b` and an empty name are all saved **inside** `downloads/` with a safe name. No file appears anywhere else |
| G6.3 `[edge]` | Name collision | Two different files both named `report.pdf` are downloaded. Both exist (`report.pdf`, `report (1).pdf`) and neither overwrites the other |
| G6.4 `[bad-input]` | **Bad replies from a source** | Hooks make the source send the wrong index, a short chunk, a long chunk, the wrong `file_id` and a corrupted chunk. Each is detected and **never written** to the file |
| G6.5 `[bad-input]` | Bad requests to a server | `CHUNK_REQUEST` with index −1, N, `"abc"` or `null`, and an unknown `file_id`, each get `CHUNK_ERROR`/`ERROR`. The server keeps serving the same connection |
| G6.6 `[security]` | Only shared files are served | Requests for a file that isn't shared, or for an ID made to look like a path, are refused. No other file on disk is ever read |
| G6.7 `[edge]` | File changed after sharing | The source file is edited after it was shared. The next chunk request gets `CHUNK_ERROR("file changed")` and the downloader fails cleanly |
| G6.8 `[fault]` | Source dies mid-download | With one source killed at 50%: `transfer_failed` is emitted, no `.part` file is left behind, no file appears under the final name, and the node stays healthy |
| G6.9 `[leak]` | Many downloads in a row | 30 downloads one after another: thread count and open sockets go back to their starting values |
| G6.10 `[bad-input]` | **Wrong chunk list** | A source sends a manifest with one changed chunk hash, size, chunk size or `file_sha256`. It is rejected before any chunk is requested, and the download fails cleanly |

**Exit criteria:** G0–G6 pass 5 times in a row.

---

### P7: Parallel multi-source download (L) · B ⭐ *core requirement*
**Tasks**
- [x] Coordinator: send `WHO_HAS`, wait `WHO_HAS_WAIT_S`, collect sources, fetch the manifest from one of them, fill a queue with every chunk index (`ChunkQueue` since P8)
- [x] **One worker thread per source**, each with its own data connection. Loop: `get()` an index → request → verify → write at offset → update the completed set and per-peer counter under `Download.lock`
- [x] Workers **pull** from the shared queue (dynamic load balancing; no fixed split)
- [x] Emit `transfer_started`, `transfer_progress` (at most `PROGRESS_EVENT_HZ` per second), `transfer_done` (duration, throughput, per-peer chunk counts)
- [x] After completion: whole-file check → register in the file store → `FILE_ANNOUNCE` (auto-serve)
- [x] `node.download()` returns straight away. Requesting a file that is already downloading returns the existing `transfer_id`
- [x] Test hook `delay_per_chunk_s` in `ChunkServer`, so P7 can prove parallelism without needing P9
- [x] `tests/test_p7_parallel.py`

**Gate G7**
| ID | Test | Pass criteria |
|---|---|---|
| G7.1 | Correct with 3 sources | 1 downloader + 3 sources, 50 MB: identical SHA-256. **Total chunks served = N exactly** (no chunk fetched twice in a normal run), and every source served at least one chunk |
| G7.2 `[perf]` | **Proof of real parallelism** | 60 chunks, every source delays 50 ms per chunk. 1 source takes about 3.0 s; 3 sources must finish in **≤ 1.25 s (speedup ≥ 2.4)**. This test fails if workers are accidentally serialized, for example by a lock held during network I/O |
| G7.3 `[perf]` | **Load balancing** | Sources delay 10, 20 and 40 ms per chunk, 120 chunks. Each source's share of the chunks is within ±10 percentage points of the ideal (57%, 29%, 14%) |
| G7.4 `[race]` | Two downloads plus chat at once | Two different files download from the same 3 sources at the same time, while chat runs. Both files are correct, and chat RTT p95 stays below 250 ms during the downloads |
| G7.5 `[edge]` | Same download requested twice | Calling `download(X)` twice quickly returns the same `transfer_id` and starts only one download |
| G7.6 `[edge]` | More sources than chunks | A 2-chunk file with 4 sources completes. The idle workers exit cleanly |
| G7.7 `[edge]` | No sources | `download()` of a file nobody holds emits `transfer_failed("no sources")` within `WHO_HAS_WAIT_S + 1 s`. No hang |
| G7.8 | Auto-serve | After D downloads X, a new node E downloads X with D as one of its sources, and D serves at least one chunk |
| G7.9 | Progress events | `done_chunks` never goes backwards, the final value equals `total_chunks`, and the event rate stays at or below `PROGRESS_EVENT_HZ` + 1 |
| G7.10 `[leak]` | Bounded memory | Downloading 500 MB from 3 sources keeps peak Python memory under 50 MB (`tracemalloc`) |
| G7.11 `[leak]` | Many downloads in a row | 20 multi-source downloads one after another: thread count and data sockets go back to their starting values |
| G7.12 `[bad-input]` | **Wrong chunk list from one of 3 sources** | The source asked first sends a wrong list. It is dropped, the list comes from another source, the file is correct, and no honest source is counted as failing |

**Exit criteria:** G0–G7 pass 5 times in a row. G7.2–G7.4 pass 10 times in a row.

---

### P8: Fault tolerance (M) · B
**Tasks**
- [x] A worker's connection fails or times out (`CHUNK_TIMEOUT_S`) → its current chunk goes back in the queue → the worker exits → emit `transfer_peer_failed`
- [x] Bad chunk hash → back in the queue; count failures per peer; drop the peer after `MAX_PEER_FAILURES` in a row
- [x] Fail a chunk after `MAX_CHUNK_RETRIES`; fail the download when no workers are left
- [x] *(added 2026-12-27 after the test with two PCs, approved by the user)* **Wait and continue:** if all sources are lost, keep the chunks, emit `transfer_waiting` and ask `WHO_HAS` every `SOURCE_RETRY_S`. When two answers in a row name a source, start new workers for the chunks that are missing. Fail after `SOURCE_WAIT_S` without a new chunk. A source that was dropped for bad answers is never used again; if there are only such sources, fail at once
- [x] Every chunk is written exactly once. A late reply for a chunk that was already re-queued and completed is thrown away
- [x] Test hooks: `drop_connection_after_n_chunks`, `freeze_after_n_chunks`, `corrupt_probability` (with a seed)
- [x] `tests/test_p8_faults.py`

**Gate G8**
| ID | Test | Pass criteria |
|---|---|---|
| G8.1 `[fault]` | **Source killed at 30%, 50% and 90%** | 1 of 3 sources is killed at each point (separate runs). The download completes, the SHA-256 matches, and that source's unfinished chunk is fetched again |
| G8.2 `[fault]` | Sources die one by one | Of 3 sources, 2 are killed one after another. The last one finishes the file correctly |
| G8.3 `[fault]` | **All sources die** and none comes back | `transfer_failed` within `CHUNK_TIMEOUT_S + SOURCE_WAIT_S + 2 s` (one more `CHUNK_TIMEOUT_S` if they still answer `WHO_HAS` but send nothing), the `.part` file is deleted, and no thread hangs. *Before 2026-12-27: `CHUNK_TIMEOUT_S + 2 s`, because a download didn't wait* |
| G8.4 `[bad-input]` | Always-corrupt source | 1 of 3 sources corrupts every chunk. It is dropped after `MAX_PEER_FAILURES`, the file is still correct, and the failures are counted in `transfer_done` |
| G8.5 `[bad-input]` | Sometimes-corrupt source | Every source corrupts 10% of its chunks (fixed seed). The download completes correctly |
| G8.6 `[fault]` | **Frozen source** | A source accepts requests and never replies. Its chunk times out after `CHUNK_TIMEOUT_S`, is re-queued and fetched elsewhere, and the download completes |
| G8.7 `[fault]` | A chunk nobody can serve | Every source refuses chunk 7. After `MAX_CHUNK_RETRIES` the download fails, with a reason naming chunk 7. No endless retry loop |
| G8.8 `[race]` | **Late duplicate reply** | A frozen source unfreezes and replies *after* its chunk was re-fetched elsewhere. The chunk is written once, the counters stay consistent, and the file is correct |
| G8.9 `[race]` | Repeated chaos | G8.1, G8.6, G8.8 and G8.10 each run **20 times in a row** without one failure |
| G8.10 `[fault]` | **All sources lost, then back** | Both sources are cut off in the middle and come back: exactly one `transfer_waiting`, then the download completes, the SHA-256 matches, every chunk is written exactly once, and both sources send again. The same if a source comes back as a new node, and if the sources are lost twice |
| G8.11 `[fault]` | Waiting ends | `stop()` while waiting ends the download within 1 s. A source that was dropped for bad answers is not used again. Sources that come back but never send anything don't keep the download alive for longer than G8.3 allows |

**After gate G8** ([ADR 0009](docs/adr/0009-two-chunk-requests-in-flight-per-source.md)): add a setting for the number of chunk requests in flight per source, measure 1 against 2 (E7), and keep 2 only if it is faster. *Done 2026-12-26: 2 is faster and is now the default (`REQUESTS_IN_FLIGHT`).*

**Exit criteria:** G0–G8 pass 5 times in a row, plus G8.9.

---

### P9: Upload rate limiter (S) · B (can be built any time after P1)
**Tasks**
- [x] `rate_limit.py`: thread-safe `TokenBucket(rate_bps, burst_bytes)` with `consume(n)`, which blocks until enough tokens are available; `None` means unlimited
- [x] `chunk_server` calls `consume(len(chunk))` before sending. One bucket per node (it limits the node's **total** upload)
- [x] `parse_rate("5MB")` for `--upload-limit` (agree the format with C): accepts `500KB`, `5MB`, `1.5MB` and `0.5MB`
- [x] `tests/test_p9_rate_limit.py`

**Gate G9**
| ID | Test | Pass criteria |
|---|---|---|
| G9.1 `[perf]` | Accuracy at several rates | At 0.5, 1, 5 and 20 MB/s, the measured rate over at least 3 s is within ±10% |
| G9.2 `[perf]` | No drift over time | A 30 s run at 2 MB/s stays within ±5% |
| G9.3 `[race]` | **Shared between threads** | 4 threads consuming from one bucket together get a combined rate within ±10% of the limit. The limit is a total, not per thread |
| G9.4 `[edge]` | Request bigger than the burst | `consume(n)` with *n* = 3 × burst completes in the expected time and doesn't block forever |
| G9.5 `[edge]` | Unlimited | With `None`, 10,000 calls of `consume(1 MB)` finish in under 0.1 s |
| G9.6 `[bad-input]` | Invalid values | A rate of 0 or below and a burst of 0 or below raise `ValueError`. `parse_rate` refuses `""`, `"abc"`, `"-5MB"`, `"5XB"` and `"MB"` |
| G9.7 `[perf]` | End-to-end through a node | A source limited to 2 MB/s serving 3 downloaders at once sends no more than 2.2 MB/s in total |
| G9.8 `[perf]` | **Parallel download with limits** | 3 sources each limited to 2 MB/s, a 30 MB file: throughput is between 5 and 6.6 MB/s. This proves the limits add up across sources |

**Exit criteria:** G0–G9 pass 5 times in a row.

---

### P10: Terminal UI (M) · C
**Tasks**
- [x] `main.py`: arguments from §8; builds a `Node`; starts the chosen UI; exit code 0 on a normal quit, non-zero on a startup error (bad port, port in use, bad folder)
- [x] `ui/cli.py`: input loop in the main thread; a background thread prints events. Keep command parsing in a **separate pure function** so it can be tested without a node
- [x] Commands: `/peers`, `/all <text>`, `/msg <name|id> <text>`, `/share <path>`, `/files`, `/get <file_id-prefix>`, `/transfers`, `/quit`, `/help`
- [x] Build against the P2 stubs first; connect the real calls as P3–P8 land
- [x] `tests/test_p10_cli.py`

**Gate G10**
| ID | Test | Pass criteria |
|---|---|---|
| G10.1 `[bad-input]` | Command parser | Every command with valid arguments, missing arguments, extra spaces, quotes, an unknown command and an empty line gives the expected result or a helpful error |
| G10.2 `[edge]` | Ambiguous names and prefixes | A `file_id` prefix that matches 2 files → an error listing both. Two peers with the same name → you must use the ID. A prefix that matches nothing → a clear error |
| G10.3 `[bad-input]` | **Fuzzing** | 2,000 random input lines (fixed seed; random bytes, very long lines, control characters) cause no crash or traceback |
| G10.4 | **End-to-end session** | 3 nodes started as real subprocesses with scripted stdin: join, chat, share, `/get`. The downloaded file's SHA-256 matches, and the expected lines appear on stdout |
| G10.5 `[fault]` | Startup errors | A port already in use, a bad `--connect` address and a folder you can't write to each give a clear message and a non-zero exit code. No traceback |
| G10.6 `[leak]` | Quitting | `/quit` exits within 2 s with exit code 0, and the other nodes see `peer_left(reason="bye")` |

**Exit criteria:** G0–G10 pass 5 times in a row.

---

### P11: Tkinter GUI (M) · C
**Tasks**
- [x] Layout: peer list (with reachable status) | chat pane with a broadcast/private selector | files list with a Download button | transfers with progress bars and per-peer chunk counts
- [x] **Poll `node.events` with `root.after(100, ...)`, handling at most a fixed number of events per tick. Never call Tkinter from another thread.**
- [x] Keep the GUI's state logic (what the peer list, transfers and so on should show) in a plain class that can be tested without a window
- [x] Share a file through a file dialog
- [x] Optional: a per-peer bar showing how many chunks each source served (a good visual of load balancing for the demo)
- [x] **Switch between full speed and saving power.** Windows 11 slows down programs in the background ("efficiency mode"). While there is work (events waiting, a download running), the window asks Windows for full speed. After 2 s without work, Windows decides again
- [x] `tests/test_p11_gui.py` (window tests are skipped automatically if there's no display)

**Gate G11**
| ID | Test | Pass criteria |
|---|---|---|
| G11.1 | State logic | A scripted sequence of events (join, leave, message, transfer progress, done, failed) gives exactly the expected peer, chat and transfer state |
| G11.2 `[stress]` | **Flood of events** | 10,000 events pushed into the queue at once. The GUI handles them all, and no single `after()` tick takes more than 50 ms (the window doesn't freeze) |
| G11.3 | Window smoke test | A real Tk window is created and driven with `update()`. After simulated events, the peer list contains the right names, the progress bar shows the right value, and Send/Download call the right Node method (checked with a fake Node) |
| G11.4 `[race]` | Thread rule enforced | A test patches Tk widget methods to assert they're called from the main thread, then runs a full multi-source download. Zero violations |
| G11.5 `[fault]` | Closing during a transfer | Closing the window during a download stops the node cleanly: `BYE` is sent, no thread is left behind, and there's no traceback |
| G11.7 | Switching the speed | Full speed starts with the first waiting event, stays on during a download, and ends 2 s after the last work and when the window closes. Windows itself confirms the setting. If a system can't do it, the window works as before |
| G11.6 | Manual checklist | Resize the window, use a long chat, use 10 peers, use 5 transfers. The checklist is signed off by someone who didn't write the GUI |

**Exit criteria:** G0–G11 pass 5 times in a row, G11.7 included, and G11.6 is signed off.

---

### P11b: The new window (L) · C
The look was agreed on 2026-12-27: the "cable version" in soft yellow. The idea: **a file is a grid of squares, one per piece, and a cable runs from every person who sends to that file.** So the window shows the parallel download itself. The network code, protocol, Node API and events don't change.

**What it shows, and where the data comes from**
| Part | Rule |
|---|---|
| People | A yellow panel like a patch panel. Everyone gets a port and a wire colour in the order they join: blue, orange, green, brown, then the same four with white stripes. From the ninth person on: grey. The initials are always there, so nobody has to rely on colours. The empty port is "Connect to a computer" |
| Cables | A cable reaches the file while that person sends pieces of the file on the screen. It is thicker for a faster person. If a person leaves, the cable goes and the port stays empty. A person who isn't sending has a short, loose cable |
| Squares | `per_peer` in `transfer_progress` says how many pieces each person has sent, not which. So the squares are filled **in the order in which pieces arrive**, not by their place in the file. A file with more than 240 pieces shows several pieces per square |
| Moving pieces | A piece starts to move only after a real piece has arrived, so the animation never shows something that didn't happen. At most 3 per person at once. None if Windows is set to show no animations |
| Speed of a person | the pieces of the last 2 seconds |
| Chat | One conversation with everyone and one with each person, instead of one mixed list. Unread messages are counted |
| Speed page | The downloads since the program started (`transfer_done`): average MB/s by the number of people who sent at least one piece |
| Yellow | always "you": your messages and your files |

**Tasks** (in this order; the program works after each one)
- [x] Split `gui.py`: move `GuiState` to `state.py`. Nothing else changes, and all G11 tests pass as they are
- [x] `theme.py` and `cables.py`, and in `state.py`: conversations, squares in order of arrival, speed per person, downloads for the speed page
- [x] `widgets.py` and the new main window: panel, cables, squares, files, chat, light and dark, small windows from 800 × 600
- [x] Connect from the window. `own_addresses()` moves from `bench/netcheck.py` to `app.py`, so the window can show this computer's address
- [x] `profile.py`, `start.py` and `main.py`: the start pages
- [x] Speed page and settings page
- [x] Our font, the logo as window icon, the colour of the title bar. Without them (other systems, missing files) the window uses what is there
- [x] README: new pictures and the start without `--name`
- [x] *(added 2026-12-27, approved by the user)* A folder of its own for a second window, a lock on every node's folder, and the words for a waiting download

**Gate G11, new tests** (G11.1–G11.7 stay. G11.1 and G11.3 expect conversations instead of one mixed chat; no limit changes)
| ID | Test | Pass criteria |
|---|---|---|
| G11.8 `[edge]` | Squares and speeds | 1,000 random progress sequences with a fixed seed, with files of 0, 1, 240, 241 and 5,000 pieces: the squares of each person always match `per_peer`, a filled square never changes its colour, and a finished file has no empty square |
| G11.9 `[edge]` | Cables | For every combination of senders among 8 people: no two cables cross, every cable ends at the right port, and a moving piece starts at the person, ends at the file and never jumps |
| G11.10 `[race]` | Conversations | 5,000 random events with a fixed seed: every message is in exactly the right conversation, and the unread counts are exact. If the chosen person leaves while a message is being typed, it is sent to nobody else |
| G11.11 `[bad-input]` | Profile | No file, half a file, wrong types, a name that is too long, an unknown field, a folder that can't be written: always a clear message or the start page, never a traceback. If saving fails halfway, the old profile is still complete |
| G11.12 `[fault]` | Start pages | In a real window with real nodes: create a profile and join; an address without an answer shows a message, and the window doesn't freeze meanwhile; start as the first person; welcome back; `--name` skips the pages |
| G11.15 `[fault]` | Two windows on one PC | Two real programs started with only `--ui gui` use different folders, profiles, logs and ports. When the first one is killed, its folder is free again. Two programs with the same `--dir`: the second one ends with exit code 1 and a clear message, and the first one goes on |
| G11.16 | Waiting is visible | While a download waits, the window says so and keeps showing the pieces that are here; with the next piece, or at the end, the words change |
| G11.13 `[stress]` | **Animation and load** | A real download from 3 people with 2,000 pieces, 10 people in the panel and 500 chat messages at the same time: no tick and no animation step takes more than 50 ms, and the file is correct |
| G11.14 | Readable | Every pair of text and background colour in light and dark has a contrast of at least 4.5:1. At 800 × 600 with the longest names, no text or button is cut off or covered. Without the font files, the window opens with Segoe UI |

G11.6, the checklist for a person, is done **once, on the new window**, with these additions: light and dark, 100 % and 150 % screen scaling, and a comparison with the agreed design.

**Exit criteria:** G0 and G11 pass 5 times in a row, G1–G10, G12 and G13.7 pass once, G11.6 is signed off, and a race check on the new threaded code finds nothing.

---

### P12: Benchmarks and charts (M) · C, with B
**Tasks**
- [x] `bench/make_files.py`: random files of 10, 50, 100, 250 and 500 MB (fixed seed, so every machine gets identical files)
- [x] `bench/launch.py`: start N nodes as subprocesses with separate ports and folders, and **always** stop them afterwards (even after an error or Ctrl+C)
- [x] `bench/run_matrix.py`: for each (mode × size × sources × repeat): seed sources → download → write a CSV row (§12); delete the downloaded file between runs
- [x] `bench/rtt_test.py`: 100 ACK round trips with the network idle, and again during a 500 MB download
- [x] `bench/plot.py`: the charts in §12
- [x] `--quick` mode: tiny files, 1 repeat, finishes in under 1 minute (used by the gate)
- [x] Run the full grid on one PC (limited and unlimited)
- [x] `tests/test_p12_bench.py`

**Gate G12**
| ID | Test | Pass criteria |
|---|---|---|
| G12.1 | Quick run | `run_matrix --quick` produces `throughput.csv` and `rtt.csv` with **exactly** the §12 columns in order. Every row has `verified=True` and no empty fields |
| G12.2 | CSV validator | A validator rejects a renamed column, a missing column, a non-numeric duration and `verified=False`, and accepts a correct file |
| G12.3 | Metric maths | `plot.py`'s calculations of throughput, speedup S(n) = T(1)/T(n), efficiency, mean and standard deviation match hand-calculated values on synthetic data |
| G12.4 `[leak]` | **Launcher cleanup** | After a normal run, after a run with a forced exception, and after a simulated Ctrl+C: no stray Python node processes and no benchmark ports left in use |
| G12.5 `[perf]` | Limit sanity check | In limited mode, measured throughput never exceeds `num_sources × limit × 1.1`. If it does, the limiter is broken and the run is marked invalid |
| G12.6 | Repeatable | The same limited configuration run twice: the means are within ±15% of each other |
| G12.7 | Charts | All 5 PNGs from §12 are produced from the quick CSVs, with axis labels and units |

**Exit criteria:** G0–G12 pass. The full benchmark grid has been run on one PC, and its CSVs and charts are committed in `results/`.

---

### P13: Multi-laptop tests, demo and report (M) · everyone
**Tasks**
- [ ] Create the git repo and the GitHub repo; every member clones it and gets a green `py -m tests.run_gate`
- [ ] Laptops: same Python version; allow Python in Windows Firewall (Private network); all on the same Wi-Fi or hotspot
- [x] `bench/laptops.py`: the benchmark for several laptops (§12), tested on one PC (G13.7)
- [ ] Repeat the key benchmarks across machines (1–3 sources, a few sizes) with `setup=multi-pc`
- [ ] Demo script: start → discovery → chat → share → parallel download with progress → kill a source mid-transfer → recovery → checksum OK
- [ ] Report: design, protocol, concurrency model, results with charts, discussion (bottlenecks, where speedup stops), limitations (no encryption or authentication, LAN only, no partial sharing)
- [x] README: install, run, test, benchmark

**Gate G13 (final acceptance)**
| ID | Test | Pass criteria |
|---|---|---|
| G13.1 | Network check | A `bench/netcheck.py` script on each laptop connects to every other laptop in both directions. All pairs succeed |
| G13.2 `[fault]` | Cross-machine discovery and crash | 3+ laptops form a full mesh. Pulling one laptop's Wi-Fi gets it marked unreachable within `PEER_TIMEOUT_S` on the others |
| G13.3 | Cross-machine parallel download | A 250 MB file from 2–3 laptop sources: correct SHA-256, and every source served chunks |
| G13.4 `[fault]` | Recovery across machines | One source laptop's node is killed at 50%. The download completes correctly |
| G13.5 | Demo rehearsal | The full demo script runs start to finish **twice in a row** with no restart or fix in between |
| G13.6 `[stress]` | **Final regression** | The whole suite, G0–G12, passes **3 times in a row** on the final code, on two different machines |
| G13.7 `[fault]` | Benchmark for several laptops | On one PC, with source programs as separate processes: `measure 2 --quick` gives complete rows with `setup=multi-pc`, and each run uses exactly the sources and limits it should. A run in which a source failed is measured again. If a laptop is lost, both sides end with an error and `results/` stays unchanged. Charts never mix the two setups |

**Exit criteria:** G13 passes. The report and README are complete.

---

## 11. Testing strategy and phase gates

### The gate rule
**No phase starts until the previous phase's gate is green.** A gate is green when, on the phase's final code:
1. **All tests of this phase and every earlier phase pass** (regression). A change in P7 must not break P3.
2. **They pass repeatedly**: the full suite 5 times in a row, with race and timing tests repeated as each phase's exit criteria say. A test that fails 1 time in 10 is a real bug (usually a race condition), not bad luck.
3. **Warnings are errors**: `-W error::ResourceWarning` makes an unclosed socket or file fail the test.
4. **No leaks**: every integration test runs inside `ThreadLeakCheck`. Threads still alive 2 s after the test fails it.
5. **The exit criteria are met**, and the result is recorded in the **gate log** below.

If a gate test fails, **fix the code, not the test.** A test may only change if the specification itself was wrong, and then this document is updated first (§2 rule 9).

### When to run what
| When | Command | What runs |
|---|---|---|
| While coding, before every commit | `py -m tests.run_gate --fast` | The whole suite once, skipping tests marked `slow` |
| **After finishing any feature** (any task checkbox) | `py -m tests.run_gate` | The whole suite once, including slow tests |
| **Before merging a phase / starting the next one** | `py -m tests.run_gate --repeat 5` plus that phase's extra repeats | Full gate; record the result in the gate log |
| Final acceptance | `py -m tests.run_gate --repeat 3` on two machines | G13.6 |

### Test infrastructure (built in P0; `local_cluster` and `count_open_sockets` in P2)
**`tests/run_gate.py`**
- Runs every `tests/test_*.py` with warnings as errors.
- Applies a per-test timeout, 60 s by default. A hung test fails, and the runner prints every thread's stack.
- `--repeat N` runs the whole suite N times and stops at the first failure.
- `--fast` skips tests marked `@slow`.
- `--only G7` runs one gate's tests.
- Prints a summary that can be pasted into the gate log.

**`tests/helpers.py`**
| Helper | What it does |
|---|---|
| `wait_until(cond, timeout, msg)` | Checks `cond()` every 10 ms. Raises `TimeoutError(msg)` on timeout. **Use this instead of `time.sleep` to wait for something** |
| `local_cluster(n, tmp, settings=FAST, hooks=None)` | Context manager: starts *n* nodes on `127.0.0.1` with port 0 (the OS picks free ports) and separate temporary folders, waits for the mesh, and **always** stops every node at the end |
| `FAST` | A `Settings` with short timeouts: ping 0.2 s, peer timeout 0.8 s, handshake 1 s, chunk timeout 1 s, WHO_HAS wait 0.3 s |
| `make_random_file(path, size, seed)` | Writes a reproducible random file |
| `sha256_file(path)` | Independent hash, used to check results |
| `ThreadLeakCheck()` | Context manager: records the threads present before the test and fails if new ones are still alive 2 s after it |
| `count_open_sockets(node)` | Number of sockets a node holds, for the leak and duplicate-connection tests |
| `@slow` | Marks a test as skipped under `--fast` |

**`peersync/test_hooks.py`: fault injection**

A `TestHooks` dataclass that tests pass into a `Node`. **Every field defaults to off, and normal runs pass `None`**, so hooks can never fire in real use.

| Hook | Used by | Effect |
|---|---|---|
| `pause_pong` | heartbeat | stops answering PING while keeping the socket open |
| `delay_per_chunk_s` | chunk_server | waits this long before sending each chunk |
| `corrupt_chunk_indices` | chunk_server | flips a byte in these chunks |
| `corrupt_probability`, `seed` | chunk_server | corrupts a random fraction of chunks, reproducibly |
| `wrong_index`, `wrong_length` | chunk_server | sends a mislabelled or wrong-sized chunk |
| `drop_connection_after_n_chunks` | chunk_server | closes the data connection after *n* chunks |
| `freeze_after_n_chunks` | chunk_server | stops replying after *n* chunks, keeping the socket open (with a way to unfreeze it later, for G8.8) |

### Rules for writing tests
- **Never use `sleep` to wait for something to happen.** Use `wait_until`. Sleeping makes tests slow *and* unreliable.
- **Every blocking call has a timeout**, including socket reads, `queue.get` and `thread.join`.
- **Random data uses a fixed seed**, printed on failure, so the failure can be reproduced.
- **Tests are independent**: port 0, temporary folders, no shared global state, any order.
- **Every node a test starts is stopped**, even when the test fails (use `local_cluster` or `addCleanup`).
- **Each test checks one behaviour, with an exact expected result.** Write "exactly 800 messages", not "at least one".
- **Timing thresholds come from this plan.** If one is too strict on a slow laptop, change it here by agreement. Don't loosen it quietly in the test.
- **Test file names**: `tests/test_p<phase>_<area>.py`. Each test's docstring starts with its gate ID, for example `"""G7.2: proof of real parallelism"""`.

### Gate log
Record every gate result here. A phase is closed only when its row shows ✅.

| Gate | Date | Commit | Run by | Command | Result | Notes |
|---|---|---|---|---|---|---|
| G0 | 2026-12-25 | none (repo created in P13) | Claude | `run_gate --repeat 5` | Tests PASS 5/5; **not closed** | Python 3.15.2, one PC. Open: teammates' installs |
| G1 | 2026-12-25 | none (repo created in P13) | Claude | `run_gate --repeat 5` | ✅ PASS 5/5 (ran=60 failures=0 errors=0 skipped=0) | G1.3's smaller 1–7 byte stream approved by the user |
| G2 | 2026-12-25 | none (repo created in P13) | Claude | `run_gate --only G0 --repeat 5`, the same for G1 and G2, run side by side | ✅ PASS 5/5 each (ran=46 + 14 + 22 = 82, failures=0 errors=0 skipped=0) | 26/26 deliberate bugs caught |
| G3 | 2026-12-25 | none (repo created in P13) | Claude | `run_gate --only G0 --repeat 5`, the same for G1, G2 and G3, plus `--only G3.2 --only G3.3 --repeat 20`, all side by side | ✅ PASS 5/5 each (ran=46 + 14 + 22 + 26 = 108, failures=0 errors=0 skipped=0); races 20/20 | 28/28 deliberate bugs caught |
| G4 | 2026-12-25 | none (repo created in P13) | Claude | `run_gate --only G0 --repeat 5`, the same for G1–G4, side by side; then `--only G3.2 --only G3.3 --repeat 20`, `--only G2.9 --only G2.12 --repeat 10`, `--only G4.1 --only G4.4 --repeat 10` | ✅ PASS 5/5 each (ran=46 + 14 + 32 + 27 + 16 = 135, failures=0 errors=0 skipped=0); races 20/20, 10/10, 10/10 | Race review of P2–P4: races found and fixed in the core, with new tests in G2.12 and G3.8. 27/27 deliberate bugs caught |
| G5 | 2026-12-25 | none (repo created in P13) | Claude | `run_gate --only G0 --repeat 5`, the same for G1–G5, side by side; then `--only G5.7 --only G5.9 --repeat 10` | ✅ PASS 5/5 each (ran=46 + 14 + 32 + 27 + 16 + 22 = 157, failures=0 errors=0 skipped=0); races 10/10 | 25/25 deliberate bugs caught |
| G6 | 2026-12-25 | none (repo created in P13) | Claude | `run_gate --only G0 --repeat 5`, the same for G1–G6, side by side | ✅ PASS 5/5 each (ran=46 + 14 + 32 + 27 + 16 + 22 + 24 = 181, failures=0 errors=0 skipped=0) | 28/28 deliberate bugs caught |
| G7 | 2026-12-26 | none (repo created in P13) | Claude | `run_gate --only G0 --repeat 5`, the same for G1–G6, side by side; then `--only G7 --repeat 5`; then `--only G7.2 --only G7.3 --only G7.4 --repeat 10` | ✅ PASS 5/5 each (ran=46 + 14 + 32 + 27 + 16 + 22 + 24 + 14 = 195, failures=0 errors=0 skipped=0); timing tests 10/10 | 22/22 deliberate bugs caught. Measured once: 3.21 s with 1 source, 1.13 s with 3 (2.85× faster) |
| G8 | 2026-12-26 | none (repo created in P13) | Claude | `run_gate --only G0 --repeat 5`, the same for G1–G6, side by side; then `--only G7 --repeat 5`; then `--only G8 --repeat 5` next to G8.9: `--only G8.1`, `G8.6` and `G8.8`, each `--repeat 20` | ✅ PASS 5/5 each (ran=46 + 14 + 33 + 27 + 16 + 22 + 24 + 14 + 19 = 215, failures=0 errors=0 skipped=0); G8.9 20/20 each | 27/27 deliberate bugs caught. The first gate run failed in G3.5. Fixed: the accept loop spun on a closed listener, and the test counted a harmless late dial. Also fixed: a P2 race in `stop()` |
| G9 | 2026-12-26 | none (repo created in P13) | Claude | `run_gate --only G0 --repeat 5`, the same for G1–G6, side by side; then G7 and G9 side by side; then G8 next to `--only G8.1`, `G8.6` and `G8.8`, each `--repeat 20`; then `--only G7.2 --only G7.3 --only G7.4 --repeat 10` | ✅ PASS 5/5 each (ran=46 + 14 + 33 + 27 + 16 + 22 + 24 + 14 + 21 + 11 = 228, failures=0 errors=0 skipped=0); G8.9 20/20 each; G7 timing 10/10 | 53/53 deliberate bugs caught (21 in P9, 32 in P2 and P8). Includes ADR 0009: 2 requests in flight |
| G10 | 2026-12-26 | none (repo created in P13) | Claude | `run_gate --only G0 --repeat 5`, the same for G1–G6, side by side; then G7 and G9 side by side; then G8 and G10 side by side | ✅ PASS 5/5 each (ran=46 + 14 + 33 + 27 + 16 + 22 + 24 + 14 + 21 + 11 + 19 = 247, failures=0 errors=0 skipped=0) | 31/31 deliberate bugs caught. `--ui gui` follows in P11 |
| Audit of G0–G10 | 2026-12-26 | none (repo created in P13) | Claude | As G10, but G2 was run again on its own; then `--only G3.2`, `G3.3`, `G8.1`, `G8.6` and `G8.8`, each `--repeat 20`; then `--only G7.2`, `G7.3` and `G7.4`, each `--repeat 10`; then every gate once on Python 3.10.11 | ✅ PASS 5/5 each (ran=46 + 15 + 34 + 28 + 18 + 23 + 26 + 18 + 21 + 11 + 19 = 259, failures=0 errors=0 skipped=0); 20/20 and 10/10 each | 12 new tests. G2 first failed 1 run because of a mistake in a new test, then passed 10/10. On 3.10, all pass except the `tkinter` import, which the portable Python used here doesn't include |
| G11 | 2026-12-26 | none (repo created in P13) | Claude | `run_gate --only G0 --repeat 5`, the same for G1–G3 and then G4–G6, side by side; then G7 and G9; then G8 and G10; then `--only G3.2`, `G3.3` (20 times) and `G3.12`, `G7.2`, `G7.3`, `G7.4` (10 times). After the last change, which was in the window only: G0, G10 and G11, each `--repeat 5`, and the full suite once | Automatic tests PASS 5/5 each (ran=46 + 15 + 35 + 34 + 18 + 24 + 26 + 18 + 21 + 11 + 19 + 27 = 294, failures=0 errors=0 skipped=0); 20/20 and 10/10. **Not closed: G11.6 (checklist) is open** | G11 first failed 1 run in G11.2 (51.8 ms, limit 50): Windows 11 slows down and interrupts background programs on battery. Fixed in the window, limit unchanged: full speed while there is work (G11.7), and cards of old downloads are reused. After that, the flood passed 20 of 20 in the situation where 5 of 16 had failed. **2026-12-27: G11.2 failed again** (64 ms) next to other gates and a busy browser. Measured in 12 runs: 1 of 6 failed with the browser alone, 5 of 6 with other gates as well; our own work per tick was at most 36 ms, the rest was other programs using the processor. Test and limit unchanged: run G11 alone, with other programs closed |
| G12 | 2026-12-26 | none (repo created in P13) | Claude | `run_gate --only G0 --repeat 5`, the same for G1–G3 and then G4–G6, side by side; then G11; then G12; then G7 and G9; then G8 and G10. `bench.run_matrix`: all experiments, 5 repeats, one PC | ✅ PASS 5/5 each (ran=46 + 15 + 35 + 34 + 18 + 24 + 26 + 18 + 21 + 11 + 19 + 27 + 29 = 323, failures=0 errors=0 skipped=0). Results and charts are in `results/` (committed in P13) | 51/51 deliberate bugs caught, one of them only on Python 3.10, where it matters. 500 MB with 4 sources: 3.97× as fast with 5 MB/s per source, 1.46× without a limit. G12 was run 5 more times after the last corrections: 5/5. E7: 2 requests in flight are 37% faster than 1, so 2 stays (ADR 0009). E1, E5, E6 and E7 were measured again, on battery at full speed: the first results mixed mains and battery power, and Windows had slowed the programs down |
| G11, new window (P11b) | 2026-12-27 | none yet | Claude | G0–G10 and G13 once, in three lanes; G12 once, alone. After the last changes, which were in the window only: `run_gate --only G0 --repeat 5`, then `--only G11 --repeat 5`, alone | Automatic tests PASS: G0 5/5 (ran=46), G11 5/5 (ran=60), the others once (ran=15 + 35 + 34 + 18 + 24 + 26 + 18 + 21 + 11 + 19 + 29 + 20), failures=0 errors=0 skipped=0. **Not closed: G11.6 (checklist) is open** | 61/61 deliberate bugs caught. Race check of the new threaded code: nothing found. The window tests also pass on Python 3.10.11 with Tk 8.6 (this PC has Tk 9.0); G0–G10, G12 and G13 were not run there. Real run: 200 MB from two other programs at 25 MB/s each: 50.7 MB/s, 100 pieces from each, slowest tick 10.8 ms |
| G13 | 2026-12-27 | none yet | Claude | `run_gate --only G13 --repeat 5` next to `--only G0 --repeat 5`; then `--only G12 --repeat 5`; then G11 once; then G1–G10 once, in three lanes; G5 again `--repeat 5` after its fix | **Open.** G13.7 and the program for G13.1 are tested on one PC: G13 PASS 5/5 (ran=20 failures=0 errors=0 skipped=0), G0 5/5 (46), G12 5/5 (29), G1–G11 PASS once each | 57/57 deliberate bugs caught. G13.1–G13.6 need the laptops. **G5 first failed:** a G5.7 test hung. Cause: the test stopped reading after 100 answers; if these overtook the last large messages, the sender waited for ever (54 of 362 runs under load). Fixed in the test, which now also requires all 20 messages: 0 of 2,066 failed |
| Three fixes after an audit | 2026-12-27 | none yet | Claude | All gates once: G0 + G1 + G3, G2 + G4 + G13, G5 + G6 and G8 + G10 side by side; then G7 and G9; then G12; then G11. Then `--only G5.7`, `--only G7.7 --only G7.12` and `--only G13.1`, each `--repeat 10` | G0–G10, G12 and G13 PASS (ran=95 + 74 + 51 + 40 + 20 + 11 + 29 = 320, failures=0 errors=0 skipped=0); 10/10 each. **G11 FAIL (ran=60 failures=1): G11.13** | 4 new tests, 14/14 deliberate bugs caught. Fixed: a source behind a firewall is reported as such (G7.12); a deleted or edited file isn't offered any more (G5.7, G7.7). Tested for the first time: `own_addresses()` (G13.1). **G11.13 is open:** slowest tick 97 ms, limit 50. Not caused by these fixes: on battery it failed 4 of 4 with them and 4 of 4 without. Before the commit, all gates once more, on battery: G0–G10, G12 and G13 PASS; G11 FAIL (ran=60 failures=2): G11.2 66 ms and G11.13 80 ms. To do: run it on mains power with other programs closed |
| Wait and continue, second window (P8, P11b) | 2026-12-28 | none yet | Claude | G0–G10 and G13 once, in three lanes; G12 once, alone; G11 once, alone. Also `--only G0` and `--only G8`, each `--repeat 5`; `--only G8.1`, `G8.6`, `G8.8` and `G8.10`, each `--repeat 20`; `--only G11.15 --only G11.16 --repeat 5` | All gates PASS (ran=46 + 15 + 35 + 34 + 18 + 25 + 26 + 20 + 29 + 11 + 19 + 65 + 30 + 21 = 394, failures=0 errors=0 skipped=0); 5/5 and 20/20 each. **G11 did not reach 5 of 5:** in an earlier run G11.2 needed 53 ms for one tick (limit 50) | Reason: in the test with two PCs, the Wi-Fi of the downloading PC was off for about a minute and the download failed. 25/25 deliberate bugs caught. Race check of the new code: nothing found. Also tested on Python 3.10.11. G6.8 now measures when the source is given up, with the same limit, because the download itself may wait longer. Benchmarks: a run that lost all its sources fails at once (G13.7 found this). G11.2 and G11.13 still depend on what else the PC is doing: with a browser and an editor open, the version before this change was over 50 ms in 2 of 4 runs of G11.13, and this one too. On Python 3.10, `test_place_on_the_screen` fails if another window test ran before it, also before this change |

---

## 12. Benchmark plan and CSV format

### Experiments
| ID | Variable(s) | Fixed | Metric | Purpose |
|---|---|---|---|---|
| E1 | sources ∈ {1,2,3,4}, size ∈ {10,50,100,250,500} MB | unlimited | time, MB/s | real throughput (one PC: CPU/disk bound) |
| E2 | the same grid | upload limit 5 MB/s per source | time, MB/s, speedup | **throughput vs peers and vs size** (instructor's condition) |
| E3 | sources with limits {2, 5, 10} MB/s | 250 MB | chunks served per peer | shows dynamic load balancing |
| E4 | kill 1 of 3 sources at 50% | 250 MB | completed? extra time | fault tolerance |
| E5 | idle vs during a 500 MB download | 3 peers | message RTT (ms) | concurrency: chat stays responsive |
| E6 | chunk size ∈ {256 KiB, 1 MiB, 4 MiB} *(optional)* | 3 sources, 250 MB | MB/s | choice of chunk size |
| E7 | requests in flight per source ∈ {1, 2} | 3 sources, 250 MB | MB/s | keep 2 only if faster (ADR 0009) |

Repeat each configuration **5 times**. Report mean ± standard deviation. Record the machine setup (`single-pc` / `multi-pc`, Wi-Fi or Ethernet).

**Derived metrics:** throughput = size_MB / duration_s · speedup S(n) = T(1)/T(n) · efficiency E(n) = S(n)/n.

### `results/raw/throughput.csv` (fixed columns, don't rename)
```
run_id,timestamp,setup,mode,file_size_bytes,chunk_size,num_sources,upload_limit_bps,repeat,duration_s,verify_s,throughput_MBps,chunks_per_peer,peer_failures,verified
```
`chunks_per_peer` holds a JSON string such as `{"a1b2":40,"c3d4":35,"e5f6":25}`. `mode` is `unlimited`, `limited`, `hetero` or `fault`.

Details of the values:
- `run_id` starts with the experiment: `E2-20261226-211002-021`. For E7 it also has the number of requests in flight (`E7-1-…`, `E7-2-…`), which has no column of its own.
- `upload_limit_bps` is one number for all sources, and 0 means no limit. In `hetero` mode it is a JSON string like `chunks_per_peer`, with the limit of each source.
- `peer_failures` is the total number of bad answers and lost connections.
- A download that has to wait because all its sources are lost (`transfer_waiting`) doesn't count: the run fails at once, because the pause would be measured as download time.
- E4 uses 5 MB/s per source, so it can be compared with the same run in E2.

Measuring conditions: the sources are separate processes. The experiments take turns, so all of them run once, then all a second time, and so on. In experiments with a limit, `UPLOAD_BURST_S` is 0.02, or the head start of 0.1 s would look like a higher speed for small files. The benchmark asks Windows for full speed, and it stops if the power cable is plugged in or out, because the two conditions can't be compared.

### Several laptops (`setup=multi-pc`)
```
py -m bench.laptops measure 3               on the computer that downloads
py -m bench.laptops source 192.168.1.5      on each source laptop, with the address of that computer
```
- E1 and E2 with 1 to N laptops and 10, 100 and 250 MB, 5 repeats. The other experiments stay on one PC.
- Every laptop is started once and makes the test files itself (fixed seed, so they are the same everywhere). The measuring computer tells each one over a separate connection when to start and stop its node, and with which limit. So the experiments can take turns, which matters because the speed of Wi-Fi changes over time.
- With n sources, it is always the first n laptops that connected.
- If a source fails during a run, this run says nothing about n sources. It is thrown away and measured again, at most 3 times.
- The rows go to `results/raw/throughput.csv` only when everything is finished. Until then they are in `nodes/bench/`.

### `results/raw/rtt.csv`
```
run_id,timestamp,setup,condition,num_peers,seq,rtt_ms
```
`condition` is `idle` or `during_transfer`.

### Charts (`results/charts/`)
1. `throughput_vs_peers.png`: one line per file size (E2; E1 as a second panel)
2. `throughput_vs_size.png`: one line per source count
3. `speedup_vs_peers.png`: measured speedup plus an ideal y = x line
4. `chunks_per_peer.png`: stacked bars (E3)
5. `rtt_idle_vs_transfer.png`: box plot (E5)

If there are `multi-pc` results, charts 1–3 are drawn a second time with only those, as `…_multi_pc.png`. The two setups never share a chart or a mean.

---

## 13. Git workflow

**The repo is created at the end, in P13** (group decision, 2026-12-25). The rules below apply from then on.

- `main` always passes its tests. Work on branches named `p<phase>-<short-name>`, for example `p7-parallel-download` or `p11-gui`.
- Pull `main` before starting work every day; rebase or merge `main` into your branch before opening a PR.
- Keep PRs small, one task each. One teammate reviews before merging.
- Contract changes (§4–§8, §12) go in **their own PR**, which edits this document first.
- Commit messages: `P7: requeue chunk when worker connection drops`.

---

## 14. Risks

| Risk | Impact | Mitigation |
|---|---|---|
| The lab or campus Wi-Fi blocks PC-to-PC traffic (client isolation) | multi-laptop demo impossible | test early in P13; backup: phone hotspot or a small router |
| Windows Firewall blocks incoming connections | peers can't connect | allow Python on Private networks; document it in the README |
| A flat throughput-vs-peers graph (receiver's link or CPU is the bottleneck) | weak result | E2 with an upload limit for each peer; explain the bottleneck honestly in the report |
| Threading bugs (race conditions, deadlocks) | random failures | the lock rules in §7; one lock at a time; integration tests repeated several times |
| Tkinter freezes or crashes | demo fails | event queue plus `after()` only (§2 rule 5) |
| Merge conflicts between members | lost time | file ownership (§9), handler registration (§2 rule 3), small PRs |
| Integration left too late | broken final build | API stubs in P2; merge into `main` often |
| Large files run out of memory | crash | stream chunk by chunk; never read a whole file into memory |
| Timing tests (G7.2, G9.x) are flaky on a slow or busy laptop | blocked gate | run gates with other apps closed; if a threshold is really too strict, change it in §10 by agreement and note it in the gate log |
| Gate runs get slow as the suite grows | people skip them | `--fast` for commits, full runs per feature, repeats only at phase gates (§11) |

---

## 15. Decision log and open questions

### Decisions
| # | Decision | Choice | Reason |
|---|---|---|---|
| D1 | Networking library vs own code | **Own thin layer over `socket`** | It's the PDC content being graded, and fully explainable in the viva |
| D2 | Concurrency model | **`threading`** | Instructor asked for multi-threaded; works with Tkinter; socket I/O and `hashlib` release the GIL |
| D3 | UI | **CLI first, then Tkinter** | The core is testable without a GUI; the GUI is better for the demo |
| D4 | Topology | **Full mesh**, no forwarding | Simple for 2–8 nodes |
| D5 | Wire format | **Length-prefixed JSON header + raw binary payload** | Correct framing; no base64 overhead |
| D6 | File transfer | **Chunked, separate data connection per source** | Parallelism; chat isn't blocked |
| D7 | File ID | **SHA-256 of the manifest** (size, chunk size, file hash, chunk hashes) | Identical files share an ID → multiple sources; a wrong chunk list is rejected at once (ADR 0008) |
| D8 | Load balancing | **Workers pull from a shared queue** | Faster peers do more work automatically |
| D9 | Delay measurement | **RTT via ACK** | Clocks aren't synchronized |
| D10 | Chunk size | **1 MiB** (tune in E6) | Balance between request overhead and parallelism |
| D11 | Development environment | **One PC, several local nodes**; borrowed laptops for P13 | Easier to get than 3 computers |
| D12 | Duplicate requests for the last chunks | **Not for now** | Measure the speedup first (ADR 0010) |
| D13 | Look of the window | **Patch panel, cables and squares** (P11b), still only Tkinter | It shows the parallel download from several people, which is the core of the project |
| D14 | Sign-up | **A profile on this computer**, no account and no password | There is no server that could check a password, and authentication is out of scope (§1) |

The main decisions are explained in [docs/adr/](docs/adr/README.md), and the diagrams are in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

### Open questions (ask the instructor)
- [ ] Deadline, and what to submit (code, report, slides, demo video?)
- [ ] Is there a report template?
- [ ] Is single-PC benchmarking acceptable if the multi-laptop runs are limited?
