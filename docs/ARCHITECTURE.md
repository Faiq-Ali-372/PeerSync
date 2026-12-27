# PeerSync architecture

How the system is built and how it runs. The *reasons* are in the [decision records](adr/README.md). The exact *contracts* (message fields, Node API, events, locks) are in [DEVELOPMENT_PLAN.md](../DEVELOPMENT_PLAN.md) §4–§8 and are not copied here, so there is only ever one version to follow.

## 1. The network

Every computer runs the same program. There is no server.

```mermaid
graph LR
  A((Node A)) <-->|control| B((Node B))
  A <-->|control| C((Node C))
  B <-->|control| C
  D((Node D)) <-->|control| A
  D <-->|control| B
  D <-->|control| C
  A ==>|data: chunks| D
  B ==>|data: chunks| D
  C ==>|data: chunks| D
```

- **Control connection:** one per pair of nodes, always open. Carries chat, pings and file announcements.
- **Data connection:** opened by a downloader to each source, for one download only. A large file therefore can't block chat.

## 2. Inside one node

```mermaid
graph TD
  UI["UI: ui/cli.py, ui/gui.py, main.py, bench/"] --> APP["Assembly: app.py build_node()"]
  APP --> F["Features: discovery, heartbeat, messaging, manifest, file_store, chunk_server, downloader, rate_limit"]
  F --> CORE["Core: node.py, connection.py, events.py"]
  CORE --> WIRE["Wire: protocol.py, config.py, test_hooks.py"]
  CORE -. "events queue" .-> UI
```

Imports point down only (checked by test G0.3). The core reaches the UI only by putting events on a queue.

## 3. Joining the network

```mermaid
sequenceDiagram
  participant C as New node C
  participant B as Known node B
  participant A as Node A
  C->>B: HELLO
  B->>C: HELLO, then PEER_LIST (contains A)
  C->>A: HELLO
  A->>C: HELLO, then PEER_LIST
  Note over A,C: C is now connected to everyone
```

If a connection breaks without a `BYE`, for example because the Wi-Fi was gone for a moment, both nodes dial each other again up to 6 times, waiting 2, 4, 8, 16, 32 and 64 seconds. After a `BYE`, nobody does.

## 4. Parallel download

```mermaid
sequenceDiagram
  participant D as Downloader
  participant S1 as Source 1
  participant S2 as Source 2
  D->>S1: WHO_HAS(file_id)
  D->>S2: WHO_HAS(file_id)
  S1-->>D: HAVE
  S2-->>D: HAVE
  D->>S1: MANIFEST_REQUEST
  S1-->>D: MANIFEST (hash of every chunk)
  Note over D: hash of the MANIFEST must equal file_id
  par worker thread 1
    loop until every chunk is done
      D->>S1: CHUNK_REQUEST, until 2 are on their way
      S1-->>D: CHUNK_DATA for the oldest request
    end
  and worker thread 2
    loop until every chunk is done
      D->>S2: CHUNK_REQUEST, until 2 are on their way
      S2-->>D: CHUNK_DATA for the oldest request
    end
  end
  Note over D: check the whole file, rename .part, start serving it
```

What each worker thread does:

```mermaid
flowchart TD
  G{"2 requests on their way?"} -- no --> K{"A chunk to take?"}
  K -- yes --> R["Take it and request it from my source"]
  R --> G
  K -- "no, but I still wait for an answer" --> T
  K -- "no, others are still working" --> V["Wait: a chunk may come back"]
  V --> K
  K -- "no, all chunks are done" --> Z["Finished"]
  G -- yes --> T{"Next answer before the timeout?"}
  T -- no --> Q["Give my chunks back; this worker stops"]
  T -- yes --> H{"SHA-256 correct?"}
  H -- yes --> W["Write at index × chunk size"]
  W --> G
  H -- no --> P["Give the chunk to another source; count one failure for mine"]
  P --> X{"3 bad answers in a row?"}
  X -- yes --> Q
  X -- no --> G
```

**If all sources are lost**, the coordinator keeps the `.part` file and the list of missing chunks. Every 2 seconds it asks `WHO_HAS` again. After two answers in a row it starts new worker threads for the missing chunks only. It gives up 120 seconds after it started to wait, and each new chunk resets this limit. A source that was dropped for sending wrong data is never asked again.

## 5. Where the time goes

**The finished program** (2026-12-26): downloads of 500 MB on the development PC, on battery, every source in its own process, mean of 5 runs. All results are in [results/](../results), and the experiments are described in the plan §12.

| Sources | 1 | 2 | 3 | 4 |
|---|---|---|---|---|
| Each source limited to 5 MB/s (E2) | 5.0 MB/s | 10.0 MB/s | 15.0 MB/s | 19.8 MB/s |
| Speedup | 1.00 | 1.99 | 3.00 | 3.97 |
| No limit (E1) | 342 MB/s | 436 MB/s | 494 MB/s | 502 MB/s |
| Speedup | 1.00 | 1.27 | 1.44 | 1.46 |

With slow sources, the speed grows almost exactly with their number. Without a limit, the sources and the downloader share one processor, so the speedup soon stops.

**Before it was built**, a small test program measured whether the design could work. The decision records quote these numbers. Measured on the development PC (8 logical CPUs, Python 3.15.2, 2026-12-25; median of 5 runs, 256 MB held in memory). Sender and receiver shared one Python process, so the finished program, with separate processes, is faster.

| What | Result |
|---|---|
| SHA-256, 1 / 2 / 4 threads | 605 / 1,216 / 2,030 MB/s |
| Transfer + hashing over loopback, 1 MiB chunks, 1 / 2 / 3 / 4 sources | 226 / 415 / 511 / 519 MB/s |
| One source, chunk size 64 KiB / 256 KiB / 1 MiB / 4 MiB | 140 / 176 / 237 / 290 MB/s |

For comparison, 1 Gbps Ethernet carries at most about 118 MB/s of data, and laptop Wi-Fi is usually slower. So on a real network **the network link is the limit, not Python or hashing**. More sources help only while the sources' upload speed is the limit; once the downloader's own link is full, the speedup stops.

What PeerSync can't do is listed under [Limitations](../README.md#limitations) in the README.
