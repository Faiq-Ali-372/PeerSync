# ADR 0002: Use threads

**Status:** Accepted  
**Date:** 2026-12-25

## Problem
The instructor asked for multi-threaded work. A node waits on many sockets at once. Python's GIL lets only one thread run Python code at a time.

## Decision
Use `threading`, with one thread per connection and one per download source.

## Consequences
- Socket waits and hashing of large blocks release the GIL, so this work really overlaps. Measured: SHA-256 rose from 605 MB/s on 1 thread to 2,030 MB/s on 4.
- Shared data needs locks (plan §7).
- One thread per peer is fine for a small lab, not for hundreds of peers.

## Alternatives
**asyncio** (light, but one thread, so hashing would need extra threads anyway, and it mixes poorly with Tkinter). **multiprocessing** (avoids the GIL, but sharing the queue and progress costs more, and the GIL isn't our limit).
