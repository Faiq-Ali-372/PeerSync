# ADR 0006: Chunks of 1 MiB

**Status:** Accepted; review with experiment E6  
**Date:** 2026-12-25

## Problem
Small chunks balance load better and lose less on failure. Large chunks have less overhead.

## Decision
Use 1 MiB, as a setting that can be changed.

## Consequences
- Measured with one loopback source: 140 MB/s at 64 KiB, 237 at 1 MiB, 290 at 4 MiB.
- 1 MiB is already about twice as fast as 1 Gbps Ethernet, so 4 MiB would gain little on a real network and would balance load more coarsely.
- A 10 MB file has only about 10 chunks, so its load balancing is coarse.

## Alternatives
**256 KiB** and **4 MiB**, both compared in E6.
