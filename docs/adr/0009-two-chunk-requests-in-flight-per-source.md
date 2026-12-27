# ADR 0009: Two chunk requests in flight per source

**Status:** Accepted and built (setting `REQUESTS_IN_FLIGHT`, default 2)  
**Date:** 2026-12-25

## Problem
With one request at a time, a source sits idle for one round trip between chunks.

## Decision
First build one request at a time. After P8 is green, add a setting for the number in flight, measure 1 against 2, and keep 2 only if it helps.

## Consequences
- Expected gain (calculated, not measured): about 5% on 1 Gbps Ethernet with a 0.5 ms round trip, and about 9% on 20 MB/s Wi-Fi with 5 ms.
- When a source fails, two chunks go back in the queue instead of one.
- **Changes the plan:** one new setting and one benchmark experiment.

## Result (measured 2026-12-26)
Three source processes and one downloader on one laptop, on battery. The networks are simulated: each request waits one round trip, and sending is paced.

| Case | File | 1 in flight | 2 in flight | Change |
|---|---|---|---|---|
| Localhost, no limit | 250 MiB, 6 runs each | 227 ± 13 MB/s | 333 ± 21 MB/s | +47% |
| Like 1 Gbps Ethernet (0.5 ms) | 250 MiB, 4 and 6 runs | 80 ± 5 MB/s | 92 ± 3 MB/s | +14% |
| Like Wi-Fi (20 MB/s, 5 ms) | 100 MiB, 6 runs each | 18.0 MB/s | 18.8 MB/s | +5% |
| Sources limited to 2, 5 and 10 MB/s | 100 MiB, 6 runs each | 14.8 MB/s | 14.9 MB/s | none beyond the noise |

The gain on localhost is larger than calculated because the source also reads and sends the next chunk while the downloader is still checking and writing the current one. So we keep 2.

## Alternatives
**Build it now** (harder to debug together with P7). **Bigger chunks** (the same gain, but coarser load balancing).
