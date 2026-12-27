# ADR 0010: No duplicate requests for the last chunks yet

**Status:** Accepted  
**Date:** 2026-12-25

## Problem
If the slowest source takes the last chunk, everyone waits for it. BitTorrent solves this by asking several peers for the final chunks.

## Decision
Leave this out. Look at the measured speedup first.

## Consequences
- The code stays simple, and each chunk is fetched exactly once in a normal run, as G7.1 requires.
- The worst wait is one chunk from the slowest source: about 0.5 s at 2 MB/s. That matters for small files, very little for 500 MB.

## Alternatives
**Add it now** (extra traffic and extra cases for a small gain).
