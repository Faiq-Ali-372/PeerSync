# ADR 0004: Length-prefixed frames with raw binary chunks

**Status:** Accepted  
**Date:** 2026-12-25

## Problem
TCP delivers a byte stream without message boundaries.

## Decision
Each frame is two 4-byte lengths, a JSON header, then raw payload bytes. Chunks travel only in the payload.

## Consequences
- Headers are readable, so debugging is easy.
- Chunk bytes are never converted to text. Base64 would add 33% to the network traffic; a base64-in-JSON round trip measured only 114 MB/s of CPU work.
- Lengths are checked before memory is allocated, so a false length can't exhaust memory (G1.5).

## Alternatives
**Base64 inside JSON** (simple but slow and bigger). **Fully binary headers** (slightly smaller, much harder to read).
