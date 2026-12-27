# ADR 0005: Workers pull chunks from one shared queue

**Status:** Accepted  
**Date:** 2026-12-25

## Problem
Sources have different speeds. With a fixed equal split, the slowest source decides the finishing time.

## Decision
Put every chunk index in one thread-safe queue. One worker per source takes the next index whenever it is free.

## Consequences
- Fast sources automatically serve more chunks (G7.3).
- Recovery is simple: a failed chunk goes back in the queue (G8).
- A slow source can still hold the last chunk. See ADR 0010.

## Alternatives
**Equal split** (slow with mixed speeds). **Split by measured speed** (speeds change, and it needs extra logic).
