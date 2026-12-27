# ADR 0001: Write our own networking layer on sockets

**Status:** Accepted  
**Date:** 2026-12-25

## Problem
The project needs peer connections, messages and chunk transfers. A library would hide the part the course grades.

## Decision
Use Python's `socket` module directly, with our own small protocol.

## Consequences
- Every line can be explained in the viva, and there are no dependencies.
- We must handle framing, timeouts and disconnects ourselves. Gates G1–G3 test them.

## Alternatives
**A P2P library** (less code, but less to show and harder to debug).
