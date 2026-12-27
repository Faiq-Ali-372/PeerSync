# ADR 0007: Features plug into the node

**Status:** Accepted  
**Date:** 2026-12-25

## Problem
Three people work on different features. If every feature edits `node.py`, their changes conflict.

## Decision
`node.py` knows no feature. `app.build_node()` creates the node and attaches each feature, and features register their own message handlers.

## Consequences
- Adding a feature is one line in `app.py`.
- Features can be tested separately.
- There is one extra file and one extra step when reading the code.

## Alternatives
**The node creates the features itself** (breaks the layer rule in plan §3).
