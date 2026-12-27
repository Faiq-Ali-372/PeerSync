# ADR 0003: Full mesh, with separate control and data connections

**Status:** Accepted  
**Date:** 2026-12-25

## Problem
Nodes must reach each other without a server, and a big transfer must not delay chat.

## Decision
Every node keeps one control connection to every other node. A download opens one extra data connection per source and closes it afterwards.

## Consequences
- Broadcast and private messages are one direct send, with no routing.
- Chat stays responsive during transfers (G7.4 tests it).
- Connections grow as n(n−1)/2: 10 for 5 nodes, 45 for 10, 4,950 for 100. Good for a lab, wrong for the internet.

## Alternatives
**Central server** (contradicts the proposal). **Partial mesh with forwarding** (scales further, but needs routing). **One connection for everything** (chat waits behind file data).
