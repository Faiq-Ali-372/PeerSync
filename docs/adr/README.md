# Architecture decision records

An ADR records one decision: the problem, what we chose, what it costs and what we rejected. When a decision changes, add a new ADR and mark the old one "Superseded" instead of rewriting it.

**Proposed** ADRs aren't part of the plan until the group accepts them.

| ADR | Decision | Status |
|---|---|---|
| [0001](0001-write-our-own-networking-layer-on-sockets.md) | Write our own networking layer on sockets | Accepted |
| [0002](0002-use-threads.md) | Use threads | Accepted |
| [0003](0003-full-mesh-with-separate-control-and-data-connections.md) | Full mesh, with separate control and data connections | Accepted |
| [0004](0004-length-prefixed-frames-with-raw-binary-chunks.md) | Length-prefixed frames with raw binary chunks | Accepted |
| [0005](0005-workers-pull-chunks-from-one-shared-queue.md) | Workers pull chunks from one shared queue | Accepted |
| [0006](0006-chunks-of-1-mib.md) | Chunks of 1 MiB | Accepted; review with experiment E6 |
| [0007](0007-features-plug-into-the-node.md) | Features plug into the node | Accepted |
| [0008](0008-file-id-protects-the-chunk-list.md) | File ID protects the chunk list | Accepted |
| [0009](0009-two-chunk-requests-in-flight-per-source.md) | Two chunk requests in flight per source | Accepted and built; measured in the ADR |
| [0010](0010-no-duplicate-requests-for-the-last-chunks-yet.md) | No duplicate requests for the last chunks yet | Accepted |

The measurements quoted here are explained in [ARCHITECTURE.md](../ARCHITECTURE.md) §5. Smaller decisions are in the log in DEVELOPMENT_PLAN.md §15.
