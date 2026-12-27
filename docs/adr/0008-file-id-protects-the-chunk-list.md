# ADR 0008: File ID protects the chunk list

**Status:** Accepted  
**Date:** 2026-12-25

## Problem
The downloader gets the list of chunk hashes from one source. The plan's file ID is the hash of the file content, so a wrong list is noticed only at the end. Until then, good sources look corrupt and get dropped.

## Decision
Make `file_id` the SHA-256 of the manifest's essential parts: file size, chunk size, whole-file SHA-256 and the list of chunk hashes, in one fixed format. The file name is left out. The downloader recomputes it as soon as the list arrives. The whole-file check at the end stays, as the proposal promises.

## Consequences
- A wrong list is rejected at once, and the list is requested from another source. After that, a failed chunk is always that source's fault.
- The extra cost is hashing a few kilobytes.
- The same file under two names still has the same ID, but only if both nodes use the same chunk size.
- The final check re-reads the file: about 0.8 s for 500 MB at the measured hashing speed. Benchmarks should report it separately from download time.
- **Changes the plan:** §3, §4, D7, `manifest.py`, gates G5.2 and G5.5, a new gate test for wrong lists, and a benchmark CSV column for the check time.

## Alternatives
**Keep the plan's ID and fetch the list again when several sources fail** (it guesses, and wastes downloads first). **Compare lists from two sources** (needs two sources and can't tell which is right).
