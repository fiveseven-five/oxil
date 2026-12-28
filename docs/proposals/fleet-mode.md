## The gap

Multi-seat operation is currently wired ad-hoc: each consumer keeps a seat-config file (model dir, port, mem budget, DFlash2 drafter, idle timeout) and hand-rolls wake-on-demand. Two failure modes observed on a 64 GB unified machine:

1. Co-residency of three seats (30B orch + 35B-A3B judge + 8B exec with drafters) exceeds wired memory and thrashes: one seat measured 0.3 tok/s while all three were hot.
2. Nothing coordinates eviction priority, so a burst task on a small seat can evict the long-running seat's cache.

## Proposal

A fleet config (oxil fleet seats.json): seat = model dir + port + memory budget + optional drafter + idle timeout + priority. The supervisor wakes seats on demand and, under memory pressure, evicts by ascending priority (with configurable pinning). This is mostly orchestration over the existing seat lifecycle, plus an RSS-aware scheduler.

## Context

- oxil v0.2.9, macOS arm64, Metal 4.
- Our seat file (de-facto spec): 30B orch @15 GB, 35B-A3B judge @10 GB, 8B exec + DFlash2 drafter @9 GB.
