# OpenDDIL Tactical Agents (The Edge Brains)

This repository contains the autonomous agents that detect patterns in the `raw-sensor-stream` while disconnected from Central Command. 

**DO NOT add external database writes or HTTP Webhooks to these agents.** They must output exclusively to the `tactical-events` Redpanda topic to maintain DDIL resilience.

## Agent Architecture

We use two distinct processing frameworks, mapped to specific tactical needs:

### 1. Faust (`edge/edge_faust_detector.py` & `edge/faust_edge.py`)
* **Best for:** High-throughput, stateless stream processing and time-windowing.
* **Usage:** Tumbling averages and simple threshold detection. `faust_edge.py` specifically handles fast-twitch analytics for the "Hero" Demo scenario.

### 2. Restate (`edge/edge_restate_detector.py`, `hub/hub_restate_projector.py` & `hub/restate_hub.py`)
* **Best for:** Complex state machines, durable timers, and exactly-once execution that must survive container crashes and network drops.
* **Usage:** 
  * **Edge:** If a connection drops, `await ctx.sleep(45s)`. If the container reboots during those 45 seconds, Restate remembers the timer and wakes up exactly on time.
  * **Hub:** Projecting events into the local UI Read Model (CQRS) idempotently using `ctx.run` to guarantee exactly-once UI alerts.
  * **Demo:** `restate_hub.py` manages the durable Saga workflow for the "Hero" Demo scenario, updating local state and queueing ALCS API requests.

> **Note:** The demo orchestration, Toxiproxy network simulation, and React UIs are located in the `openddil-demo` repository.

## Running a unit on Quix Streams

A declared algorithm unit runs on Quix Streams in its own process, beside the
Faust host. The unit, its declaration and its outputs are the same on both; only
the host differs. element_bands is the first unit to run this way.

- **Entry point and image:** `edge/quix_edge.py`, built by `edge/quix/Dockerfile`
  (published as `quix-edge`, by the `build-quix-edge` job in `docker-build.yml`).
- **Env:** `KAFKA_BROKERS`, `OPENDDIL_EDGE_ID`, `ALGORITHMS_ENABLED`,
  `ALGORITHMS_DIR`, `ALGORITHM_PARAMS_JSON`, `ALGORITHMS_MEMORY_LIMIT_MI` and
  `ALGORITHMS_CPU_LIMIT_M`, read as the Faust host reads them.
  `ALGORITHMS_ENABLED` names the units this process runs. To move a unit, drop
  it from the Faust process's list and add it to this one's; a unit on both
  hosts writes its outputs twice.
- **Consumer group:** `openddil-quix-<OPENDDIL_EDGE_ID>`, reading from the
  earliest offset when the group has none, as the Faust host does.
- **State is memory-only for now.** A restart starts each unit empty. A unit
  declaring durable or mixed state, or one that needs the windows-topic
  coordination (`window` and `element_window` outputs), is refused at startup,
  naming the unit.
- **Outside the image:** the library is an optional extra. Running
  `edge/quix_edge.py` from a checkout needs `pip install '.[quix]'` (or
  `uv sync --extra quix`); a plain install leaves the library out.

## Dynamic Configuration

The tactical agents use a data-driven architecture powered by Pydantic. 
All topics, thresholds, and sensor configurations are defined in `config.yaml` and validated via `config.py`.
* Hardcoded thresholds and topics have been removed.
* Agents dynamically pull configuration based on the CloudEvent type they process.

## Faust Tables — the partition-count invariant (READ BEFORE ADDING A TABLE)

Every `app.Table(...)` declaration in the edge faust app **must use the same
`partitions=N` as the source topic the agents consume.** Today
`raw-sensor-stream` has 1 partition, so every Table declares `partitions=1`.

### Why the trap is invisible until it triggers

Faust requires `source_topic.partitions == changelog_topic.partitions` so
per-partition state stays co-located on the same consumer. **It enforces
this strictly only when an app has more than one Table.** With a single
Table, a mismatch can sit latent for arbitrarily long without crashing —
faust-edge ran 13 hours stable with `asset_state` declared `partitions=8`
against a 1-partition source. Adding the Phase 5 prognostics Table flipped
Faust into strict mode and both agents (the existing `process` and the new
`prognostics_process`) crash-looped with `PartitionsMismatch`. The bug had
been there the whole time; adding the second Table just made it visible.

### What to do when you add `app.Table(...)` #3 (or change the source's partitions)

- Set `partitions=` to match `raw-sensor-stream`'s current partition count.
  If you don't know it, run
  `docker compose exec redpanda-edge rpk topic describe raw-sensor-stream --print-partitions`.
- If you need higher parallelism, re-partition the **source topic** first
  and update **every** Table in the app in the same change. There is no
  per-Table partition count — they all align with the source or nothing
  works.
- If you change the partition count of an existing Table, the existing
  changelog topic on the broker will keep its old partition count and
  Faust will refuse to start. Delete the stale changelog
  (`rpk topic delete openddil-edge-<table-name>-changelog`) so Faust
  recreates it with the new count.

Both current Tables (`asset_state`, declared in `algorithms/posture/unit.yaml`, and
`prognostics_accumulators`, declared in `algorithms/wear/unit.yaml` and built by `edge/algorithm_runtime/runner.py`) point back to
this section in their inline comments.

## Changelog lag is NOT table-recovery state (READ BEFORE FILING A BUG)

`rpk group describe openddil-<edge>` lists this app's changelog topics with
`CURRENT-OFFSET -` and a lag equal to the whole log — millions of records:

```
openddil-edge-01-asset_state-changelog               -   3656567  365656
openddil-edge-01-prognostics_accumulators-changelog  -   3656566  365656
```

**That is normal and means nothing about whether Tables recovered.** Faust
rebuilds a Table from its changelog through a separate recovery path that
does not commit offsets on the app's consumer group, so the group's view of
those partitions stays at "never consumed" no matter how healthy recovery
was.

**Read as a defect on 2026-09-07**, and it was wrong in a costly direction:
a fleet-wide accumulator reset was inferred from it, a fix was scheduled,
and the actual defect elsewhere went unexamined for another round. The
measurement that settled it was decoding the wire:

```
engine=658.12h   track=1918.39km ... 40838.83km    # across a restart
```

Accumulated service life was intact. There was nothing to repair.

**How to actually check whether a Table survived a restart:** read a value
that depends on accumulated state — decode a `derived-sustainment` message
and compare `hours_in_service` before and after — rather than reading a lag
number. A lag is a fact about a consumer group's offsets; table recovery is
a fact about a table. They are different facts and only one of them answers
the question.
