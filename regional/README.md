# faust-regional

Per-region streaming aggregator. ADR-0023 Phase 6b §B.

One container per region. Composes multiple `faust.App` instances in a
single process via `faust.Worker(aggregator, *source_apps)`:

- **Source App(s)** — one per source edge. Bound to that edge's Kafka
  cluster (App.broker = edge URL). Consumes per-asset events
  (`asset-logistics-status`, `derived-sustainment`,
  `asset-telemetry-windows`), wraps each in a
  `openddil.regional.v1.RegionalAggregatorInput` envelope, produces the
  envelope to the per-region fan-in topic on `redpanda-hq` via a small
  `aiokafka.AIOKafkaProducer` sidecar service.
- **Aggregator App** — bound to `redpanda-hq`. Consumes the fan-in topic
  plus `asset-cm-state` (which `cm-service` produces directly to hq, per
  §A). Owns all RocksDB Tables (`region_<id>_assets_latest` — one row
  per asset, holding latest per-stream contribution). Emits three
  rolled-up topics on heartbeat (`region-fleet-summary`,
  `region-top-factors`, `region-wear-trends`), and in label mode a fourth,
  `region-withheld-tally` (see "The withheld tally").

## Worker composition coupling (read this before debugging restart loops)

**All Apps run in one Worker per region.** A crash in any one App takes
the whole region's aggregator down. This is **intentional** — Kafka
durability handles it, restart recovers from changelogs and consumer
offsets cleanly, and the single process gives one observability target
per region.

If you see `faust-regional-east restarted, all 3 Apps came back` in the
logs, that's by design — not "one App crashed and somehow took the
others with it." Process-level isolation between source Apps and the
aggregator App was deliberately not pursued; it would have meant 3
containers per region (2 sources + 1 aggregator), three restart
surfaces to monitor, three sets of consumer-group rebalance latencies
to debug. One-process-per-region is the cleaner failure-mode target,
and Kafka's durability guarantees mean a coupled crash is bounded —
restart, consume the gap, you're back.

## Why a sidecar `aiokafka` producer rather than pure Faust

Faust's `App.broker` is single-broker (verified at §B greenlight:
`app.topic()` does NOT accept a per-topic broker override). Source Apps
must consume from their assigned edge's cluster (where the per-asset
events live) but produce to hq (where the fan-in topic lives). The
sidecar producer is the small bounded hybrid that bridges the cluster
boundary on the produce side only. Inverting the hybrid (Faust on hq +
`aiokafka` consumers from each edge) collapses into the rejected Option
(c) and gives up Faust's rebalance/offset machinery on the harder side.

## Asymmetric coverage (§B greenlight call, not a defect)

`region-wear-trends` ships sourcing from `derived-sustainment` only
(live in 6a). The `asset-telemetry-windows` input path is **wired** in
the fan-in envelope and the aggregator's dispatcher, but does **NOT
drive emissions** in §B — the dispatcher logs at DEBUG and no-ops on
that envelope tag. Full-join verification (both inputs hot) waits for
follow-up #11's sustainment-data test fixtures, per the recipe-greenlit
sequencing decision. See the `asset_telemetry_windows` case in
`aggregator_app.py:_dispatch_envelope` and the §B-greenlight tracked
follow-up #11 in `openddil-demo/tests/hero_scenario_v3/README.md`.

## Configuration

| Env var | Required | Default | Notes |
|---|---|---|---|
| `OPENDDIL_REGION_ID` | yes | — | `region-east`, `region-west`, ... |
| `REGIONAL_EDGES` | yes | — | `"edge-01=redpanda-edge-01:9092,edge-02=redpanda-edge-02:9092"` |
| `REGIONAL_HQ_BROKERS` | no | `redpanda-hq:19092` | hq broker for fan-in + outputs |
| `REGIONAL_FAN_IN_TOPIC` | no | derived from `OPENDDIL_REGION_ID` | per-region; do NOT share across regions |
| `REGIONAL_HEARTBEAT_INTERVAL_S` | no | `30` | aggregator emit cadence |
| `REGIONAL_TOP_FACTORS_N` | no | `10` | top-N selection for `region-top-factors` in nation mode; a label class row carries every factor's count, one entry per distinct factor id in its assets' latest statuses, with no cap (the ids are free text from the edges; there is no catalogue to bound them) |

## Which labels class an asset

Each output classes an asset by the labels of the inputs that output reads,
and an asset can sit in a different class in each output. The fleet row reads
the operational claim alone once the asset has a terminal status, and the
logistics and CM records before that; the factors row reads logistics; the
wear row reads sustainment. Each input keeps its own label (and nation pair)
from its latest record. Where the fleet row reads two inputs it uses the
high-water of the logistics and CM labels. An input sent without a label
withholds the asset from the outputs that read it, and the withheld count is
logged with the output and the reason, never with asset ids.

Wear: the wear row holds only what arrived under the sustainment input's
current label. When a sustainment record arrives under a different label or
nation pair (or with none), the wear kept for that asset is dropped and
counted, and the wear row for that asset starts again from that record and
the ones that follow. Wear that arrived under one label never goes out under
another. Each drop writes one line, `aggregator: wear state dropped
(sustainment_label_changed)`, with the number of components dropped and the
drops since the process started, and no asset id. The count lives in the log
line and in the process, like the count of rows not sent.

A wear figure that has started again is not low wear. After a drop the
asset's wear row holds only what arrived since the label changed, and nothing
in the row says so; a reader can tell only from the aggregator's log line for
the drop. The drop count is in that log line and in the process only: it
restarts at zero with the process, nothing sends it anywhere, and no reader
of it is built.

A producer that alternates between two labels for one asset (or two feeds
under two labels) causes a drop and a log line at every record from the
second one on (the first record of an asset has nothing stored to compare
with, and a record that finds no wear held drops nothing), and the asset's
wear never accumulates. A label written differently is a different label
here: the comparison is of the label as written, so the same release list in
another order drops wear too. That is a cost: a producer that sends the same
release list in another order changes the label, and the asset's wear is
dropped and counted although the class is the same.

What a reader of the old class sees when wear moves to another label: the old
class's wear row goes out once, empty (the retirement row), and after that the
class is forgotten, so nothing more is sent for it.

In nation mode a change of label text drops wear as well, although nation
mode builds its classes from the nation pair alone. That is on purpose: the
stored entries outlive a switch of mode, and wear kept across a label change
in nation mode would go out under the newer label's class after a later
switch to label mode.

An entry stored by an earlier version loses its wear at its first
sustainment record after the upgrade, counted the same way.

An entry written before each input kept its own label is withheld from each
output, in both modes, under `earlier_entry_<input>`, until that input sends
again. Logistics and sustainment records are repeated, so those entries clear
by themselves. A claim is sent when a status changes, so an asset with a
terminal status can stay withheld from the fleet row until a new claim for it
arrives, which may be never. A maintenance status record is written when a
maintenance event arrives for the asset, so an asset that had a maintenance
status before the change stays withheld from the fleet row until its next
maintenance event.

A maintenance status record that `cm-service` wrote before it put a label on
its records carries none, and nothing rewrites it. In label mode an asset
whose latest maintenance status record has no label, and which has no
terminal status, is left out of the fleet row and counted under
`input_unlabelled_cm`. It is counted in again at the first sweep after a
maintenance status record with a usable label arrives for it, which takes a
new maintenance event for that asset, or once it has a terminal status (the
fleet row then reads the claim alone). The factors and wear rows do not read
that record and are not affected. So `cm-service` has to be writing labels
before label mode is switched on here; an asset whose last maintenance event
is older than that stays out of the fleet row until its next one. The count
shows in the sweep's withheld line for `fleet` and in the fleet rollup's
withheld tally (see "The withheld tally"); no class row carries it.

The ordinary withheld line (`<output> withheld N (reasons)`) is written each
sweep for each output that has something to report. The earlier-entry line
(`<output> withheld N written before per-input labels (...)`) is written only
when that output's earlier-entry count changes, and a line saying the output
holds no such entry any more is written when the count returns to zero.

The reason words a withheld count can carry:

- `input_unlabelled_<input>`: the input's latest record carried no usable
  label (label mode).
- `input_no_nation_cm`: the latest maintenance status record carried no
  nation pair (neither an originator nation nor a release list) while the
  asset's logistics record has one (nation mode). The asset is withheld from
  the fleet row until a maintenance record with a pair arrives. An asset
  with no pair on any input stays in the class released to nobody.
- `input_no_nation_logistics`: the latest logistics record carried no nation
  pair (neither an originator nation nor a release list) while the asset's
  maintenance record has one (nation mode). The asset is withheld from the
  fleet row until a logistics record with a pair arrives.
- `earlier_entry_<input>`: the entry was written before per-input labels.
- `no_input`: a fleet asset with no data from any input it reads (label
  mode; in nation mode such an asset is counted in the class released to
  nobody).
- `other_policy`: the label was declared under another policy.
- `label_body_not_admissible`: the label body does not validate.
- `high_water_failed`: the logistics and CM labels could not be combined.
- `class_key_<reason>`: the class of labels got no key.
- the label library's own words when a label cannot be placed in a class,
  for example `dimension_missing` (two inputs whose labels have different
  authors).

## A rollup row larger than the producer or the broker takes

A label class row has no cap on its entries, so its size has none either.
Two limits apply, and neither is set by this service or by the chart's
topic list today: the producer's own request limit (Faust's default,
1,000,000 bytes) and the topic's or the broker's largest message.

The two settings that raise them:

| Limit | Setting | Where it would be set |
|---|---|---|
| the producer's | Faust's `producer_max_request_size` | this service does not pass it to its app today; Faust also reads it from the `PRODUCER_MAX_REQUEST_SIZE` environment variable |
| the topic's | `max.message.bytes` on `region-fleet-summary`, `region-top-factors` and `region-wear-trends` | the topic list of whatever creates the topics; without it the broker's `kafka_batch_max_bytes` applies |

Raising one without the other moves the refusal from one row of the table
below to the other. A row is never split.

Measured with faust-streaming 0.15.6 and aiokafka 0.11.0 against a
one-node Redpanda:

| Row | What the producer does |
|---|---|
| over the producer's limit (1.2 MB) | `send()` raises `ProducerSendError`; nothing reaches the broker |
| under it, over the topic's limit (600 kB on a topic that takes 100 kB) | `send()` returns; the delivery fails afterwards with `MessageSizeTooLargeError` |
| under both (999 kB) | delivered |

Rows sent after a refused one were delivered in both cases.

The aggregator handles both the same way. The row is counted and one
error line is logged with the stream (`fleet`, `factors` or `wear`), the
class key, the row's size in bytes, its entry count, the cause, and the
count of rows not sent for that stream and cause since the process
started. The row's content is never logged. The sweep goes on to the
class's other rows and to the other classes.

The class key in that line differs by mode. In label mode it is a digest
(`lk2:` and a hash of the class's label), so the line holds no label
text. In nation mode it is the class's audience values themselves, sorted
and joined by commas.

A class whose row is refused keeps its last delivered row on the topic:
readers see an older row for that class, not an empty one, until a later
row fits. The row is not retired, because the class still has assets.
No field of a row says that it is behind. A reader can tell a stale class
row only by its `observed_at`: a row older than a few emit intervals
(`REGIONAL_HEARTBEAT_INTERVAL_S`) is one the aggregator has not replaced.

A class whose first row is refused has no row at all. Downstream that
class is absent, which looks the same as a class that does not exist; the
only trace is the log line and the count in the process.

### A delivery nobody reports

A row can also end with no answer either way. These are counted apart,
by stream and reason, and logged at warning level as `delivery unknown`
with the same fields and no content, because the row may have arrived:

| Reason | When |
|---|---|
| `delivery_not_reported_by_next_sweep` | the delivery had neither succeeded nor failed when the next sweep started |
| `no_delivery_report` | the send returned nothing a later failure could be seen on |
| `delivery_cancelled` | the pending delivery was cancelled before a sweep had counted the row |

The client can hold a row for as long as Faust's
`producer_request_timeout` (20 minutes unless set) before it fails it, so
the first reason is the early sign of a broker that does not answer: one
line per row per sweep. A row counted this way that fails later is
counted as not sent as well; one that arrives later stays counted. A row is
never counted as unknown twice: a row a sweep already counted is not counted
again if its delivery is cancelled afterwards. A delivery cancelled just
before a sweep starts is counted by that sweep as cancelled, also once.

The unknown count is therefore an upper bound on rows lost: a row that
arrives later stays counted, and a row counted as unknown that fails later
is in both counts. Rows still pending when the process stops are never
counted.

A retirement row (the empty row that overwrites a class that has gone) is
watched like a class row, with 0 entries. A retirement the producer refuses
at the call still ends the sweep, as before.

Log volume: at most one line per row per sweep, so at most three times the
number of classes per sweep. With the broker away, the error lines for rows
that fail come on top, later.

`producer_max_request_size` (with its `PRODUCER_MAX_REQUEST_SIZE`
environment variable) and `producer_request_timeout` are the client
library's setting names, taken from its source at the measured release.
This repository neither sets them nor pins that release (the requirement is
a lower bound only), so a newer release may name or default them
differently.

Any change to a place that sends to one of the three rollup topics needs the
produces manifest check as well as this folder's tests. From the repository
root: `python -m pytest tests/test_produces_manifest.py` (a separate CI
step).

This service has no metrics endpoint, so the count lives in the log line
and in the process, and starts again at zero on a restart. The image
installs `faust-streaming` without a pinned release; the behaviour above
was measured at the release named and is not promised for another.

## The withheld tally

In label mode a contributor with no usable label for a rollup forms no class
and is left out of every class row of that rollup. The aggregator counts
these per rollup and per sweep, and sends the count as a record of its own,
`RegionWithheldTally`. It holds counts by reason and nothing else: no asset
id, no label, no other fact about the contributors left out.

- **One record per rollup per sweep.** Every sweep that gets past the cold
  start sends three tallies (fleet summary, top factors, wear trends), also
  when nothing was withheld (an empty map and a total of 0) and also when
  every contributor was withheld and no class row exists.
- **Topic and key.** `region-withheld-tally`, compacted. The key is
  `<region_id>|<rollup>` with the rollup as `fleet_summary`, `top_factors` or
  `wear_trends`. It is built from the value's own region and rollup fields.
- **Total and time.** `withheld_total` is the sum of the map that is sent.
  `observed_at` is the time of the sweep, the same as on the class rows of
  that sweep.
- **Reason names.** A reason is a fixed lower-case word: a letter, then
  letters, digits and underscores, 64 characters at most. The count of any
  other name is added under the word `reason_name_refused`, and the log
  gets one error line with how many names were refused, their total count
  and the length of each, never the name. A count that is not a positive
  whole number is left out, and the log gets one error line with the number
  of counts left out, the number left out so far in this process, and
  nothing else about them (`... %d withheld counts left out of the tally
  (not a positive whole number); %d so far`). The "so far" number counts
  every time a count was left out since the process started: an entry that
  stays bad is counted again at every sweep, so it is not the number of bad
  entries.
- **Sending.** A tally goes through the same send as a class row. A tally the
  producer refuses, a delivery that fails and a delivery nobody reports are
  counted and logged as for a class row, under stream `tally` with the rollup
  name (`fleet_summary`, `top_factors`, `wear_trends`) in the class position.
  A reader can tell a stale tally only by its time.
- **Label mode only.** Nation mode sends no tally; its withheld counts stay in
  the log. After a change from label mode to nation mode the last tallies stay
  on the topic with their old time, and nothing retires them. A tally is never
  written into the table of emitted partials.
- **A tally at every sweep once one was sent.** Once a process has sent a
  tally for a rollup, it sends one for that rollup at every sweep, also when
  the table of assets is empty (an empty map and a total of 0). A process
  that has never sent a tally sends nothing on an empty table. After a
  restart with an empty table the process has no memory of an earlier tally,
  so the earlier tally stays on the topic. A reader sees such a stale tally
  by its time: `observed_at` is the time of the sweep that counted, and it
  stays at the last sweep before the restart while newer class rows, or
  nothing, arrive. A start does not send a zero by itself because on an empty
  table a zero is true only if the region is really empty, and a process
  cannot tell an empty region from a table that is not restored yet.
- **Who reads it.** The tally is for the rollup's owner only. The gateway
  keeps that rule, for readers that come through the gateway. The broker
  itself keeps no read rule for the topic (the chart sets none), so a client
  that can read the root broker's topics directly can read it, with a
  gateway route or without one. Such a reader learns that withheld
  contributors exist, how many, and under which reason word; it learns no
  asset id, no label text and no dimension value.
- **A region that stops.** A region whose aggregator stops leaves its last
  tally on the topic. Nothing retires a tally.
- **What the tally does not carry.** The wear drop count, the two send
  counts (rows not sent, deliveries unknown) and the running count of counts
  left out of a tally are in the log and in the process only.
- **The message must exist.** Label mode refuses to start when the contracts
  package has no `region_withheld_tally_pb2` module. Nation mode starts with
  such a package.
- **The topic must exist before label mode is turned on.** The aggregator
  does not create `region-withheld-tally`. The topic must exist at the
  broker before `OPENDDIL_LABEL_POLICY_SET` or `OPENDDIL_LABEL_POLICY_FILE`
  is set on the aggregator. The chart creates it on every broker from the
  chart branch `feat/region-withheld-tally-topic` (chart draft #54). That
  branch is not on the chart's default branch yet, so a chart from the
  default branch does not create the topic. Nation mode sends no tally and
  needs no such topic. If the topic is missing, faust does not create it;
  each tally send then waits at most `REGIONAL_TALLY_SEND_TIMEOUT_S` (5 s
  unless set) and is counted as not sent (stream `tally`, cause
  `send_timed_out`, in the log), while the rollup rows still go out and the
  sweeps go on. Without the bound a send would wait for faust's
  producer_request_timeout (20 minutes by default) and stop the sweep.

## Topic configuration (set in the redpanda-init bootstrap, NOT here)

Fan-in topics are **pipeline internals**, not persistent state. They
must be created with these settings or restart-and-catch-up will
accumulate forever:

| Setting | Value | Why |
|---|---|---|
| `cleanup.policy` | `delete` | not compacted — multiple updates per asset per heartbeat interval |
| `retention.ms` | `3600000` (1h) | survives restart-and-catch-up, doesn't accumulate |
| `partitions` | `1` | matches the aggregator Tables partition invariant |
| `replication.factor` | `1` | single-broker demo; production would set per-cluster |

The three **output** topics (`region-fleet-summary`, `region-top-factors`,
`region-wear-trends`) are compacted-by-region-id and produced one row
per region per heartbeat — see `redpanda-init` for exact settings. The
fourth, `region-withheld-tally`, is compacted too; see "The withheld tally".
