"""Aggregator App for faust-regional.

ADR-0023 Phase 6b §B. One aggregator App per region, bound to redpanda-hq.
Owns ALL state (RocksDB Tables); source Apps are stateless wrap-and-
forward.

Input (single):
  - per-region fan-in topic on hq. ALL upstream sources (edge-cluster
    per-asset topics AND hq-cluster asset-cm-state) flow through this
    topic via source Apps that wrap each event in a
    RegionalAggregatorInput envelope. Single-source-topic discipline
    keeps the Faust Tables partition invariant trivially satisfied:
    fan-in is partitions=1, Tables are partitions=1, no
    PartitionsMismatch on multi-source agents.

    asset-cm-state lives on hq at 8 partitions (per §A); routing it
    through the 1-partition fan-in via a hq source App preserves that
    topic's existing partition count for the projector's own consumer
    while giving the aggregator a single-partition view.

Per-asset Table (`region_assets_latest`) keyed by asset_id. Tracks each
asset's latest contributions to all three rollups:
  - logistics_severity (int from LogisticsSeverity)
  - logistics_factors  (list of {factor_id, severity_name})
  - cm_overall_status, cm_lifecycle  (ints from cm-state JSON)
  - sustainment_wear    (dict of {component_id: {unit, rul_remaining}})
  - last_updated_ns

Three aggregator agents emit rolled-up topics on a heartbeat tick AND on
state-change. The heartbeat timer only sends a tick; the tick agent does
the emit, inside stream iteration (Faust Table writes require it).

ASYMMETRIC COVERAGE per §B greenlight: asset_telemetry_windows envelopes
ARE consumed (the source Apps wrap them, the fan-in agent dispatches by
oneof tag), but they currently fall to a DEBUG-log no-op for the
wear-trends aggregator. derived-sustainment alone drives wear-trend
emission in §B. Full join with the windowed-input path waits for
follow-up #11's sustainment-data test fixtures.
"""
from __future__ import annotations

import json
import logging
import math
import os
import time
from datetime import timedelta
from typing import Any

import faust

from google.protobuf.timestamp_pb2 import Timestamp
from openddil.regional.v1 import (
    regional_aggregator_input_pb2 as inp_pb,
    region_fleet_summary_pb2 as fs_pb,
    region_top_factors_pb2 as tf_pb,
    region_wear_trends_pb2 as wt_pb,
)
from openddil.telemetry.v1 import telemetry_pb2 as tpb

from severity import (
    bucket_from_cm_state,
    bucket_from_logistics_severity,
    worse_bucket,
)

log = logging.getLogger("faust_regional.aggregator")


_LOGISTICS_SEVERITY_NAME = {
    0: "UNSPECIFIED", 1: "OK", 2: "DEGRADED", 3: "CRITICAL",
    4: "NON_OPERATIONAL",
}

# ADR-0044 §3. proto enum (OperationalStatus, telemetry.proto) -> the
# AssetState.operational_status column string, same strings projector's
# lifecycle_status.py uses. Only these three are ever written here — the
# source App has already dropped everything else (OPERATIONAL, UNSPECIFIED,
# field-absent) before an envelope reaches this aggregator at all; this
# dict is the defensive mirror of that filter, not the primary one.
_OPERATIONAL_STATUS_COLUMN = {
    tpb.OPERATIONAL_STATUS_DESTROYED: "destroyed",
    tpb.OPERATIONAL_STATUS_DEACTIVATED: "deactivated",
    tpb.OPERATIONAL_STATUS_REMOVED: "removed",
}

_TOP_FACTORS_N = int(os.getenv("REGIONAL_TOP_FACTORS_N", "10"))
_HEARTBEAT_S = float(os.getenv("REGIONAL_HEARTBEAT_INTERVAL_S", "30"))

# Output topic names. Fixed (not env-tunable): the projector handlers
# subscribe to these exact names; tunability would require coordinated
# config across services and provides no operational value.
_TOPIC_FLEET_SUMMARY = "region-fleet-summary"
_TOPIC_TOP_FACTORS = "region-top-factors"
_TOPIC_WEAR_TRENDS = "region-wear-trends"


# Per-asset state record stored in the aggregator's Faust Table.
class AssetState(faust.Record, serializer="json"):
    logistics_severity: int = 0
    # list of (factor_id, severity_name) tuples for the most recent
    # logistics update.
    logistics_factors: list = []
    cm_overall_status: int = 0
    cm_lifecycle: int = 0
    # dict {component_id: {"unit": str, "rul": float}}
    sustainment_wear: dict = {}
    last_updated_ns: int = 0
    last_source_edge_id: str = ""
    # ADR-0044 §3. "" (never set), "destroyed", "deactivated" or "removed" --
    # the same strings as projector lifecycle_status.py. Set ONLY by an
    # operational_claim (see _apply_operational_claim); no other handler in
    # this module may write it. Sticky: once set, never cleared by absence
    # or by any other input -- only a later terminal claim overwrites it
    # (destroyed -> removed is legal), plus one exception: "deactivated" is
    # reversible, and returns to "" when the same asset's own kinematics
    # reappear with no terminal claim (see _apply_operational_claim).
    # "destroyed" and "removed" are never cleared.
    operational_status: str = ""
    # ADR-0029 releasability, carried per contributor so a rollup can be
    # composed from them. Defaults are the UNLABELLED state, and unlabelled
    # is not "releasable to everyone" -- see _partition_by_audience.
    originator_nation: str = ""
    releasable_to: list = []


def make_aggregator_app(
    *,
    region_id: str,
    hq_brokers: str,
    fan_in_topic: str,
    web_port: int,
) -> faust.App:
    app_id = f"region-{region_id}-aggregator"
    app = faust.App(
        app_id,
        broker=f"kafka://{hq_brokers}",
        store="memory://",
        value_serializer="raw",
        web_port=web_port,
    )

    # State table — keyed by asset_id, holds the latest contribution from
    # each input stream so the tick-driven sweep can recompute the rollups
    # from a single in-process snapshot.
    assets_latest = app.Table(
        f"region_{region_id.replace('-', '_')}_assets_latest",
        default=AssetState,
        partitions=1,
    )

    # Which (stream, class) partials this aggregator has emitted and not yet
    # retired. Changelog-backed like assets_latest, so a restart remembers
    # what the compacted topics still hold. See _retire_vanished.
    emitted = app.Table(
        f"region_{region_id.replace('-', '_')}_emitted_partials",
        default=bool,
        partitions=1,
    )

    fan_in = app.topic(fan_in_topic, value_type=bytes)

    out_fleet_summary = app.topic(_TOPIC_FLEET_SUMMARY, value_type=bytes)
    out_top_factors = app.topic(_TOPIC_TOP_FACTORS, value_type=bytes)
    out_wear_trends = app.topic(_TOPIC_WEAR_TRENDS, value_type=bytes)

    @app.agent(fan_in)
    async def on_fan_in(stream):
        """Single agent consuming the per-region fan-in topic. Dispatches
        by the envelope's oneof tag. All upstream sources funnel here via
        source Apps (edge-cluster per-asset topics via per-edge source
        Apps + sidecar producer; asset-cm-state via the hq cm-state
        source App)."""
        async for raw in stream:
            await _handle_fan_in_record(raw, region_id, assets_latest)

    # Faust refuses Table writes outside stream iteration, and a timer body
    # runs outside any stream. The timer therefore only sends a tick; the
    # sweep itself runs in the agent below, where `emitted` may be written.
    sweep_tick = app.topic(
        f"{app.conf.id}-sweep-tick",
        value_type=bytes,
        partitions=1,
        internal=True,
        retention=timedelta(hours=1),
    )

    @app.agent(sweep_tick)
    async def on_sweep_tick(stream):
        """Recompute and emit the rollups once per tick."""
        async for _ in stream:
            await _emit_rollups(
                region_id=region_id,
                assets_latest=assets_latest,
                emitted=emitted,
                out_fleet_summary=out_fleet_summary,
                out_top_factors=out_top_factors,
                out_wear_trends=out_wear_trends,
            )

    @app.timer(interval=timedelta(seconds=_HEARTBEAT_S))
    async def heartbeat():
        await sweep_tick.send(value=b"\x01")

    return app


async def _handle_fan_in_record(raw, region_id: str, assets_latest) -> None:
    """One record from the fan-in topic: parse it, drop it if it is tagged
    for another region, else dispatch it."""
    if not raw:
        return
    env = inp_pb.RegionalAggregatorInput()
    try:
        env.ParseFromString(raw)
    except Exception as exc:
        _note_bad_envelope_bytes(region_id, len(raw), exc)
        return
    # Defensive cross-check: an envelope tagged with a different
    # region_id is a deployment-time-contract violation per
    # ADR-0023. Count, log and drop rather than poisoning state.
    if env.region_id and env.region_id != region_id:
        _note_envelope_for_other_region(region_id, env.region_id)
        return
    await _dispatch_envelope(env, assets_latest)


async def _dispatch_envelope(
    env: inp_pb.RegionalAggregatorInput,
    assets_latest,
) -> None:
    asset_id = env.asset_id or ""
    payload = env.WhichOneof("payload")
    if not asset_id:
        # Counted, never dropped silently. A CM record is counted with the
        # other refused CM records, so their counters add up to every CM
        # record dropped.
        if payload == "asset_cm_state_json":
            _note_bad_cm_asset_id("the envelope's", "")
        else:
            _note_envelope_without_asset_id(payload)
        return
    if payload == "logistics_status":
        await _apply_logistics_status(env, assets_latest)
    elif payload == "derived_sustainment":
        await _apply_derived_sustainment(env, assets_latest)
    elif payload == "asset_telemetry_windows":
        # §B ASYMMETRIC COVERAGE: windowed-input path is wired in the
        # envelope but does NOT drive wear-trend emissions in §B. Logged
        # at DEBUG so the path's existence is visible to a future debugger
        # without contaminating wear-trends with unverified updates.
        log.debug("aggregator: asset_telemetry_windows received for %s "
                  "(no-op pending follow-up #11)", asset_id)
    elif payload == "asset_cm_state_json":
        # The cm-state path is normally handled by the on_cm_state agent
        # (direct hq subscription). If a source App ever wraps cm-state
        # in an envelope (it doesn't today, but the envelope supports it
        # for forward-compat), unwrap it here.
        try:
            envelope_json = json.loads(env.asset_cm_state_json)
        except Exception as exc:
            _note_bad_cm_json(asset_id, exc)
            return
        if not isinstance(envelope_json, dict):
            _note_bad_cm_json(asset_id, envelope_json)
            return
        await _apply_cm_state(envelope_json, assets_latest)
    elif payload == "operational_claim":
        await _apply_operational_claim(env, assets_latest)


async def _apply_logistics_status(env, assets_latest) -> None:
    upd = env.logistics_status
    asset_id = upd.status.asset_id or env.asset_id or ""
    if not asset_id:
        return
    state = assets_latest[asset_id]
    state.logistics_severity = int(upd.status.overall_severity)
    state.logistics_factors = [
        (f.factor_id, _LOGISTICS_SEVERITY_NAME.get(int(f.severity), "UNSPECIFIED"))
        for f in upd.status.constraining_factors
        if int(f.severity) > 1  # > OK
    ]
    state.last_updated_ns = int(time.time() * 1_000_000_000)
    state.last_source_edge_id = env.source_edge_id or ""
    _carry_labels(state, upd.provenance)
    assets_latest[asset_id] = state


async def _apply_derived_sustainment(env, assets_latest) -> None:
    ete = env.derived_sustainment
    asset_id = ete.asset.asset_id or env.asset_id or ""
    if not asset_id:
        return
    state = assets_latest[asset_id]
    wear = dict(state.sustainment_wear or {})
    components = ete.sustainment.wear.components
    for comp_id, wear_state in components.items():
        rul = wear_state.remaining_useful_life
        # Quantity.value may be 0.0 if unset; skip empty entries.
        if rul.value == 0.0 and not rul.unit:
            continue
        wear[comp_id] = {"unit": rul.unit or "", "rul": float(rul.value)}
    state.sustainment_wear = wear
    state.last_updated_ns = int(time.time() * 1_000_000_000)
    state.last_source_edge_id = env.source_edge_id or ""
    # `ete`, not `upd`: this handler's payload is the telemetry event, and a
    # careless global replace put the logistics handler's variable name here.
    # Both functions end with identical lines, str.replace has no count by
    # default, and the result crashed the agent on every derived-sustainment
    # event -- silently from the outside, since the pod stayed 1/1 Running and
    # only the emission stopped.
    _carry_labels(state, ete.provenance)
    assets_latest[asset_id] = state


async def _apply_operational_claim(env, assets_latest) -> None:
    """ADR-0044 §3. The source App forwards a genuine terminal claim, or
    an "appearance" (a non-terminal record carrying the asset's own
    kinematics). `state.operational_status` is otherwise untouched by every
    other _apply_* function in this module, which is what makes it sticky:
    an asset's terminal status survives any number of later logistics/
    cm-state/sustainment updates for the same asset_id, and moves only
    when another operational_claim arrives (destroyed -> removed is a
    legal, ordinary overwrite).

    The one undo: `deactivated` is reversible (ADR-0044), so an appearance
    for an asset currently "deactivated" clears it back to "". An
    appearance never creates an asset entry (entries feed the rollup
    counts, and a record that is not a claim is no reason to count a new
    asset), and never clears "destroyed" or "removed" -- a destroyed
    entity keeps transmitting, and a Remove Entity has no undo on the wire.
    """
    ete = env.operational_claim
    asset_id = ete.asset.asset_id or env.asset_id or ""
    if not asset_id:
        return
    status = _OPERATIONAL_STATUS_COLUMN.get(ete.operational_state.operational_status)
    if status is None:
        if not ete.HasField("kinematics") or asset_id not in assets_latest:
            return
        state = assets_latest[asset_id]
        if state.operational_status != "deactivated":
            return
        state.operational_status = ""
        state.last_updated_ns = int(time.time() * 1_000_000_000)
        state.last_source_edge_id = env.source_edge_id or ""
        assets_latest[asset_id] = state
        return
    state = assets_latest[asset_id]
    state.operational_status = status
    state.last_updated_ns = int(time.time() * 1_000_000_000)
    state.last_source_edge_id = env.source_edge_id or ""
    _carry_labels(state, ete.provenance)
    assets_latest[asset_id] = state


_refused_nation_pairs = 0
_refused_cm_values = 0
_bad_cm_json = 0
_bad_cm_asset_ids = 0
_envelopes_without_asset_id = 0
_envelopes_for_other_region = 0
_bad_envelope_bytes = 0


def refused_nation_pairs() -> int:
    """How many CM records `_apply_cm_state` has refused for a bad nation pair,
    or for a `provenance` it read that is not an object.

    Each refusal drops the whole record, and each dropped CM record is
    counted once, under its first fault. The CM records dropped since start
    are this count, plus `refused_cm_values()`, `bad_cm_json()` and
    `bad_cm_asset_ids()`."""
    return _refused_nation_pairs


def refused_cm_values() -> int:
    """How many CM records `_apply_cm_state` has refused because the status
    or the lifecycle is not an integer. Each refusal drops the whole record."""
    return _refused_cm_values


def bad_cm_json() -> int:
    """How many enveloped CM records were dropped because their JSON did not
    parse, or did not parse to an object."""
    return _bad_cm_json


def bad_cm_asset_ids() -> int:
    """How many CM records were dropped because an asset_id was not a
    non-empty string: the envelope's (empty), or the record's own (missing,
    empty, or not a string)."""
    return _bad_cm_asset_ids


def envelopes_without_asset_id() -> int:
    """How many envelopes with a payload other than a CM record were dropped
    because their asset_id was empty."""
    return _envelopes_without_asset_id


def envelopes_for_other_region() -> int:
    """How many envelopes were dropped because they were tagged with another
    region's region_id. Any payload; a CM record dropped here is not in the
    CM sum under `refused_nation_pairs()`."""
    return _envelopes_for_other_region


def bad_envelope_bytes() -> int:
    """How many fan-in records were dropped because their bytes did not parse
    as an envelope. Nothing in them is read, so none is in the CM sum."""
    return _bad_envelope_bytes


def _note_bad_envelope_bytes(region_id: str, length: int, exc) -> None:
    """Count and log fan-in bytes that did not parse. The exception's type
    and the length only, never the bytes or the exception's text."""
    global _bad_envelope_bytes
    _bad_envelope_bytes += 1
    log.warning("aggregator(%s): dropped fan-in record: its bytes did not "
                "parse as an envelope: %s, %d bytes (dropped so far: %d)",
                region_id, type(exc).__name__, length, _bad_envelope_bytes)


def _note_envelope_for_other_region(region_id: str, tag: str) -> None:
    """Count and log an envelope tagged for another region."""
    global _envelopes_for_other_region
    _envelopes_for_other_region += 1
    log.warning("aggregator(%s): dropped envelope tagged region_id=%r "
                "(cross-region leakage?) (dropped so far: %d)", region_id,
                tag, _envelopes_for_other_region)


def _note_bad_cm_asset_id(whose: str, value) -> None:
    """Count and log a CM record dropped for its asset_id. Type only."""
    global _bad_cm_asset_ids
    _bad_cm_asset_ids += 1
    log.warning("aggregator: refused CM record, nothing applied: %s asset_id "
                "is %s, not a non-empty string (refused so far: %d)", whose,
                "missing or null" if value is None
                else "an empty string" if value == ""
                else _shape(value),
                _bad_cm_asset_ids)


def _note_envelope_without_asset_id(payload) -> None:
    """Count and log an envelope dropped for an empty asset_id."""
    global _envelopes_without_asset_id
    _envelopes_without_asset_id += 1
    log.warning("aggregator: dropped envelope with payload %s: its asset_id "
                "is empty (dropped so far: %d)", payload,
                _envelopes_without_asset_id)


def _note_bad_cm_json(asset_id: str, what) -> None:
    """Count and log an enveloped CM record whose JSON is unusable.

    Shape only: the exception's type, or the parsed value's type, never the
    text or the value."""
    global _bad_cm_json
    _bad_cm_json += 1
    log.warning("aggregator: dropped enveloped CM record for asset %s: its JSON "
                "%s (dropped so far: %d)", asset_id,
                ("did not parse: " + type(what).__name__)
                if isinstance(what, Exception)
                else "parsed to " + type(what).__name__ + ", not an object",
                _bad_cm_json)


def _cm_int(value) -> int | None:
    """The integer a status or lifecycle field carries, or None if it is not one.

    Missing or null reads as 0, as before. An int is itself. A float is
    accepted only when it is finite and whole. A bool, a string (even of
    digits), a list or an object is not an integer."""
    if value is None:
        return 0
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and math.isfinite(value) and value.is_integer():
        return int(value)
    return None


def _note_refused_value(asset_id: str, field: str, value) -> None:
    """Count and log a record dropped for a status or lifecycle that is not
    an integer. Shape only: never the value."""
    global _refused_cm_values
    _refused_cm_values += 1
    log.warning("aggregator: refused CM record for asset %s, nothing applied: "
                "%s is %s, not an integer (refused so far: %d)", asset_id,
                field, _shape(value), _refused_cm_values)


def _shape(value) -> str:
    """The type of a value, and for a list the types of its non-string items."""
    shape = type(value).__name__
    if isinstance(value, list):
        odd = sorted({type(x).__name__ for x in value if not isinstance(x, str)})
        if odd:
            shape += " with non-string items of type " + ",".join(odd)
    return shape


def _note_refused_pair(asset_id: str, reason: str, value) -> None:
    """Count and log a dropped record. Shape only: never the value or an item."""
    global _refused_nation_pairs
    _refused_nation_pairs += 1
    log.warning("aggregator: refused CM record for asset %s, nothing applied: "
                "nation pair %s is %s (refused so far: %d)", asset_id, reason,
                _shape(value),
                _refused_nation_pairs)


def _is_empty_release(release) -> bool:
    """None, or an empty list/string/object: what an unlabelled row sends."""
    return release is None or (hasattr(release, "__len__") and len(release) == 0)


async def _apply_cm_state(envelope_json: dict, assets_latest) -> None:
    # An asset_id that is not a non-empty string refuses the record, counted
    # and logged by type: a list or an object could not key the table.
    asset_id = envelope_json.get("asset_id")
    if not isinstance(asset_id, str) or not asset_id:
        _note_bad_cm_asset_id("the record's", asset_id)
        return
    # cm-service puts the nation pair at the TOP level of asset-cm-state;
    # `provenance` is an older shape, read only when neither key is there.
    # An unlabelled row sends "" and [] (never null), so only a non-empty
    # nation labels the row. For a labelled row `[]` is a real value
    # (released to no other nation) and replaces the earlier list. A missing
    # or null releasable_to reads as [].
    #
    # A bad pair refuses the WHOLE record: nothing from it is applied, not the
    # status, lifecycle, update time or source edge either, and the refusal
    # is counted and logged by shape only. The asset then looks as old as its
    # last good record; a first record that is refused stores no row at all.
    # Bad means: a nation that is not a string; a releasable_to that is not
    # a list of strings (a string, number, bool, object, or a list holding a
    # non-string) beside a nation; or a non-empty releasable_to with no
    # nation.
    # A status or lifecycle that is not an integer refuses the whole record
    # too, checked before the row is read, so no conversion can raise out of
    # the agent loop. So does a `provenance` that is read and is not an
    # object; a missing or null one reads as no pair.
    status = _cm_int(envelope_json.get("overall_status"))
    if status is None:
        _note_refused_value(asset_id, "overall_status",
                            envelope_json.get("overall_status"))
        return
    lifecycle = _cm_int(envelope_json.get("lifecycle"))
    if lifecycle is None:
        _note_refused_value(asset_id, "lifecycle", envelope_json.get("lifecycle"))
        return
    pair = envelope_json
    if "originator_nation" not in pair and "releasable_to" not in pair:
        pair = envelope_json.get("provenance")
        if pair is None:
            pair = {}
        elif not isinstance(pair, dict):
            _note_refused_pair(asset_id, "provenance (not an object)", pair)
            return
    nation = pair.get("originator_nation")
    release = pair.get("releasable_to")
    labelled = False
    if nation is not None and not isinstance(nation, str):
        _note_refused_pair(asset_id, "originator_nation", nation)
        return
    if not nation:
        # No nation. An unlabelled row (empty or null release) is normal and
        # silent; a non-empty release with no nation is a lone release.
        if not _is_empty_release(release):
            _note_refused_pair(
                asset_id, "releasable_to (with no originator_nation)", release)
            return
    else:
        if release is None:
            release = []
        if not (isinstance(release, list)
                and all(isinstance(x, str) for x in release)):
            _note_refused_pair(asset_id, "releasable_to", release)
            return
        labelled = True
    state = assets_latest[asset_id]
    state.cm_overall_status = status
    state.cm_lifecycle = lifecycle
    state.last_updated_ns = int(time.time() * 1_000_000_000)
    state.last_source_edge_id = envelope_json.get("edge_id") or state.last_source_edge_id
    if labelled:
        state.originator_nation = nation
        state.releasable_to = list(release)
    assets_latest[asset_id] = state


# ---------------------------------------------------------------------------
# Heartbeat emit — computes all three rollups from current Table snapshot
# ---------------------------------------------------------------------------

async def _emit_rollups(
    *,
    region_id: str,
    assets_latest,
    emitted,
    out_fleet_summary,
    out_top_factors,
    out_wear_trends,
) -> None:
    snapshot = list(assets_latest.items())
    if not snapshot and not emitted:
        # Cold start — projector cold-state surfaces "Awaiting first
        # emission..." in the UI. Skip emit until at least one asset has
        # been observed. (An empty snapshot WITH emitted partials is not
        # cold start: every class we emitted has vanished and must retire.)
        return

    now_ns = int(time.time() * 1_000_000_000)
    now_ts = Timestamp()
    now_ts.FromNanoseconds(now_ns)

    # ONE PARTIAL PER RELEASABILITY CLASS. Every emission below is computed
    # over ONE class's contributors only, so no number ever contains data its
    # audience cannot see, and each partial is an ordinary labelled row.
    sent: set = set()
    for cls, members in sorted(_partition_by_audience(snapshot).items()):
        streams = await _emit_class(
            region_id=region_id,
            cls=cls,
            snapshot=members,
            now_ts=now_ts,
            out_fleet_summary=out_fleet_summary,
            out_top_factors=out_top_factors,
            out_wear_trends=out_wear_trends,
        )
        sent.update(f"{stream}|{cls}" for stream in streams)

    # RETIRE WHAT VANISHED. The output topics are compacted and the projector
    # upserts on (region_id, releasability_class), so a partial that is simply
    # never sent again is never removed: its last row stays, with its old
    # counts. When an asset is relabelled (unlabelled -> ATL, say) the class
    # it left can disappear from the partition, and that stale row would
    # count the asset a second time next to the class it moved to. The same
    # holds for a class whose top factors or wear trends have gone empty.
    # So a (stream, class) emitted before and absent now is overwritten with
    # an all-zero / empty row under the same key. The retirement row is an
    # ordinary labelled row carrying the class it retires (see
    # _send_retirement), so it reveals nothing beyond what that class
    # already showed.
    for key in list(emitted.keys()):
        if key in sent:
            continue
        stream, _, cls = key.partition("|")
        await _send_retirement(
            region_id=region_id,
            stream=stream,
            cls=cls,
            now_ts=now_ts,
            out_fleet_summary=out_fleet_summary,
            out_top_factors=out_top_factors,
            out_wear_trends=out_wear_trends,
        )
        del emitted[key]
        log.info("aggregator(%s): retired %s partial for class %s",
                 region_id, stream, cls or "<none>")
    for key in sent:
        # A key already present is not rewritten, so the changelog only takes a
        # record when a class first appears.
        if key not in emitted:
            emitted[key] = True


async def _send_retirement(
    *,
    region_id: str,
    stream: str,
    cls: str,
    now_ts,
    out_fleet_summary,
    out_top_factors,
    out_wear_trends,
) -> None:
    """Overwrite one vanished (stream, class) partial with an empty row."""
    key = _partial_key(region_id, cls)
    if stream == "fleet":
        msg = fs_pb.RegionFleetSummary(
            region_id=region_id, nominal=0, degraded=0, critical=0,
            non_operational=0, destroyed=0, deactivated=0, removed=0,
            asset_count=0,
        )
        out = out_fleet_summary
    elif stream == "factors":
        msg = tf_pb.RegionTopFactors(region_id=region_id)
        out = out_top_factors
    elif stream == "wear":
        msg = wt_pb.RegionWearTrends(region_id=region_id)
        out = out_wear_trends
    else:
        log.warning("aggregator(%s): unknown emitted stream %r; dropping",
                    region_id, stream)
        return
    msg.observed_at.CopyFrom(now_ts)
    _stamp_provenance(msg.provenance, region_id, now_ts, _class_releasable(cls))
    await out.send(key=key, value=msg.SerializeToString())


def _class_releasable(cls: str) -> list:
    """releasable_to for a class: its members, sorted. The one derivation
    shared by live partials and their retirements."""
    return sorted(x for x in cls.split(",") if x)


async def _emit_class(
    *,
    region_id: str,
    cls: str,
    snapshot,
    now_ts,
    out_fleet_summary,
    out_top_factors,
    out_wear_trends,
) -> set:
    """Emit one class's partials; return the stream names actually sent
    (a subset of {"fleet", "factors", "wear"}; fleet is always present)."""
    sent = {"fleet"}
    # The class IS the audience. A partial claims no originator -- its class
    # is who may see it, not who wrote it -- so the §4 disjunction's first
    # branch stays closed and access is decided by the class alone.
    releasable = _class_releasable(cls)

    # ---- fleet summary -----------------------------------------------------
    # ADR-0044 §3: an asset with a terminal operational_status is counted in
    # its own destroyed/deactivated/removed column and NOT in a severity
    # bucket -- the claim made once at the edge (sim-dis-mapping.yaml:306)
    # is adopted here, never re-derived from logistics/cm-state. asset_count
    # is the whole partition: buckets + the three terminal counters.
    counts = {
        "nominal": 0, "degraded": 0, "critical": 0, "non_operational": 0,
        "destroyed": 0, "deactivated": 0, "removed": 0,
    }
    for _asset_id, state in snapshot:
        if state.operational_status:
            counts[state.operational_status] = counts[state.operational_status] + 1
            continue
        logistics_bucket = bucket_from_logistics_severity(state.logistics_severity)
        cm_bucket = bucket_from_cm_state(state.cm_overall_status, state.cm_lifecycle)
        bucket = worse_bucket(logistics_bucket, cm_bucket)
        counts[bucket] = counts[bucket] + 1
    fs_msg = fs_pb.RegionFleetSummary(
        region_id=region_id,
        nominal=counts["nominal"],
        degraded=counts["degraded"],
        critical=counts["critical"],
        non_operational=counts["non_operational"],
        destroyed=counts["destroyed"],
        deactivated=counts["deactivated"],
        removed=counts["removed"],
        asset_count=sum(counts.values()),
    )
    fs_msg.observed_at.CopyFrom(now_ts)
    _stamp_provenance(fs_msg.provenance, region_id, now_ts, releasable)
    await out_fleet_summary.send(key=_partial_key(region_id, cls), value=fs_msg.SerializeToString())

    # ---- top factors -------------------------------------------------------
    factor_counts: dict[str, dict] = {}  # factor_id -> {count, severity_breakdown}
    for _asset_id, state in snapshot:
        for factor_id, sev_name in (state.logistics_factors or []):
            entry = factor_counts.setdefault(
                factor_id,
                {"count": 0, "severity_breakdown": {}},
            )
            entry["count"] += 1
            br = entry["severity_breakdown"]
            br[sev_name] = br.get(sev_name, 0) + 1
    # sort by count desc, take top-N
    sorted_factors = sorted(
        factor_counts.items(),
        key=lambda kv: kv[1]["count"],
        reverse=True,
    )[:_TOP_FACTORS_N]
    if sorted_factors:
        tf_msg = tf_pb.RegionTopFactors(region_id=region_id)
        for factor_id, entry in sorted_factors:
            fc = tf_msg.factors.add()
            fc.factor_id = factor_id
            fc.count = entry["count"]
            for sev_name, c in entry["severity_breakdown"].items():
                fc.severity_breakdown[sev_name] = c
        tf_msg.observed_at.CopyFrom(now_ts)
        _stamp_provenance(tf_msg.provenance, region_id, now_ts, releasable)
        await out_top_factors.send(key=_partial_key(region_id, cls), value=tf_msg.SerializeToString())
        sent.add("factors")

    # ---- wear trends -------------------------------------------------------
    # Per the mixed-unit handling rule: group by (component_id, unit).
    # Each bucket gets its own ComponentWearTrend row.
    by_comp_unit: dict[tuple[str, str], list[float]] = {}
    for _asset_id, state in snapshot:
        for comp_id, entry in (state.sustainment_wear or {}).items():
            unit = (entry or {}).get("unit") or ""
            rul = (entry or {}).get("rul")
            if rul is None:
                continue
            by_comp_unit.setdefault((comp_id, unit), []).append(float(rul))
    if by_comp_unit:
        wt_msg = wt_pb.RegionWearTrends(region_id=region_id)
        for (comp_id, unit), ruls in sorted(by_comp_unit.items()):
            cw = wt_msg.components.add()
            cw.component_id = comp_id
            cw.unit = unit
            cw.mean_rul_remaining = sum(ruls) / len(ruls)
            cw.asset_count = len(ruls)
        wt_msg.observed_at.CopyFrom(now_ts)
        _stamp_provenance(wt_msg.provenance, region_id, now_ts, releasable)
        await out_wear_trends.send(key=_partial_key(region_id, cls), value=wt_msg.SerializeToString())
        sent.add("wear")
    return sent


def _carry_labels(state, provenance) -> None:
    """Copy a contributor's releasability onto its AssetState, if it has any."""
    if getattr(provenance, "originator_nation", ""):
        state.originator_nation = provenance.originator_nation
    if getattr(provenance, "releasable_to", None):
        state.releasable_to = list(provenance.releasable_to)


def _effective_audience(state) -> frozenset:
    """Who may see this ONE contributor.

    The §4 predicate is a disjunction, so a row is visible to its own
    originator nation as well as to everyone it was released to:

        effective(asset) = {originator_nation} u releasable_to

    Intersecting bare `releasable_to` sets ignored the first half and made
    rollups invisible to the very nation entitled to every contributor -- a
    floor that denied the only audience that should have passed.
    """
    out = set(getattr(state, "releasable_to", None) or [])
    nation = getattr(state, "originator_nation", "") or ""
    if nation:
        out.add(nation)
    return frozenset(out)


def _class_key(audience: frozenset) -> str:
    """Canonical name for an audience set: sorted, comma-joined.

    So {BDR,ATL} and {ATL,BDR} are ONE class rather than two rows that would
    both be served and double-count. The empty string is a real class -- the
    audience of a contributor releasable to nobody -- and must stay
    expressible rather than collapse into "no class".
    """
    return ",".join(sorted(audience))


def _partial_key(region_id: str, cls: str) -> str:
    """Kafka key for one partial.

    MUST include the class. These are COMPACTED topics keyed for upsert, so
    keying every partial on region_id alone would have the three partials
    overwrite one another and leave whichever emitted last standing as if it
    were the whole region -- a wrong number that looks like a right one, and
    the exact failure the partition exists to prevent.
    """
    return region_id + "|" + cls


def _partition_by_audience(snapshot) -> dict:
    """Group contributors into equivalence classes of effective audience.

    WHY PARTITION RATHER THAN INTERSECT. One row per region cannot express
    the right access rule. Measured on region-east: fourteen contributors in
    three classes -- {ATL} x7, {BDR} x6, {ATL,BDR} x1 -- whose intersection is
    EMPTY, so the single composed row was releasable to nobody, the liaison
    included, despite the liaison being entitled to all fourteen.

    The floor was not wrong; it was the correct minimum for one row, and it
    showed that one row is the wrong shape. The right rule is "the subject
    may see every input", a PER-CONTRIBUTOR test that no single releasable_to
    set encodes under overlap semantics: the empty set denies everyone, the
    union leaks to everyone, and nothing between them is honest.

    So each class becomes an ORDINARY LABELLED ROW whose releasable_to IS its
    class. The overlap predicate then works unchanged, with no
    aggregate-specific access logic anywhere -- the trade is more rows, every
    one of them ordinary.
    """
    buckets: dict = {}
    for asset_id, state in snapshot:
        buckets.setdefault(_class_key(_effective_audience(state)), []).append(
            (asset_id, state))
    return buckets


def _stamp_provenance(provenance, region_id: str, now_ts: Timestamp,
                      releasable_to: list | None = None) -> None:
    provenance.producer_id = "regional-aggregator"
    provenance.region_id = region_id
    provenance.ingest_time.CopyFrom(now_ts)
    provenance.classification = "U"

    # ---------------------------------------------------------------------
    # originator_nation IS DELIBERATELY NOT SET, and this is load-bearing.
    # ---------------------------------------------------------------------
    # The PEP's policy predicate is a DISJUNCTION:
    #
    #     (originator_nation IS NOT NULL AND originator_nation IN (:nations))
    #     OR (releasable_to IS NOT NULL AND releasable_to && ARRAY[:nations])
    #
    # so an originator_nation alone grants access. Stamping one on a rollup
    # -- say, the nation most contributors share -- would open that first
    # branch and let a viewer of that nation see an aggregate computed over
    # assets they are NOT entitled to. It would bypass the intersection
    # completely while looking like a reasonable label.
    #
    # An aggregate has no originator nation. It is a product of the region,
    # derived from many originators, and the honest thing is to claim
    # nothing: leaving it unset closes the first branch and makes the
    # intersected releasable_to the SOLE access decision. That is the floor
    # holding.
    if releasable_to is not None:
        del provenance.releasable_to[:]
        provenance.releasable_to.extend(releasable_to)
