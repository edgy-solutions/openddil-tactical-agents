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

import asyncio
import base64
import binascii
import json
import logging
import os
import re
import sys
import time
from datetime import timedelta
from typing import Any

import faust
from faust.exceptions import ProducerSendError

from google.protobuf.timestamp_pb2 import Timestamp
from openddil.regional.v1 import (
    regional_aggregator_input_pb2 as inp_pb,
    region_fleet_summary_pb2 as fs_pb,
    region_top_factors_pb2 as tf_pb,
    region_wear_trends_pb2 as wt_pb,
)
from openddil.telemetry.v1 import telemetry_pb2 as tpb

# The withheld tally message is optional at import: a contracts package from
# before the tally lacks it, and nation mode must still start with such a
# package. Label mode needs it and refuses to start without it.
try:
    from openddil.regional.v1 import region_withheld_tally_pb2 as tally_pb
except ImportError:
    tally_pb = None

from severity import (
    bucket_from_cm_state,
    bucket_from_logistics_severity,
    worse_bucket,
)

# The contracts label library, vendored as byte copies (see vendor/SOURCE.md).
# `regional/vendor` goes on the path here so the import works whether pytest
# runs from regional/ or the app runs from the image's /app.
_VENDOR_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor")
if _VENDOR_DIR not in sys.path:
    sys.path.insert(0, _VENDOR_DIR)
from openddil_labels.admission import high_water  # noqa: E402
from openddil_labels.policy import Policy, PolicyError, policy_from_data  # noqa: E402
from openddil_labels.lk2 import NoKey  # noqa: E402
from openddil_labels.pdp import label_from_body  # noqa: E402
from openddil_labels.rollup import class_key, split_by_audience  # noqa: E402

log = logging.getLogger("faust_regional.aggregator")

# The label policy the rollup classes are keyed under, or None: label mode is
# OFF and the aggregator classes by nation audience as before. Set once by
# make_aggregator_app (see load_label_policy_from_env); tests may set it.
_LABEL_POLICY: Policy | None = None

# Reason for a contributor whose label body was declared under a policy other
# than the active one.
OTHER_POLICY = "other_policy"
# Reason for a body under the active policy that label_from_body cannot turn
# into an admission label (several authors, or malformed).
NOT_ADMISSIBLE = "label_body_not_admissible"
# Reason, in nation mode, for an asset whose latest maintenance record carried
# no nation pair (no originator nation and no release list).
NO_NATION_CM = "input_no_nation_cm"
# Reason, in nation mode, for an asset whose latest logistics record carried
# no nation pair (no originator nation and no release list) while another
# input it reads has one.
NO_NATION_LOGISTICS = "input_no_nation_logistics"
_NO_NATION_REASON = {"cm": NO_NATION_CM, "logistics": NO_NATION_LOGISTICS}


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
_TALLY_SEND_TIMEOUT_S = float(os.getenv("REGIONAL_TALLY_SEND_TIMEOUT_S", "5"))

# Output topic names. Fixed (not env-tunable): the projector handlers
# subscribe to these exact names; tunability would require coordinated
# config across services and provides no operational value.
_TOPIC_FLEET_SUMMARY = "region-fleet-summary"
_TOPIC_TOP_FACTORS = "region-top-factors"
_TOPIC_WEAR_TRENDS = "region-wear-trends"
_TOPIC_WITHHELD_TALLY = "region-withheld-tally"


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
    # One label slot per input: "logistics", "sustainment", "claim", "cm".
    # Each value is {"key": str, "body": str, "nation": str, "release": list}
    # and describes the latest record of that input ("" / [] where the record
    # carried none). A slot is written whole by _carry_labels or
    # _apply_cm_state, by replacing this dict, never by editing it in place.
    # Defaults are the UNLABELLED state, and unlabelled is not "releasable to
    # everyone" -- see _partition_by_audience. Each rollup output reads only
    # the slots of its own inputs (see _output_inputs).
    labels: dict = {}
    # The single label and nation pair that entries written before the slots
    # carry. They stay declared so those entries still load. Nothing reads or
    # writes them any more; an old entry is withheld from each output, under
    # earlier_entry_<input>, until that input sends again.
    originator_nation: str = ""
    releasable_to: list = []
    label_key: str = ""
    label_body: str = ""


class LabelPolicyError(Exception):
    """The label policy could not be loaded. The message carries a reason
    code only, never a value from a file."""


def _no_duplicate_keys(pairs):
    out = {}
    for k, v in pairs:
        if k in out:
            raise ValueError("duplicate_key")
        out[k] = v
    return out


def _read_json_file(path: str):
    try:
        with open(path, "rb") as fh:
            raw = fh.read()
    except OSError:
        raise LabelPolicyError("file_unreadable") from None
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise LabelPolicyError("file_not_utf8") from None
    try:
        return json.loads(text, object_pairs_hook=_no_duplicate_keys)
    except ValueError as exc:
        code = "duplicate_key" if str(exc) == "duplicate_key" else "json_malformed"
        raise LabelPolicyError(code) from None


def _load_policy_file(path: str) -> Policy:
    data = _read_json_file(path)
    try:
        return policy_from_data(data)
    except PolicyError as exc:
        raise LabelPolicyError(
            "; ".join(f"{p.member}: {p.reason}" for p in exc.problems)) from None


def _plain_name(x) -> bool:
    return (isinstance(x, str) and x not in ("", ".", "..")
            and not any(c in x for c in "/\\:\0"))


def _load_active_from_set(path: str) -> Policy:
    """The ACTIVE policy of the index at `path`: {"policy_set": {"active": f,
    "no_body": f, "files": [f, ...]}}, each f a plain file name beside the
    index. Only the active file is read."""
    data = _read_json_file(path)
    idx = data.get("policy_set") if isinstance(data, dict) and len(data) == 1 else None
    if not isinstance(idx, dict) or set(idx) != {"active", "no_body", "files"}:
        raise LabelPolicyError("policy_set_malformed")
    files = idx["files"]
    if (not isinstance(files, list) or not files or not all(_plain_name(f) for f in files)
            or len(set(files)) != len(files)):
        raise LabelPolicyError("policy_set_files_malformed")
    for role in ("active", "no_body"):
        if not isinstance(idx[role], str) or idx[role] not in files:
            raise LabelPolicyError(f"policy_set_{role}_not_in_files")
    return _load_policy_file(os.path.join(os.path.dirname(path), idx["active"]))


def load_label_policy_from_env(environ=None) -> Policy | None:
    """The active label policy named by the environment, or None (label mode
    off) when neither variable is set. Both set, or an unloadable file, raises
    LabelPolicyError. Same variables the label stamp reads."""
    env = os.environ if environ is None else environ
    set_path = (env.get("OPENDDIL_LABEL_POLICY_SET") or "").strip()
    file_path = (env.get("OPENDDIL_LABEL_POLICY_FILE") or "").strip()
    if set_path and file_path:
        raise LabelPolicyError(
            "OPENDDIL_LABEL_POLICY_SET and OPENDDIL_LABEL_POLICY_FILE are both set")
    if not set_path and not file_path:
        return None
    try:
        return _load_active_from_set(set_path) if set_path else _load_policy_file(file_path)
    except LabelPolicyError as exc:
        which = "OPENDDIL_LABEL_POLICY_SET" if set_path else "OPENDDIL_LABEL_POLICY_FILE"
        raise LabelPolicyError(f"{which}: label policy not loaded: {exc}") from None


def make_aggregator_app(
    *,
    region_id: str,
    hq_brokers: str,
    fan_in_topic: str,
    web_port: int,
) -> faust.App:
    # Label mode is decided once, here. A bad policy stops the start: the
    # aggregator never falls back to nation classes by mistake.
    global _LABEL_POLICY
    _LABEL_POLICY = load_label_policy_from_env()
    if _LABEL_POLICY is not None and tally_pb is None:
        raise LabelPolicyError(
            "label mode needs the withheld tally message "
            "(openddil.regional.v1.region_withheld_tally_pb2), which this "
            "contracts package does not have")
    if _LABEL_POLICY is not None:
        log.info("aggregator(%s): label mode on, policy %s",
                 region_id, _LABEL_POLICY.policy_id)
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
    out_withheld_tally = app.topic(_TOPIC_WITHHELD_TALLY, value_type=bytes)

    @app.agent(fan_in)
    async def on_fan_in(stream):
        """Single agent consuming the per-region fan-in topic. Dispatches
        by the envelope's oneof tag. All upstream sources funnel here via
        source Apps (edge-cluster per-asset topics via per-edge source
        Apps + sidecar producer; asset-cm-state via the hq cm-state
        source App)."""
        async for raw in stream:
            if not raw:
                continue
            env = inp_pb.RegionalAggregatorInput()
            try:
                env.ParseFromString(raw)
            except Exception as exc:
                log.warning("aggregator(%s): bad envelope bytes (len=%d): %s",
                            region_id, len(raw), exc)
                continue
            # Defensive cross-check: an envelope tagged with a different
            # region_id is a deployment-time-contract violation per
            # ADR-0023. Log and drop rather than poisoning state.
            if env.region_id and env.region_id != region_id:
                log.warning("aggregator(%s): dropped envelope tagged "
                            "region_id=%r (cross-region leakage?)",
                            region_id, env.region_id)
                continue
            await _dispatch_envelope(env, assets_latest)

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
                out_withheld_tally=out_withheld_tally,
            )

    @app.timer(interval=timedelta(seconds=_HEARTBEAT_S))
    async def heartbeat():
        await sweep_tick.send(value=b"\x01")

    return app


async def _dispatch_envelope(
    env: inp_pb.RegionalAggregatorInput,
    assets_latest,
) -> None:
    asset_id = env.asset_id or ""
    if not asset_id:
        return
    payload = env.WhichOneof("payload")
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
        except Exception:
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
    _carry_labels(state, "logistics", upd.provenance)
    assets_latest[asset_id] = state


async def _apply_derived_sustainment(env, assets_latest) -> None:
    ete = env.derived_sustainment
    asset_id = ete.asset.asset_id or env.asset_id or ""
    if not asset_id:
        return
    state = assets_latest[asset_id]
    # Wear goes out under the label of the record it arrived under. When this
    # record would write a different slot, what is stored came in under
    # another label (or none) and is dropped, not carried into this slot.
    slot = _provenance_slot(ete.provenance)
    stored = dict(state.sustainment_wear or {})
    if stored and (state.labels or {}).get("sustainment") != slot:
        _wear_dropped(len(stored))
        stored = {}
    wear = stored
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
    _carry_labels(state, "sustainment", ete.provenance)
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
    _carry_labels(state, "claim", ete.provenance)
    assets_latest[asset_id] = state


async def _apply_cm_state(envelope_json: dict, assets_latest) -> None:
    asset_id = envelope_json.get("asset_id") or ""
    if not asset_id:
        return
    state = assets_latest[asset_id]
    state.cm_overall_status = int(envelope_json.get("overall_status") or 0)
    state.cm_lifecycle = int(envelope_json.get("lifecycle") or 0)
    state.last_updated_ns = int(time.time() * 1_000_000_000)
    state.last_source_edge_id = envelope_json.get("edge_id") or state.last_source_edge_id
    _set_slot(state, "cm", *_cm_slot_fields(envelope_json))
    assets_latest[asset_id] = state


def _cm_slot_fields(envelope_json: dict):
    """(key, body, nation, release) of a cm-state payload. The nation pair is
    read from the top level, or from a `provenance` member when the top level
    has neither key. The label is the top-level `label` member: its body is
    base64 of the JSON body bytes. Anything unusable gives "" and "". Nothing
    read here is logged."""
    src = envelope_json
    if ("originator_nation" not in envelope_json
            and "releasable_to" not in envelope_json):
        prov = envelope_json.get("provenance")
        if isinstance(prov, dict):
            src = prov
    nation = src.get("originator_nation") or ""
    release = src.get("releasable_to") or []
    nation = str(nation)
    release = [str(x) for x in release] if isinstance(release, list) else []
    key = body = ""
    label = envelope_json.get("label")
    if isinstance(label, dict):
        lkey, lbody = label.get("key"), label.get("body")
        if isinstance(lkey, str) and lkey and isinstance(lbody, str):
            if lkey.startswith("refused:"):
                key = lkey
            else:
                try:
                    body = base64.b64decode(lbody, validate=True).decode("utf-8")
                    key = lkey
                except (binascii.Error, ValueError):
                    body = ""
    return key, body, nation, release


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
    out_withheld_tally,
) -> None:
    snapshot = list(assets_latest.items())
    # An empty table with nothing emitted is one of two cases.
    #  - Cold start: this process has sent no tally for the region. Skip the
    #    emit until an asset has been observed; the projector shows "Awaiting
    #    first emission..." and a reader takes no record to mean unknown, not
    #    zero. (An empty snapshot WITH emitted partials is not cold start:
    #    every class we emitted has vanished and must retire.)
    #  - Emptied: label mode, and this process has sent a tally for this
    #    region. Every contributor may have been withheld, so no class row was
    #    ever emitted, and the last tally on the topic would stay non-zero. So
    #    a zero tally goes out for each such output, every sweep while the
    #    table stays empty (see below).
    # Not covered: after a restart with an empty table this process has no
    # memory of an earlier tally, so it takes the cold-start path and the
    # stale tally stays on the topic.
    emptied = (not snapshot and not emitted and _LABEL_POLICY is not None
               and any(r == region_id for r, _o in _TALLY_SENT))
    if not snapshot and not emitted and not emptied:
        return

    if _LABEL_POLICY is not None and tally_pb is None:
        raise LabelPolicyError(
            "label mode needs the withheld tally message "
            "(openddil.regional.v1.region_withheld_tally_pb2)")

    _count_unreported_rows()

    now_ns = int(time.time() * 1_000_000_000)
    now_ts = Timestamp()
    now_ts.FromNanoseconds(now_ns)

    if emptied:
        for output in _TALLY_OUTPUT_ORDER:
            if (region_id, output) in _TALLY_SENT:
                await _emit_tally(region_id=region_id, output=output,
                                  withheld={}, now_ts=now_ts,
                                  out=out_withheld_tally)
        return

    # ONE PARTIAL PER RELEASABILITY CLASS. Every emission below is computed
    # over ONE class's contributors only, so no number ever contains data its
    # audience cannot see, and each partial is an ordinary labelled row.
    sent: set = set()
    # Label mode (a label policy is active): classes are the full label, each
    # keyed by its lk2 key, and `cls` below IS that key. Nation mode: the
    # nation audience, exactly as before.
    policy = _LABEL_POLICY
    labels: dict = {}  # label_key -> body text, label mode only
    # One partition per output: each output classes an asset by the labels of
    # the inputs that output reads (see _output_inputs).
    emitters = (
        ("fleet", _emit_fleet, out_fleet_summary),
        ("factors", _emit_factors, out_top_factors),
        ("wear", _emit_wear, out_wear_trends),
    )
    for output, emit, topic in emitters:
        if policy is not None:
            by_label, withheld = _partition_by_label(snapshot, policy, output)
            _log_withheld(region_id, output, withheld)
            classes = {k: members for k, (_body, members) in by_label.items()}
            for k, (body, _m) in by_label.items():
                labels[k] = _compact_json(body)
        else:
            classes, withheld = _partition_by_audience(snapshot, output)
            _log_withheld(region_id, output, withheld)
        for cls, members in sorted(classes.items()):
            if await emit(region_id=region_id, cls=cls, members=members,
                          now_ts=now_ts, out=topic,
                          label_body=labels.get(cls) if policy is not None
                          else None):
                sent.add(f"{output}|{cls}")
        if policy is not None:
            await _emit_tally(region_id=region_id, output=output,
                              withheld=withheld, now_ts=now_ts,
                              out=out_withheld_tally)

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
        # A dict value is a label-mode partial and remembers the label it was
        # sent under; a legacy True is a nation-mode partial. Each retires its
        # own way, which is what makes a policy change or a mode switch clean.
        kept = emitted[key]
        retired_label = (kept if isinstance(kept, dict) and kept.get("body")
                         else None)
        await _send_retirement(
            region_id=region_id,
            stream=stream,
            cls=cls,
            retired_label=retired_label,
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
            cls = key.partition("|")[2]
            emitted[key] = ({"key": cls, "body": labels[cls]}
                            if cls in labels else True)


async def _send_retirement(
    *,
    region_id: str,
    stream: str,
    cls: str,
    now_ts,
    out_fleet_summary,
    out_top_factors,
    out_wear_trends,
    retired_label: dict | None = None,
) -> None:
    """Overwrite one vanished (stream, class) partial with an empty row.
    `retired_label` ({"key", "body"}) is set for a label-mode partial: the
    retirement row carries the label it retires."""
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
    if retired_label is not None:
        _stamp_provenance(msg.provenance, region_id, now_ts,
                          _body_releasable(retired_label["body"]),
                          label_key=retired_label["key"],
                          label_body=retired_label["body"])
    else:
        _stamp_provenance(msg.provenance, region_id, now_ts, _class_releasable(cls))
    value = msg.SerializeToString()
    # A send the producer refuses is raised out of the sweep, as before. What
    # the send returns is watched like a class row's.
    pending = await out.send(key=key, value=value)
    _watch_row(pending, region_id=region_id, stream=stream, cls=cls,
               size=len(value), entries=0)


# ROWS THE BROKER DOES NOT TAKE. A label class row has no size cap (see the
# top factors comment in _emit_class); the producer and the broker each have
# a limit. Measured with faust-streaming 0.15.6 and aiokafka 0.11.0 against a
# one-node Redpanda:
#   - A value over the producer's own request limit (faust's
#     producer_max_request_size: 1,000,000 bytes unless set, and this app
#     does not set it) makes `send()` raise ProducerSendError at the call.
#     Left alone, that ended the sweep at that row on every tick: the classes
#     sorted after it got no rows and nothing was retired.
#   - A value under that limit and over the topic's max.message.bytes makes
#     `send()` return; the delivery fails afterwards, on the future `send()`
#     returned, with MessageSizeTooLargeError. Nothing looked at that future,
#     so the row was lost with only the framework's own warning.
#   - Sends after either one are delivered.
# Both are counted here by (stream, cause) since start, and logged with the
# stream, the class, the row's size and its entry count, never its content.
# The sweep goes on to the other rows. This app has no metrics endpoint, so
# the log line carries the running count. The class's last delivered row
# stays on the compacted topic with its old observed_at. It is not retired:
# an empty row would say the class has nothing to report. A retirement row
# is watched the same way (with 0 entries): a delivery that fails afterwards
# is counted here. A retirement the producer refuses at the call is still
# raised out of the sweep.
_ROWS_NOT_SENT: dict = {}

# DELIVERIES NOBODY REPORTED. Three ways a row can end with no answer either
# way. They are counted here by (stream, why) and logged as "delivery
# unknown", at WARNING, apart from the rows above: the row may have arrived.
#   - no_delivery_report: `send()` returned something with no callback hook,
#     so a later failure could not be seen.
#   - delivery_not_reported_by_next_sweep: the delivery had neither succeeded
#     nor failed when the next sweep started. With the broker away the client
#     keeps a row for as long as faust's producer_request_timeout (20 minutes
#     unless set) before it fails it, so this is the early sign. If the row
#     fails later it is counted above as well; if it arrives later the count
#     here is not taken back.
#   - delivery_cancelled: the pending delivery was cancelled before any sweep
#     counted it; a row a sweep already counted is not counted again. A
#     cancel whose callback has not run when the next sweep starts is
#     counted by that sweep, under this word.
# Retirement rows are watched too, with 0 entries.
_ROWS_DELIVERY_UNKNOWN: dict = {}
# (region_id, stream, cls) -> (pending delivery, size, entries), held only
# until the delivery reports.
_ROW_PENDING: dict = {}


def _row_delivery_unknown(region_id: str, stream: str, cls: str, size: int,
                          entries: int, why: str) -> None:
    count = _ROWS_DELIVERY_UNKNOWN.get((stream, why), 0) + 1
    _ROWS_DELIVERY_UNKNOWN[(stream, why)] = count
    log.warning("aggregator(%s): %s row for class %s: delivery unknown (%s): "
                "%d bytes, %d entries; %s rows with delivery unknown for "
                "this cause since start: %d",
                region_id, stream, cls or "<none>", why, size, entries,
                stream, count)


def _count_unreported_rows() -> None:
    """Called when a sweep starts: every row of an earlier sweep whose
    delivery has not reported yet is counted as unknown, once.

    A row still in the table whose delivery is already done has a callback
    that has not run yet. A failure is counted by that callback whenever it
    runs. A cancel is counted by it only while the row is in the table, and
    this function is about to take the row out, so the cancel is counted
    here."""
    for slot in sorted(_ROW_PENDING):
        pending, size, entries = _ROW_PENDING.pop(slot)
        if not pending.done():
            _row_delivery_unknown(slot[0], slot[1], slot[2], size, entries,
                                  "delivery_not_reported_by_next_sweep")
        elif pending.cancelled():
            _row_delivery_unknown(slot[0], slot[1], slot[2], size, entries,
                                  "delivery_cancelled")


# Stored wear dropped because a sustainment record arrived under a different
# label slot: records dropped, and components in them, since start. The one
# reason is the fixed word below; the log line carries it, with counts and
# never an asset id or label text.
_WEAR_DROPPED: dict = {"records": 0, "components": 0}
_WEAR_DROP_REASON = "sustainment_label_changed"


def _wear_dropped(components: int) -> None:
    _WEAR_DROPPED["records"] += 1
    _WEAR_DROPPED["components"] += components
    log.info("aggregator: wear state dropped (%s): %d components; "
             "%d drops so far", _WEAR_DROP_REASON, components,
             _WEAR_DROPPED["records"])


# The earlier_entry_ tally last logged for each (region_id, output).
_EARLIER_ENTRY_LOGGED: dict = {}
_EARLIER_PREFIX = "earlier_entry_"


def _log_withheld(region_id: str, output: str, withheld: dict) -> None:
    """Log one output's withheld tally. The ordinary reasons are logged each
    sweep. The earlier_entry_ reasons have a line of their own, written only
    when that output's tally differs from the one last written."""
    ordinary = {r: n for r, n in withheld.items()
                if not r.startswith(_EARLIER_PREFIX)}
    earlier = {r: n for r, n in withheld.items()
               if r.startswith(_EARLIER_PREFIX)}
    if ordinary:
        log.info("aggregator(%s): %s withheld %d (%s)", region_id, output,
                 sum(ordinary.values()),
                 ", ".join(f"{r}={n}" for r, n in sorted(ordinary.items())))
    key = (region_id, output)
    if earlier == _EARLIER_ENTRY_LOGGED.get(key, {}):
        return
    if earlier:
        _EARLIER_ENTRY_LOGGED[key] = earlier
        log.info("aggregator(%s): %s withheld %d written before per-input "
                 "labels (%s); each stays withheld until that input sends "
                 "again", region_id, output, sum(earlier.values()),
                 ", ".join(f"{r}={n}" for r, n in sorted(earlier.items())))
    else:
        _EARLIER_ENTRY_LOGGED.pop(key, None)
        log.info("aggregator(%s): %s holds no entry written before per-input "
                 "labels any more", region_id, output)


_TALLY_ROLLUP = {"fleet": "FLEET_SUMMARY", "factors": "TOP_FACTORS",
                 "wear": "WEAR_TRENDS"}
# The sweep's output order, fixed.
_TALLY_OUTPUT_ORDER = ("fleet", "factors", "wear")
# The (region_id, output) pairs this process has handed a tally to the send
# for. In process memory only; never cleared.
_TALLY_SENT: set = set()
# Counts left out of a tally since the process started. In the log and in the
# process only; no reader. A tally is built for each output at every sweep,
# each from its own map, so an entry that stays bad is counted again at every
# sweep: this says how often a count was left out, not how many entries are bad.
_TALLY_COUNTS_LEFT_OUT: dict = {"counts": 0}
# A reason name in the tally: a fixed lower-case word, never built from data.
_REASON_NAME = re.compile(r"[a-z][a-z0-9_]{0,63}")
_REASON_REFUSED = "reason_name_refused"


def _tally_reasons(withheld: dict) -> dict:
    """The map that goes into the tally. A count that is not a positive int
    is left out. A reason that is a plain name keeps it; the count of any
    other reason is added under reason_name_refused. The log line for refused
    names holds counts and lengths, never a name: it may hold record text.
    One more error line says how many counts were left out, when any were,
    and how many so far in this process; it holds those numbers only."""
    out: dict = {}
    refused = 0
    refused_total = 0
    lengths = []
    left_out = 0
    for reason, n in withheld.items():
        if not isinstance(n, int) or isinstance(n, bool) or n <= 0:
            left_out += 1
            continue
        if isinstance(reason, str) and _REASON_NAME.fullmatch(reason):
            out[reason] = out.get(reason, 0) + n
            continue
        refused += 1
        refused_total += n
        lengths.append(len(reason) if isinstance(reason, str) else -1)
    if refused:
        out[_REASON_REFUSED] = out.get(_REASON_REFUSED, 0) + refused_total
        log.error("aggregator: %d withheld reason names refused (%s), %d "
                  "contributors counted under it; name lengths (-1 for not "
                  "a string): %s", refused, _REASON_REFUSED, refused_total,
                  lengths)
    if left_out:
        _TALLY_COUNTS_LEFT_OUT["counts"] += left_out
        log.error("aggregator: %d withheld counts left out of the tally "
                  "(not a positive whole number); %d so far", left_out,
                  _TALLY_COUNTS_LEFT_OUT["counts"])
    return out


# A TALLY SEND TO A TOPIC THAT DOES NOT EXIST. Measured with faust-streaming
# 0.15.6, aiokafka 0.11.0 and Redpanda with auto-create off: faust does not
# create `region-withheld-tally`, and a send to it does not return. aiokafka
# polls for the topic's metadata every 100 ms until the producer's request
# timeout (faust's producer_request_timeout, 1200 s unless set), and only then
# raises UnknownTopicOrPartitionError, which faust wraps in ProducerSendError.
# Unbounded, the sweep stalled at the first tally: the other outputs' rows
# were not sent, no further sweep ran, and nothing was counted for 20
# minutes. With a known topic the send returns at once (the row is queued),
# so the bound only cuts a send that is waiting on metadata or on a full
# buffer. A send cut off is counted under stream "tally", cause
# "send_timed_out", in _ROWS_NOT_SENT and logged by _row_not_sent; the sweep
# goes on. Only the tally is bounded, not the class or retirement rows.
async def _emit_tally(*, region_id: str, output: str, withheld: dict,
                      now_ts: Timestamp, out) -> None:
    """Send one output's withheld tally: counts by reason and nothing else.
    It is sent every sweep, also at zero, and is never retired."""
    msg = tally_pb.RegionWithheldTally(
        region_id=region_id,
        rollup=tally_pb.RegionRollup.Value(
            "REGION_ROLLUP_" + _TALLY_ROLLUP[output]))
    for reason, n in _tally_reasons(withheld).items():
        msg.withheld_by_reason[reason] = n
    msg.withheld_total = sum(msg.withheld_by_reason.values())
    msg.observed_at.CopyFrom(now_ts)
    _stamp_provenance(msg.provenance, region_id, now_ts)
    rollup = tally_pb.RegionRollup.Name(msg.rollup)[len("REGION_ROLLUP_"):].lower()
    _TALLY_SENT.add((region_id, output))
    value = msg.SerializeToString()
    entries = len(msg.withheld_by_reason)
    try:
        await asyncio.wait_for(
            _send_row(out, region_id=region_id, stream="tally", cls=rollup,
                      value=value, entries=entries,
                      key=msg.region_id + "|" + rollup),
            timeout=_TALLY_SEND_TIMEOUT_S)
    except asyncio.TimeoutError:
        _row_not_sent(region_id, "tally", rollup, len(value), entries,
                      "send_timed_out")


def _row_not_sent(region_id: str, stream: str, cls: str, size: int,
                  entries: int, cause: str) -> None:
    count = _ROWS_NOT_SENT.get((stream, cause), 0) + 1
    _ROWS_NOT_SENT[(stream, cause)] = count
    log.error("aggregator(%s): %s row for class %s not sent (%s): %d bytes, "
              "%d entries; the class keeps its last delivered row; %s rows "
              "not sent for this cause since start: %d",
              region_id, stream, cls or "<none>", cause, size, entries,
              stream, count)


async def _send_row(out, *, region_id: str, stream: str, cls: str,
                    value: bytes, entries: int,
                    key: str | None = None) -> None:
    """Send one class row (or, with `key`, a record under that key). A send the producer refuses, or a delivery that
    fails afterwards, is counted and logged (see ROWS THE BROKER DOES NOT
    TAKE) and never raised. A delivery nobody reports is counted apart (see
    DELIVERIES NOBODY REPORTED). Any other exception is raised as before."""
    size = len(value)
    try:
        # `out` is one of the four output topics, handed in by the caller.
        # The notes name them for tests/test_produces_manifest.py, which
        # cannot follow a topic passed as an argument. Any change to a place
        # that sends to a topic needs `python -m pytest
        # tests/test_produces_manifest.py` from the repository root too.
        pending = await out.send(  # produces: region-fleet-summary
            key=(key if key is not None
                 else _partial_key(region_id, cls)),  # produces: region-top-factors
            value=value,  # produces: region-wear-trends
            # produces: region-withheld-tally
        )
    except ProducerSendError as exc:
        _row_not_sent(region_id, stream, cls, size, entries,
                      type(exc.__cause__ or exc).__name__)
        return
    _watch_row(pending, region_id=region_id, stream=stream, cls=cls,
               size=size, entries=entries)


def _watch_row(pending, *, region_id: str, stream: str, cls: str, size: int,
               entries: int) -> None:
    """What a row's send returned: hold it until it reports, and count a
    delivery that fails or is cancelled. Shared by the class rows and the
    retirement rows."""
    watch = getattr(pending, "add_done_callback", None)
    if watch is None:
        _row_delivery_unknown(region_id, stream, cls, size, entries,
                              "no_delivery_report")
        return
    slot = (region_id, stream, cls)
    held = (pending, size, entries)
    _ROW_PENDING[slot] = held

    def _delivered(fut) -> None:
        # Still in the table: no sweep has counted this row as unknown yet.
        # A cancelled delivery is counted only then, so a row is never
        # counted as unknown twice.
        still_held = _ROW_PENDING.get(slot) is held
        if still_held:
            del _ROW_PENDING[slot]
        if fut.cancelled():
            if still_held:
                _row_delivery_unknown(region_id, stream, cls, size, entries,
                                      "delivery_cancelled")
            return
        exc = fut.exception()
        if exc is not None:
            _row_not_sent(region_id, stream, cls, size, entries,
                          type(exc).__name__)

    watch(_delivered)


def _class_releasable(cls: str) -> list:
    """releasable_to for a class: its members, sorted. The one derivation
    shared by live partials and their retirements."""
    return sorted(x for x in cls.split(",") if x)


def _class_stamp(cls: str, label_body: str | None):
    """(releasable_to, stamp kwargs) of one class's rows.

    The class IS the audience. A partial claims no originator -- its class
    is who may see it, not who wrote it -- so the §4 disjunction's first
    branch stays closed and access is decided by the class alone.
    In label mode `cls` is a label key, not a nation list: release comes
    from the class label's nation value, and _class_releasable must not see it.
    """
    if label_body is not None:
        return (_body_releasable(label_body),
                {"label_key": cls, "label_body": label_body})
    return _class_releasable(cls), {}


async def _emit_fleet(
    *,
    region_id: str,
    cls: str,
    members,
    now_ts,
    out,
    label_body: str | None = None,
) -> bool:
    """Send one class's fleet summary row; return True (a fleet row is always
    sent). `label_body` is set in label mode: `cls` is then the label key and
    the row carries that label."""
    releasable, stamp = _class_stamp(cls, label_body)
    # ADR-0044 §3: an asset with a terminal operational_status is counted in
    # its own destroyed/deactivated/removed column and NOT in a severity
    # bucket -- the claim made once at the edge (sim-dis-mapping.yaml:306)
    # is adopted here, never re-derived from logistics/cm-state. asset_count
    # is the whole partition: buckets + the three terminal counters.
    counts = {
        "nominal": 0, "degraded": 0, "critical": 0, "non_operational": 0,
        "destroyed": 0, "deactivated": 0, "removed": 0,
    }
    for _asset_id, state in members:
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
    _stamp_provenance(fs_msg.provenance, region_id, now_ts, releasable, **stamp)
    await _send_row(out, region_id=region_id, stream="fleet",
                    cls=cls, value=fs_msg.SerializeToString(),
                    entries=fs_msg.asset_count)
    return True


async def _emit_factors(
    *,
    region_id: str,
    cls: str,
    members,
    now_ts,
    out,
    label_body: str | None = None,
) -> bool:
    """Send one class's top factors row if it has any factor; return True when
    a row was sent. A row the broker did not take still counts, so the class's
    last delivered row is not retired (see ROWS THE BROKER DOES NOT TAKE)."""
    releasable, stamp = _class_stamp(cls, label_body)
    factor_counts: dict[str, dict] = {}  # factor_id -> {count, severity_breakdown}
    for _asset_id, state in members:
        for factor_id, sev_name in (state.logistics_factors or []):
            entry = factor_counts.setdefault(
                factor_id,
                {"count": 0, "severity_breakdown": {}},
            )
            entry["count"] += 1
            br = entry["severity_breakdown"]
            br[sev_name] = br.get(sev_name, 0) + 1
    # Sort by count, descending. A label class row carries every factor's
    # count (ADR-0055 §3a): a reader admitted to several classes adds the rows
    # and ranks afterwards, and a cut per class would drop a factor that leads
    # the region while ranking below N in each class. Nothing caps the row:
    # it holds one entry per distinct factor id in the latest status of the
    # class's assets. The ids are free text set by the edge evaluators, and
    # there is no catalogue of them to check against, so the row's size
    # follows what the edges report. An id leaves the row when no asset's
    # latest status carries it. Nation mode keeps its top-N cut. A row that
    # grows past what the producer or the broker takes is not sent: it is
    # counted and logged, and the class keeps its last delivered row (see
    # ROWS THE BROKER DOES NOT TAKE).
    sorted_factors = sorted(
        factor_counts.items(),
        key=lambda kv: kv[1]["count"],
        reverse=True,
    )
    if label_body is None:
        sorted_factors = sorted_factors[:_TOP_FACTORS_N]
    if not sorted_factors:
        return False
    tf_msg = tf_pb.RegionTopFactors(region_id=region_id)
    for factor_id, entry in sorted_factors:
        fc = tf_msg.factors.add()
        fc.factor_id = factor_id
        fc.count = entry["count"]
        for sev_name, c in entry["severity_breakdown"].items():
            fc.severity_breakdown[sev_name] = c
    tf_msg.observed_at.CopyFrom(now_ts)
    _stamp_provenance(tf_msg.provenance, region_id, now_ts, releasable, **stamp)
    await _send_row(out, region_id=region_id, stream="factors",
                    cls=cls, value=tf_msg.SerializeToString(),
                    entries=len(tf_msg.factors))
    return True


async def _emit_wear(
    *,
    region_id: str,
    cls: str,
    members,
    now_ts,
    out,
    label_body: str | None = None,
) -> bool:
    """Send one class's wear trends row if it has any component; return True
    when a row was sent (a refused row still counts, as for factors)."""
    releasable, stamp = _class_stamp(cls, label_body)
    # Per the mixed-unit handling rule: group by (component_id, unit).
    # Each bucket gets its own ComponentWearTrend row.
    by_comp_unit: dict[tuple[str, str], list[float]] = {}
    for _asset_id, state in members:
        for comp_id, entry in (state.sustainment_wear or {}).items():
            unit = (entry or {}).get("unit") or ""
            rul = (entry or {}).get("rul")
            if rul is None:
                continue
            by_comp_unit.setdefault((comp_id, unit), []).append(float(rul))
    if not by_comp_unit:
        return False
    wt_msg = wt_pb.RegionWearTrends(region_id=region_id)
    for (comp_id, unit), ruls in sorted(by_comp_unit.items()):
        cw = wt_msg.components.add()
        cw.component_id = comp_id
        cw.unit = unit
        cw.mean_rul_remaining = sum(ruls) / len(ruls)
        cw.asset_count = len(ruls)
    wt_msg.observed_at.CopyFrom(now_ts)
    _stamp_provenance(wt_msg.provenance, region_id, now_ts, releasable, **stamp)
    await _send_row(out, region_id=region_id, stream="wear",
                    cls=cls, value=wt_msg.SerializeToString(),
                    entries=len(wt_msg.components))
    return True


def _set_slot(state, name: str, key: str, body: str, nation: str,
              release: list) -> None:
    """Write one input's label slot whole, replacing the dict."""
    slots = dict(state.labels or {})
    slots[name] = {"key": key, "body": body, "nation": nation,
                   "release": list(release)}
    state.labels = slots


def _provenance_slot(provenance) -> dict:
    """The slot a record's provenance describes: key, body, nation, release.
    The one place that reads a provenance for a slot."""
    nation = getattr(provenance, "originator_nation", "") or ""
    release = list(getattr(provenance, "releasable_to", None) or [])
    key = body = ""
    # Only the proto provenance reaches here.
    has_label = getattr(provenance, "HasField", None)
    if has_label is not None and provenance.HasField("label"):
        try:
            body = bytes(provenance.label.body).decode("utf-8")
        except UnicodeDecodeError:
            body = ""
        key = provenance.label.key
    return {"key": key, "body": body, "nation": nation, "release": release}


def _carry_labels(state, input_name: str, provenance) -> None:
    """Write `input_name`'s slot from a record's provenance. The slot
    describes this record only: a record with no label or no nation leaves
    an empty value there, and the earlier value is not kept."""
    slot = _provenance_slot(provenance)
    _set_slot(state, input_name, slot["key"], slot["body"], slot["nation"],
              slot["release"])


def _slot_audience(slot) -> frozenset:
    """Who may see this ONE input of an asset, from its slot (or None).

    The §4 predicate is a disjunction, so a row is visible to its own
    originator nation as well as to everyone it was released to:

        audience(input) = {nation} u release

    Intersecting bare release lists ignored the first half and made
    rollups invisible to the very nation entitled to every contributor -- a
    floor that denied the only audience that should have passed.
    """
    if not slot:
        return frozenset()
    out = set(slot.get("release") or [])
    nation = slot.get("nation") or ""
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


def _compact_json(body) -> str:
    return json.dumps(body, sort_keys=True, separators=(",", ":"))


def _body_releasable(body_text: str) -> list:
    """releasable_to of a class row: the nation release list of its label
    body (the rollup marker's `release`), sorted."""
    try:
        rel = json.loads(body_text)["dims"]["nation"]["release"]
        return sorted(str(x) for x in rel)
    except (ValueError, KeyError, TypeError):
        return []


def _seen(state, name: str) -> bool:
    """True when `name`'s input has been applied to this asset: its slot
    exists, or the state holds that input's data without a slot (an entry
    written before the slots)."""
    if name in (state.labels or {}):
        return True
    if name == "logistics":
        return bool(state.logistics_severity != 0 or state.logistics_factors)
    if name == "cm":
        return bool(state.cm_overall_status != 0 or state.cm_lifecycle != 0)
    if name == "sustainment":
        return bool(state.sustainment_wear)
    if name == "claim":
        return state.operational_status != ""
    return False


def _output_inputs(state, output: str) -> list:
    """The seen inputs of `output` for this asset, in the order logistics, cm.

    fleet reads the operational claim alone once the asset has a terminal
    status, and logistics and CM before that; factors read logistics; wear
    reads sustainment. A wear row holds only what arrived under the current
    sustainment label: stored wear is dropped when a record arrives under a
    different slot (see _apply_derived_sustainment)."""
    if output == "fleet":
        names = (["claim"] if state.operational_status != ""
                 else ["logistics", "cm"])
    elif output == "factors":
        names = ["logistics"]
    else:
        names = ["sustainment"]
    return [n for n in names if _seen(state, n)]


def _earlier_entry_reason(state, names) -> str | None:
    """`earlier_entry_<name>` for the first of `names` that holds data but has
    no slot (an entry written before the slots), else None."""
    slots = state.labels or {}
    for name in names:
        if name not in slots:
            return f"{_EARLIER_PREFIX}{name}"
    return None


def _slot_label(state, name: str, policy):
    """(label | None, reason | None) for one input of one asset."""
    slot = (state.labels or {}).get(name) or {}
    key = slot.get("key") or ""
    if not key or key.startswith("refused:"):
        return None, f"input_unlabelled_{name}"
    try:
        body = json.loads(slot.get("body") or "")
    except (ValueError, TypeError):
        return None, f"input_unlabelled_{name}"
    if not isinstance(body, dict):
        return None, f"input_unlabelled_{name}"
    if body.get("policy") != policy.policy_id:
        return None, OTHER_POLICY
    label = label_from_body(body)
    if label is None:
        return None, NOT_ADMISSIBLE
    return label, None


def _output_label(state, output: str, policy):
    """(label | None, reason | None) of one asset for one output. One usable
    label is that label; two are combined by high_water. The first input that
    fails decides the reason. A fleet asset with no seen input is `no_input`;
    for the other outputs the caller has already left such an asset out.
    The library returns None from high_water only for a label that does not
    validate, which _slot_label has already refused, so `high_water_failed`
    is a guard."""
    names = _output_inputs(state, output)
    if not names:
        return None, ("no_input" if output == "fleet" else None)
    early = _earlier_entry_reason(state, names)
    if early:
        return None, early
    labels = []
    for name in names:
        label, why = _slot_label(state, name, policy)
        if why:
            return None, why
        labels.append(label)
    if len(labels) == 1:
        return labels[0], None
    label = high_water(labels, policy.declaration, single_authorship=True)
    if label is None:
        return None, "high_water_failed"
    return label, None


def _partition_by_label(snapshot, policy, output: str):
    """Label mode. Group the assets of one output by full label under the
    active policy.

    Returns ({label_key: (body, [(asset_id, state), ...])}, {reason: count}).
    An asset with no usable label for this output forms no class and is only
    counted under its reason (see _output_label). An asset that does not take
    part in a factors or wear output is skipped. A class that gets no key is
    withheld whole (class_key_<reason>); no row is ever emitted without a key.
    The tally holds counts, never asset ids.
    """
    declaration = policy.declaration
    by_id = {}
    contributors = []
    withheld: dict = {}
    for asset_id, state in snapshot:
        if output != "fleet" and not _output_inputs(state, output):
            continue
        label, why = _output_label(state, output, policy)
        if why:
            withheld[why] = withheld.get(why, 0) + 1
            continue
        by_id[asset_id] = state
        contributors.append((asset_id, label))
    split = split_by_audience(contributors, declaration)
    for reason, n in split.withheld_by_reason:
        withheld[reason] = withheld.get(reason, 0) + n
    classes = {}
    for cls in split.classes:
        res = class_key(cls.label, declaration)
        if isinstance(res, NoKey):
            reason = f"class_key_{res.reason}"
            withheld[reason] = withheld.get(reason, 0) + len(cls.members)
            continue
        label_key, body = res
        classes[label_key] = (body, [(a, by_id[a]) for a in cls.members])
    return classes, withheld


def _partial_key(region_id: str, cls: str) -> str:
    """Kafka key for one partial.

    MUST include the class. These are COMPACTED topics keyed for upsert, so
    keying every partial on region_id alone would have the three partials
    overwrite one another and leave whichever emitted last standing as if it
    were the whole region -- a wrong number that looks like a right one, and
    the exact failure the partition exists to prevent.
    """
    return region_id + "|" + cls


def _partition_by_audience(snapshot, output: str):
    """Group contributors into equivalence classes of effective audience.

    WHY PARTITION RATHER THAN INTERSECT. One row per region cannot express
    the right access rule. Each output partitions on its own inputs' slots
    (see _output_inputs). Measured on region-east: fourteen contributors in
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

    Returns ({class key: [(asset_id, state), ...]}, {reason: count}). An
    entry written before the slots has data for an input and no slot for it;
    it is in no class and is counted under earlier_entry_<input>. An asset
    with no nation pair on one input it reads (its latest CM record, or its
    latest logistics record), while another input it reads has one, is in no
    class and is counted once, under input_no_nation_cm or
    input_no_nation_logistics for the input with no pair: without the count
    that input alone would intersect the audience to the empty set and the
    asset would sit, uncounted, in the class released to nobody. If more
    than one input had no pair while another had one (not possible today:
    only fleet reads two of these inputs), the asset is counted once, under
    the first such input in the order logistics, cm. An asset with no pair
    on any input it reads stays in that class, as before. The tally holds
    counts, never asset ids.
    """
    buckets: dict = {}
    withheld: dict = {}
    for asset_id, state in snapshot:
        names = _output_inputs(state, output)
        if not names and output != "fleet":
            continue
        reason = _earlier_entry_reason(state, names)
        if reason:
            withheld[reason] = withheld.get(reason, 0) + 1
            continue
        slots = state.labels or {}
        audiences = {n: _slot_audience(slots.get(n)) for n in names}
        empty = next((n for n in names if not audiences[n]
                      and n in _NO_NATION_REASON
                      and any(audiences[m] for m in names if m != n)), None)
        if empty is not None:
            key = _NO_NATION_REASON[empty]
            withheld[key] = withheld.get(key, 0) + 1
            continue
        audience = None
        for name in names:
            part = _slot_audience(slots.get(name))
            audience = part if audience is None else audience & part
        # A fleet asset with no seen input is in the empty class.
        buckets.setdefault(_class_key(audience or frozenset()), []).append(
            (asset_id, state))
    return buckets, withheld


def _stamp_provenance(provenance, region_id: str, now_ts: Timestamp,
                      releasable_to: list | None = None, *,
                      label_key: str | None = None,
                      label_body: str | None = None) -> None:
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

    # Label mode: the class row carries its label. The body is the compact
    # JSON the key was computed from; the policy id is read from it.
    if label_key is not None and label_body is not None:
        body = json.loads(label_body)
        provenance.label.policy = str(body.get("policy") or "")
        provenance.label.v = int(body.get("v") or 2)
        provenance.label.key = label_key
        provenance.label.body = label_body.encode("utf-8")
        provenance.label_declared_under = provenance.label.policy
