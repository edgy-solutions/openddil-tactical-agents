"""The pure per-sample core: one raw message in, new state and sends out.

No faust import, so everything the runner does per record is testable
without a broker. The order is the engine's original one: the state is
written first, then outputs are built and sent, so a failure while building
an output never loses the accumulated state.
"""
from __future__ import annotations

import copy
import json
import logging
import os
from collections import Counter
from typing import Callable

from openddil.telemetry.v1 import telemetry_pb2 as pb

from algorithm_runtime import outputs, roles
from algorithm_runtime.contract import COUNTS_KEY
from algorithm_runtime.declaration import Declaration, config_hash

log = logging.getLogger("algorithm_runtime")


_UNSET = object()
# Output kinds sent with a bytes key although unstamped (the element path sent
# its window as `aid.encode()`).
BYTES_KEY_KINDS = ("element_window",)


def parse_envelope(raw: bytes) -> dict | None:
    """The decoded element envelope, or None when `raw` is not JSON or not a
    JSON object."""
    try:
        env = json.loads(raw)
    except Exception:  # noqa: BLE001 - skip-not-crash, as the old element agent
        return None
    return env if isinstance(env, dict) else None


def envelope_asset(raw: bytes) -> str:
    """asset_id of a json-envelope message, or "" when it has none (a str,
    non-empty), the gate the old element agent applied."""
    env = parse_envelope(raw)
    aid = env.get("asset_id") if env is not None else None
    return aid if isinstance(aid, str) and aid else ""


def _read_envelope(raw: bytes, parsed, counters: Counter):
    """The json-envelope input's gates, in the old agent's order: parse (an
    object), a str asset_id, and a rollup the envelope produces. A rollup that
    raises is a skip of its own (the old agent had no handler and stopped).
    Returns (env, extracted roles) or None for a skip."""
    env = parse_envelope(raw) if parsed is _UNSET else parsed
    if env is None:
        log.warning("element envelope is not a JSON object; skipped")
        counters["envelope_unreadable"] += 1
        return None
    aid = env.get("asset_id")
    if not aid or not isinstance(aid, str):
        counters["no_asset_id"] += 1
        return None
    from element_rollup import rollup_from_envelope  # host side, shared with the element window path
    try:
        rollup = rollup_from_envelope(env)
    except Exception as exc:  # noqa: BLE001 - a malformed envelope skips, never the stream
        log.warning("element envelope for %s: rollup raised %r; skipped", aid, exc)
        counters["rollup_raised"] += 1
        return None
    if rollup is None:
        counters["no_rollup"] += 1
        return None
    return env


def default_state(decl: Declaration) -> dict:
    """A fresh state: each asset gets its own copy of every default, so an
    object field is never shared between assets."""
    return {f.name: copy.deepcopy(f.default) for f in decl.state_fields}


def _stamp_hash(unit, decl: Declaration) -> str:
    h = getattr(unit, "_config_hash", None)
    if h is None:
        h = config_hash(decl.unit, decl.version, unit.params)
        unit._config_hash = h
    return h


def _take_counts(decl: Declaration, asset_id: str, counts, counters: Counter) -> None:
    """Add a step's counts (contract.COUNTS_KEY) to `counters` as unit.<name>.

    Prefixed so a unit's count can never be read as one of the core's own. All
    or nothing: a mapping that is not {non-empty str: int > 0} adds no count
    and is counted `counts_refused` once."""
    if counts is None:
        return
    if not (isinstance(counts, dict) and all(
            isinstance(k, str) and k and type(v) is int and v > 0 for k, v in counts.items())):
        log.warning("%s: counts refused for asset %s: %r", decl.unit, asset_id, counts)
        counters["counts_refused"] += 1
        return
    for name, n in counts.items():
        counters[f"unit.{name}"] += n


def process_one(unit, decl: Declaration, raw: bytes, state: dict | None,
                record_time_ns: int | None = None, *,
                window_rollup: Callable[[str], object] | None = None,
                window_trends: Callable[[str], object] | None = None,
                on_payload: Callable[[str, str, object], None] | None = None,
                parsed=_UNSET):
    """Returns (new_state or None, [(topic, key_bytes, message)], counters).

    A None state means "write nothing": the sample was skipped (unparseable,
    no asset_id, a required role absent) or `step` raised. Skips never touch
    state.

    `record_time_ns` is the input record's broker time (ms * 1_000_000); the
    `record_time_ns` role is present only when it is given, so a unit that
    requires the role skips (and counts) every record it is not given.
    `window_rollup(asset_id)` is the host's hook for a `window` output: it
    returns the asset's element rollup, or None. `window_trends(asset_id)` is
    the host's hook for an `element_window` output: the last `window` payload
    the trends unit emitted for the asset, or None. `on_payload(asset_id, kind,
    payload)` is called with each payload that built without refusal.

    State is copied one level (`dict(state)`), not deep: a durable unit's
    fields are scalars, so that is a full copy for it, but a memory unit's
    `object` field is shared with the caller's. A `step` that raises can
    therefore leave a partial update in an object it had already changed (the
    old in-line agent had no handler at all, so a raise there lost the sample
    and kept the same partial state)."""
    counters: Counter = Counter()
    if decl.input_format == "json-envelope":
        # `parsed` (a decoded envelope, or None for an unreadable one) lets the
        # caller that already parsed it for the asset key spare a second parse.
        evt = _read_envelope(raw, parsed, counters)
        if evt is None:
            return None, [], counters
        asset_id = evt["asset_id"]
        extracted = roles.extract_envelope(evt, {r.role for r in decl.roles})
    else:
        try:
            evt = pb.EntityTelemetryEvent()
            evt.ParseFromString(raw)
        except Exception as exc:  # noqa: BLE001 - parse errors are skip-not-crash
            log.warning("%s: failed to parse EntityTelemetryEvent: %s", decl.unit, exc)
            counters["parse_failed"] += 1
            return None, [], counters

        asset_id = evt.asset.asset_id
        if not asset_id:
            counters["no_asset_id"] += 1
            return None, [], counters

        extracted = roles.extract(evt, {r.role for r in decl.roles})
        fallback = extracted.pop("sample_time_fallback", False)
        if fallback:
            counters["sample_time_fallback"] += 1
        extracted["sample_time_fallback"] = fallback
        for _role in extracted.pop("role_unconvertible", ()):
            counters["role_unconvertible"] += 1
    if record_time_ns is not None:
        extracted["record_time_ns"] = record_time_ns
    sample = {r.role: extracted[r.role] for r in decl.roles if r.role in extracted}
    missing = [r.role for r in decl.roles if r.required and r.role not in sample]
    if missing:
        counters["required_role_absent"] += 1
        return None, [], counters

    work = dict(state) if state is not None else default_state(decl)
    # A transition output is the host's to enforce: remember the watched field
    # as the step found it, to see whether the step changed it.
    watched = {o.on_change_of: copy.deepcopy(work.get(o.on_change_of))
               for o in decl.outputs if o.output_class == "transition"}
    try:
        result = unit.step(sample, work)
    except Exception:  # noqa: BLE001 - a unit bug skips the sample, never the stream
        log.exception("%s: step raised for asset %s; sample skipped", decl.unit, asset_id)
        counters["step_failed"] += 1
        return None, [], counters

    if set(work) != {f.name for f in decl.state_fields}:
        # State is the declared fields and nothing else; the table record
        # could not hold more, and a silently dropped field is a lost one.
        log.error("%s: step changed the state's keys for asset %s; sample skipped", decl.unit, asset_id)
        counters["step_failed"] += 1
        return None, [], counters

    sends = []
    stamp = _stamp_hash(unit, decl)
    tier = os.environ["OPENDDIL_EDGE_ID"]
    declared = {o.kind: o for o in decl.outputs}
    result = dict(result or {})
    _take_counts(decl, asset_id, result.pop(COUNTS_KEY, None), counters)
    # Declaration order, so a unit's outputs go out in the order its YAML names
    # them; a kind the declaration lacks is refused below, after the rest.
    order = [o.kind for o in decl.outputs if o.kind in result] + [k for k in result if k not in declared]
    for kind in order:
        payload = result[kind]
        out = declared.get(kind)
        if out is not None and out.output_class == "transition" and work[out.on_change_of] == watched[out.on_change_of]:
            counters["transition_suppressed"] += 1
            continue
        if out is not None and out.many:
            # A list of payloads, sent in order; an empty list sends nothing.
            if not isinstance(payload, (list, tuple)):
                log.warning("%s: output refused for asset %s: %r is a many output and needs a list",
                            decl.unit, asset_id, kind)
                counters["output_refused"] += 1
                continue
            payloads = list(payload)
        else:
            payloads = [payload]
        for payload in payloads:
            try:
                if out is None:
                    raise outputs.OutputError(f"{decl.unit} returned undeclared output kind {kind!r}")
                msg = outputs.build_payload(kind, payload)
                extra = {}
                if kind == "window" and window_rollup is not None:
                    extra["rollup"] = window_rollup(asset_id)
                if kind == "element_window":
                    extra["window_trends"] = window_trends
                evt_out = outputs.build_event(
                    evt, msg, out, unit=decl.unit, version=decl.version,
                    config_hash=stamp, tier=tier, raw=raw, params=unit.params, **extra,
                )
                if on_payload is not None:
                    on_payload(asset_id, kind, payload)
            except outputs.OutputError as exc:
                log.warning("%s: output refused for asset %s: %s", decl.unit, asset_id, exc)
                counters["output_refused"] += 1
                continue
            # An unstamped output keeps its old send's key: a str, except the
            # element window, which was always sent with bytes.
            as_str = out.stamp == "none" and kind not in BYTES_KEY_KINDS
            sends.append((out.topic, asset_id if as_str else asset_id.encode(), evt_out))
    return work, sends, counters
