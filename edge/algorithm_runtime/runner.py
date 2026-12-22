"""Faust wiring for declared units. The ONLY module here that imports faust.

`register(app)` loads the enabled units and, for each, builds its durable
state table and one agent on its input topic. The agent is separate from
faust_edge.py's own agents: its own consumer, its own table, its own output
topic. That separation is the input/output seam (ADR-0020): a unit does not
reach into faust-edge's element buffers, and
faust-edge does not see a unit's state. The call in faust_edge.py is the only
coupling; to extract the runner into its own service, delete that import and
call and give the new service its own `faust.App`.

Everything that can be wrong with the deployment is refused here, at startup,
with the fix named. A runner that started on defaults after being handed a
setting it no longer reads would produce plausible wrong numbers.
"""
from __future__ import annotations

import logging

import faust
from openddil.telemetry.v1 import telemetry_pb2 as pb

from algorithm_runtime import declaration, outputs
from algorithm_runtime.contract import Unit
# The host-neutral half lives in units.py; these names stay importable here.
from algorithm_runtime.units import (  # noqa: F401
    _LEGACY_UNIT_ENV, StartupRefusal, Wiring, _asset_key, _count, _limit, _refuse_legacy_env,
    _refuse_unrunnable, load_enabled, ns_from_ms)

log = logging.getLogger("algorithm_runtime")


def make_record_class(decl: declaration.Declaration) -> type:
    """The faust Record for a unit's state, from its declared fields in
    order. The namespace is the declared one so an existing changelog's
    records load into it unchanged."""
    annotations, body = {}, {}
    for f in decl.state_fields:
        if f.persistence == "memory":
            continue          # not in the record: the runner holds it per asset
        base = {"number": float, "integer": int, "string": str}[f.type]
        annotations[f.name] = (base | None) if f.nullable else base
        body[f.name] = f.default
    body["__annotations__"] = annotations
    name = decl.state_record_namespace.rsplit(".", 1)[-1]
    return type(name, (faust.Record,), body,
                serializer="json", namespace=decl.state_record_namespace)


class Runner:
    """What `register` hands back: the wired units and what the host reads
    from them."""

    def __init__(self):
        self.wirings: dict[str, Wiring] = {}
        self._last_window: dict[str, dict] = {}
        # The latest element rollup per asset, kept from each `element_window`
        # output. In memory, per process: a restart starts it empty.
        self._last_rollup: dict[str, object] = {}

    def last_window(self, asset_id: str):
        """The last `window` payload (the unit's dict) emitted for the asset,
        or None. The element path builds its window from it."""
        return self._last_window.get(asset_id)

    def last_rollup(self, asset_id: str):
        """The element rollup (a winpb.ElementRollup) of the last `element_window`
        emitted for the asset, or None. A `window` output attaches it."""
        return self._last_rollup.get(asset_id)


def record_time_ns(message) -> int | None:
    """The Faust message's broker timestamp (seconds, float) as ns, ms * 1e6."""
    ts = getattr(message, "timestamp", None)
    return None if ts is None else ns_from_ms(int(round(ts * 1000)))


def register(app: faust.App, window_rollup=None) -> Runner:
    """Register every enabled unit into the host Faust app.

    Per unit adds one `@app.agent` consumer of its input topic, one durable
    Table (RocksDB-backed, changelog-replicated, asset_id-keyed — ADR-0022
    compliant) unless the unit declares memory state, and production to its
    declared output topic. Call once, at faust_edge.py module load: a second
    call on the same app would register duplicate agents and tables.

    `window_rollup(asset_id)` is the host's hook for `window` outputs: it
    returns the element rollup to attach, or None. It defaults to the runner's
    own store, which the `element_window` outputs fill. Returns the `Runner`."""
    loaded = load_enabled(check=lambda loaded: _refuse_unrunnable(loaded), bindings=pb)

    runner = Runner()
    if window_rollup is None:
        window_rollup = runner._last_rollup.get
    for decl, unit, params in loaded:
        _wire(app, decl, unit, params, runner, window_rollup)
    return runner


def _wire(app: faust.App, decl: declaration.Declaration, unit: Unit, params: dict,
          runner: Runner, window_rollup) -> None:
    durable = decl.state_persistence == "durable"
    in_topic = app.topic(decl.input_topic, value_type=bytes)
    out_topics = {o.topic: app.topic(o.topic, value_type=bytes) for o in decl.outputs}
    if durable:
        record_cls = make_record_class(decl)
        table = app.Table(
            decl.state_table,
            default=record_cls,
            # MUST match the input topic's partition count. See
            # openddil-tactical-agents/README.md "Faust Tables — the
            # partition-count invariant" — the rule is strict-but-invisible
            # (Faust only enforces strictly when the app has >1 Table). If
            # you re-partition the source for parallelism, every Table in
            # the app must change together — no per-Table autonomy.
            partitions=decl.state_partitions,
        )
    log.info(
        "algorithm unit registered: unit=%s version=%s config_hash=%s params=%s persistence=%s",
        decl.unit, decl.version, declaration.config_hash(decl.unit, decl.version, params), params,
        decl.state_persistence,
    )
    wiring = Wiring(unit, decl, window_rollup, runner._last_window, runner._last_rollup)
    runner.wirings[decl.unit] = wiring
    names = [f.name for f in decl.state_fields if f.persistence != "memory"]

    @app.agent(in_topic, name=f"algorithm.{decl.unit}")
    async def algorithm_process(stream):
        async for raw in stream:
            event = faust.current_event()
            rt_ns = record_time_ns(event.message) if event is not None else None
            if durable:
                asset_key = _asset_key(raw)
                rec = table[asset_key] if asset_key else None
                state = {n: getattr(rec, n) for n in names} if rec is not None else None
                new_state, sends = wiring.process(raw, rt_ns, state)
                if new_state is None:
                    continue
                table[asset_key] = record_cls(**new_state)
            else:
                new_state, sends = wiring.process(raw, rt_ns)
            for topic, key, msg in sends:
                # The topic is whichever the declaration names; the manifest
                # lists each one a declared unit writes (one note per topic).
                await out_topics[topic].send(  # produces: derived-sustainment
                    key=key,                   # produces: tactical-events
                    # produces: telemetry-latest-state
                    value=outputs.encode(msg))  # produces: asset-telemetry-windows
