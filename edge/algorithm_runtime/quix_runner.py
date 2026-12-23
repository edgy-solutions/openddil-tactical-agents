"""Quix Streams wiring for declared units. The ONLY module here that imports quixstreams.

`build(app)` loads the enabled units through the same host-neutral path the
Faust runner uses (`units.load_enabled`), and for each one reads its input
topic as bytes, drives a `Wiring` per record, and produces every send to its
declared topic with the key and `outputs.encode(msg)` value the Faust agent
uses. The unit and its outputs do not know which host runs them.

This host holds memory state only. A unit declaring durable or mixed state, or
one that needs window coordination (a `window` or `element_window` output,
which share per-process stores with the other units), is refused at startup
with the unit named: the Quix host does not yet hold durable state.
"""
from __future__ import annotations

import logging

from quixstreams import Application
from quixstreams.models.serializers import Serializer

from algorithm_runtime import declaration, outputs
from algorithm_runtime.contract import Unit
from algorithm_runtime.units import StartupRefusal, Wiring, load_enabled, ns_from_ms

log = logging.getLogger("algorithm_runtime")

_WINDOW_KINDS = ("window", "element_window")


def record_time_ns_from_ms(timestamp_ms) -> int | None:
    """A Kafka message timestamp (ms, as Quix gives it) as ns. Equals what the
    Faust runner's `record_time_ns` gives for the same record."""
    return ns_from_ms(timestamp_ms)


def refuse_unsupported(loaded: list) -> None:
    """The Quix host runs memory-state units that need no window coordination."""
    for decl, _unit, _params in loaded:
        if decl.state_persistence != "memory":
            raise StartupRefusal(
                f"unit {decl.unit!r} declares {decl.state_persistence} state: the Quix host does not "
                "yet hold durable state; run it on the Faust host or give it memory persistence")
        coordinated = [o.kind for o in decl.outputs if o.kind in _WINDOW_KINDS]
        if coordinated:
            raise StartupRefusal(
                f"unit {decl.unit!r} has a {coordinated[0]} output: it needs window_rollup and the "
                "windows-topic coordination, which the Quix host does not yet provide; "
                "run it on the Faust host")


class _Send(Serializer):
    """Value serializer for the output topics: the row is (topic, key, bytes)
    and the record's value is its bytes, already `outputs.encode`d."""

    def __call__(self, value, ctx):
        return value[2]


def _key_bytes(key):
    return key.encode("utf-8") if isinstance(key, str) else key


def record_fn(wiring: Wiring):
    """The per-record function Quix applies: (value, key, timestamp_ms, headers)
    -> [(topic, key bytes, encoded value)], one row per send."""
    def process(raw, _key, timestamp_ms, _headers):
        if raw is None:
            return []
        _state, sends = wiring.process(raw, record_time_ns_from_ms(timestamp_ms))
        return [(topic, _key_bytes(key), outputs.encode(msg)) for topic, key, msg in sends]
    return process


class QuixRunner:
    """What `build` hands back: the wired units and their per-record functions."""

    def __init__(self):
        self.wirings: dict[str, Wiring] = {}
        self.records: dict[str, object] = {}


def _wire(app: Application, decl: declaration.Declaration, unit: Unit, params: dict,
          runner: QuixRunner) -> None:
    in_topic = app.topic(decl.input_topic, value_deserializer="bytes", key_deserializer="bytes")
    out_topics = {o.topic: app.topic(o.topic, value_serializer=_Send(), key_serializer="bytes")
                  for o in decl.outputs}
    log.info(
        "algorithm unit registered: unit=%s version=%s config_hash=%s params=%s persistence=%s",
        decl.unit, decl.version, declaration.config_hash(decl.unit, decl.version, params), params,
        decl.state_persistence,
    )
    log.warning(
        "algorithm unit state starts empty: unit=%s its state is held in memory and starts empty "
        "in this process; reading resumes at the consumer group's committed offset, so state "
        "built from earlier records is not rebuilt", decl.unit,
    )
    # No window hooks: units that need them were refused above.
    wiring = Wiring(unit, decl, None, {}, {})
    runner.wirings[decl.unit] = wiring

    process = runner.records[decl.unit] = record_fn(wiring)
    sdf = app.dataframe(in_topic)
    sdf = sdf.apply(process, expand=True, metadata=True)
    # The topic is whichever the declaration names; the manifest lists each one
    # a declared unit writes (one note per topic).
    sdf.to_topic(lambda row, _k, _ts, _h: out_topics[row[0]],  # produces: derived-sustainment
                 key=lambda row: row[1])                      # produces: tactical-events
    # produces: telemetry-latest-state
    # produces: asset-telemetry-windows


def build(app: Application) -> QuixRunner:
    """Wire every enabled unit into the Quix app; returns the `QuixRunner`.

    Call once per app. Raises `StartupRefusal` for anything wrong with the
    deployment, as the Faust runner does, and for a unit this host cannot run."""
    loaded = load_enabled()
    refuse_unsupported(loaded)
    runner = QuixRunner()
    for decl, unit, params in loaded:
        _wire(app, decl, unit, params, runner)
    return runner
