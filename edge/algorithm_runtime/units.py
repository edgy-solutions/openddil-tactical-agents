"""What every host of declared units shares, with no broker library in it.

Both hosts (the Faust one in runner.py and the Quix one in quix_runner.py) load
the enabled units the same way, refuse the same bad deployments with the same
messages, and drive each unit through the same `Wiring`. Nothing here imports
faust or quixstreams, so a host's image carries only the library it runs on.
"""
from __future__ import annotations

import copy
import json
import logging
import math
import os
from pathlib import Path

from openddil.telemetry.v1 import telemetry_pb2 as pb

from algorithm_runtime import core, declaration, loader, outputs
from algorithm_runtime.contract import Unit

log = logging.getLogger("algorithm_runtime")

_COUNT_LOG_EVERY = 1000


class StartupRefusal(RuntimeError):
    pass


# The old in-line paths' env names, and the (unit, param) each became.
_LEGACY_UNIT_ENV = {
    "FLUID_WINDOW_MIN": ("trends", "fluid_window_min"),
    "WEAR_WINDOW_MIN": ("trends", "wear_window_min"),
    "WINDOW_EMIT_EVERY_N": ("trends", "emit_every_n_samples"),
    "WINDOW_DEQUE_CAP": ("trends", "window_cap"),
    "POSTURE_MOVE_SPEED_MPS": ("posture", "move_speed_mps"),
    "POSTURE_MOVE_HOLD_S": ("posture", "move_hold_s"),
    "POSTURE_STOP_HOLD_S": ("posture", "stop_hold_s"),
    "ELEMENT_BANDS_JSON": ("element_bands", "bands"),
}


def _refuse_legacy_env() -> None:
    legacy = sorted(k for k in os.environ if k.startswith("PROGNOSTICS_"))
    if legacy:
        k = legacy[0]
        param = k[len("PROGNOSTICS_"):].lower()
        raise StartupRefusal(
            f"{k} is set but is no longer read. Parameters moved to ALGORITHM_PARAMS_JSON: "
            f'set {{"wear": {{"{param}": <value>}}}} and unset {k} '
            f"(all set: {', '.join(legacy)})"
        )
    old = sorted(k for k in _LEGACY_UNIT_ENV if k in os.environ)
    if old:
        k = old[0]
        unit, param = _LEGACY_UNIT_ENV[k]
        raise StartupRefusal(
            f"{k} is set but is no longer read. Parameters moved to ALGORITHM_PARAMS_JSON: "
            f'set {{"{unit}": {{"{param}": <value>}}}} and unset {k} '
            f"(all set: {', '.join(old)})"
        )


def _limit(name: str) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        raise StartupRefusal(
            f"{name} is unset: the runner checks the enabled units' declared resources against the "
            "pod's limit, which the chart passes through the downward API")
    try:
        value = float(raw)
    except ValueError:
        value = float("nan")
    if not math.isfinite(value):
        raise StartupRefusal(f"{name}={raw!r} is not a number: set it to the pod's limit")
    return value


def _refuse_unrunnable(loaded: list) -> None:
    """The enabled units must carry a measurement and fit the pod.

    A unit declares what it needs as a measured value (`measured`, and
    `resources` taken from it); the runner refuses to start units whose
    declared sum it cannot honour. Not a unit rule: the replay harness does not
    apply it."""
    unmeasured = [decl.unit for decl, _unit, _params in loaded if decl.measured is None]
    if unmeasured:
        raise StartupRefusal(
            f"unit {unmeasured[0]!r} has no measured block (without one: {', '.join(unmeasured)}): "
            "run replay --measure over the recording and write the block into its unit.yaml")
    for var, field_, label in (("ALGORITHMS_MEMORY_LIMIT_MI", "memory_mi", "memory"),
                               ("ALGORITHMS_CPU_LIMIT_M", "cpu_m", "CPU")):
        limit = _limit(var)
        total = sum(getattr(decl, field_) for decl, _unit, _params in loaded)
        if total > limit:
            per_unit = ", ".join(f"{decl.unit}={getattr(decl, field_)}" for decl, _unit, _params in loaded)
            raise StartupRefusal(
                f"the enabled units declare resources.{field_} summing to {total:g} ({per_unit}), above "
                f"{var}={limit:g}: enable fewer units, or raise the pod's {label} limit")


def _count(counters: dict, new) -> None:
    for k, n in new.items():
        before = counters.get(k, 0)
        counters[k] = before + n
        if before == 0 or counters[k] // _COUNT_LOG_EVERY > before // _COUNT_LOG_EVERY:
            log.warning("algorithm_runtime counter %s=%d", k, counters[k])


class Wiring:
    """One unit's per-record path, minus the broker: what the agent does for
    each message, so it runs without Faust.

    A memory-persistence unit's state lives in `memory`, a per-process dict
    keyed by asset_id: a restart of the process starts it empty, as the old
    in-line buffers did. A durable unit's state is the Table record the agent
    passes in."""

    def __init__(self, unit: Unit, decl: declaration.Declaration, window_rollup, last_window: dict,
                 last_rollup: dict | None = None):
        self.unit, self.decl = unit, decl
        self.window_rollup = window_rollup
        self.last_window = last_window
        self.last_rollup = last_rollup if last_rollup is not None else {}
        self.memory: dict[str, dict] = {}
        self.counters: dict = {}
        # Memory-persistence fields of a durable unit: asset_id -> {field: value}.
        self.field_names = [f.name for f in decl.state_fields if f.persistence == "memory"]
        self.field_memory: dict[str, dict] = {}

    def _remember(self, asset_id: str, kind: str, payload) -> None:
        if kind == "window":
            self.last_window[asset_id] = payload
        elif kind == "element_window":
            self.last_rollup[asset_id] = outputs.element_rollup_from_payload(payload)

    def process(self, raw: bytes, record_time_ns: int | None, state: dict | None = None):
        """(new_state or None, sends). `state` is the durable record's fields
        (None for none); a memory unit's is looked up here and kept here."""
        memory = self.decl.state_persistence == "memory"
        mixed = not memory and bool(self.field_names)
        extra = {}
        if self.decl.input_format == "json-envelope":
            # Parse the envelope once: the asset key and the gates share it.
            env = core.parse_envelope(raw)
            aid = env.get("asset_id") if env is not None else None
            asset = aid if isinstance(aid, str) else ""
            extra["parsed"] = env
        else:
            asset = _asset_key(raw) if memory or mixed else ""
        if memory:
            state = self.memory.get(asset) if asset else None
        elif mixed and state is not None and asset:
            held = self.field_memory.get(asset)
            if held is None:
                held = {f.name: copy.deepcopy(f.default) for f in self.decl.state_fields
                        if f.persistence == "memory"}
            state = {**state, **held}
        new_state, sends, new_counters = core.process_one(
            self.unit, self.decl, raw, state, record_time_ns,
            window_rollup=self.window_rollup, window_trends=self.last_window.get, on_payload=self._remember, **extra)
        _count(self.counters, new_counters)
        if memory and new_state is not None:
            self.memory[asset] = new_state
        elif mixed and new_state is not None and asset:
            self.field_memory[asset] = {n: new_state[n] for n in self.field_names}
            new_state = {k: v for k, v in new_state.items() if k not in self.field_names}
        return new_state, sends


def _asset_key(raw: bytes) -> str:
    """asset_id of a raw message, or "" if it will not parse (core skips
    those and counts them)."""
    try:
        evt = pb.EntityTelemetryEvent()
        evt.ParseFromString(raw)
    except Exception:  # noqa: BLE001
        return ""
    return evt.asset.asset_id


def load_enabled(check=None, bindings=None) -> list:
    """Load and check the units ALGORITHMS_ENABLED names: [(decl, unit, params)].

    Refuses, with the fix named, everything wrong with the deployment: unset or
    unreadable settings, legacy variables, a missing or mismatched unit, two
    units claiming one table or the windows topic, and (through `check`, by
    default `_refuse_unrunnable`) a unit set the pod cannot hold. A host passes
    its own `check` or `bindings` (the telemetry bindings module to test for
    Provenance.producer_stamp) only to stand in for those steps."""
    bindings = bindings or pb
    enabled_raw = os.environ.get("ALGORITHMS_ENABLED", "").strip()
    if not enabled_raw:
        raise StartupRefusal(
            "ALGORITHMS_ENABLED is unset: name the units to run, e.g. ALGORITHMS_ENABLED=wear,thermal")
    enabled = [u.strip() for u in enabled_raw.split(",") if u.strip()]
    _refuse_legacy_env()

    algorithms_dir = os.environ.get("ALGORITHMS_DIR", "")
    if not algorithms_dir or not Path(algorithms_dir).is_dir():
        raise StartupRefusal(
            f"ALGORITHMS_DIR={algorithms_dir!r} is not a directory: point it at the directory "
            "holding the unit directories (the runtime bundle mounts it)")
    tier = os.environ.get("OPENDDIL_EDGE_ID", "")
    if not tier:
        raise StartupRefusal("OPENDDIL_EDGE_ID is unset: every output is stamped with its tier")
    if "producer_stamp" not in bindings.Provenance.DESCRIPTOR.fields_by_name:
        raise StartupRefusal(
            "the loaded openddil.telemetry bindings lack Provenance.producer_stamp: "
            "regenerate them from an openddil-contracts that has it")

    try:
        params_json = json.loads(os.environ.get("ALGORITHM_PARAMS_JSON") or "{}")
    except json.JSONDecodeError as exc:
        raise StartupRefusal(f"ALGORITHM_PARAMS_JSON is not valid JSON: {exc}") from exc
    if not isinstance(params_json, dict):
        raise StartupRefusal('ALGORITHM_PARAMS_JSON must be an object like {"wear": {...}}')
    unknown = sorted(set(params_json) - set(enabled))
    if unknown:
        raise StartupRefusal(
            f"ALGORITHM_PARAMS_JSON names {unknown}, not in ALGORITHMS_ENABLED={enabled}: "
            "enable the unit or remove its parameters")

    loaded, tables = [], {}
    for name in enabled:
        unit_dir = Path(algorithms_dir) / name
        if not unit_dir.is_dir():
            raise StartupRefusal(f"unit directory {unit_dir} is missing: ALGORITHMS_ENABLED names {name!r}")
        decl = declaration.load(unit_dir / "unit.yaml")
        if decl.unit != name:
            raise StartupRefusal(f"{unit_dir}: declares unit {decl.unit!r}, expected {name!r}")
        if decl.state_table is not None:
            if decl.state_table in tables:
                raise StartupRefusal(
                    f"units {tables[decl.state_table]!r} and {name!r} both claim table {decl.state_table!r}")
            tables[decl.state_table] = name
        if any(o.kind == "window" for o in decl.outputs):
            if "window" in tables:
                raise StartupRefusal(
                    f"units {tables['window']!r} and {name!r} both emit window outputs: "
                    "one writer per key on the windows topic")
            tables["window"] = name
        params = declaration.resolve_params(decl, params_json.get(name))
        unit = loader.load_unit_class(unit_dir, decl, StartupRefusal)(params)
        loaded.append((decl, unit, params))

    (check or _refuse_unrunnable)(loaded)
    return loaded


def ns_from_ms(ms) -> int | None:
    """A broker timestamp in whole milliseconds as ns; None stays None."""
    return None if ms is None else int(ms) * 1_000_000
