"""Load and validate a unit's YAML declaration.

Every refusal is a `DeclarationError` naming the key at fault: a bad
declaration must stop the process at startup, not surface as a wrong number
in a run. The same rules are written for tooling as
`algorithms/declaration.schema.json`; a test keeps the two in agreement, with
one exception the schema language cannot state (a default outside its own
minimum/maximum).

Two rules are ADR-0034's "make the invalid configuration unwritable"
moves: the only accepted `runtime` is stream-parallel, and a `terminal`
composition with an `upward` output is refused (a lossy result must not be
emittable up the tier tree).
"""
from __future__ import annotations

import copy
import datetime
import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

import yaml

from algorithm_runtime.contract import ROLES

API_VERSION = "openddil.io/algorithm/v1"
RUNTIME = "stream-parallel"
LABELS = "copy-source"
# Output kind table. Each kind maps to an envelope field in outputs.py.
OUTPUT_KINDS = ("sustainment", "anomaly", "window", "latest_state", "posture_transition", "band_crossing",
                "element_window")
# Output class. A `value` output is whatever the unit returns; a `transition`
# output is one record per change of the named state field, and the host
# drops the payload of a step in which that field did not change.
OUTPUT_CLASSES = ("value", "transition")
# Producer stamp. `none` is for the kinds whose bytes or shape must stay what
# they were before the unit existed (so they carry no producer fields either).
STAMPS = ("producer", "none")
UNSTAMPED_KINDS = ("latest_state", "posture_transition", "band_crossing", "element_window")
# An anomaly output names the CloudEvent type it emits and the severity the
# contract stamps on it; the unit supplies neither.
EVENT_TYPE = re.compile(r"^openddil\.anomaly\.[a-z0-9_.]+$")
COMPOSITIONS = ("propagating", "terminal")
DIRECTIONS = ("local", "upward")
PARAM_TYPES = ("number", "integer")
# A `bands` param is a whole mapping, field -> {limits, names, hysteresis,
# severity} (the element health bands); it has no minimum or maximum.
DECLARED_PARAM_TYPES = PARAM_TYPES + ("bands",)
# Input format. `protobuf` is an EntityTelemetryEvent; `json-envelope` is the
# element snapshot's JSON envelope, whose gates the host applies before the step.
INPUT_FORMATS = ("protobuf", "json-envelope")
JSON_ENVELOPE_ROLES = ("observed_at_s", "elements", "element_values", "observed_at_ns",
                       "profile_name", "operational", "envelope_labels", "platform_variant")
# State persistence. `durable` is a Faust Table (RocksDB, changelog-replicated);
# `memory` is a per-process dict, lost on a restart, for state a unit may
# rebuild from the live feed. Only memory state may hold an `object` field.
PERSISTENCES = ("durable", "memory")
# `string` may be stored (a durable record field); `object` and `boolean` only
# in memory.
STATE_FIELD_TYPES = PARAM_TYPES + ("string", "object", "boolean")
DURABLE_FIELD_TYPES = PARAM_TYPES + ("string",)

_TOP_KEYS = {
    "apiVersion", "unit", "version", "runtime", "entrypoint", "key",
    "composition", "inputs", "params", "state", "outputs", "resources",
    "measured", "dependencies",
}
_REQUIRED_TOP = _TOP_KEYS - {"dependencies", "measured"}

# `measured`: what a --measure run over a recording found, with its date. A unit
# without one loads (a new unit is measured later); the runner refuses to start it.
MEASURED_BASES = ("recorded", "recorded-timing-synthetic-values")
_MEASURED_KEYS = {
    "date", "recording", "basis", "host", "records", "assets", "rate_per_s",
    "per_sample_us", "peak_python_mib", "state_bytes_per_asset",
}
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


# State-record fields the runner owns (the input fence, and the number of
# sends the fenced record produced). A unit may not declare one: the
# generated record appends them after the declared fields.
RESERVED_STATE_FIELDS = ("runner_input_partition", "runner_input_offset", "runner_input_sends")


class DeclarationError(ValueError):
    pass


@dataclass(frozen=True)
class Param:
    name: str
    type: str
    default: int | float | dict
    minimum: float | None = None
    maximum: float | None = None
    unit: str | None = None


@dataclass(frozen=True)
class StateField:
    name: str
    type: str
    default: int | float | str | bool | dict | None
    nullable: bool = False
    persistence: str = "durable"     # effective: "memory" for a field of a memory unit


@dataclass(frozen=True)
class InputRole:
    role: str
    required: bool = False


@dataclass(frozen=True)
class OutputDecl:
    kind: str
    topic: str
    direction: str
    producer_id: str = ""            # absent (empty) under stamp: none
    source_protocol: str = ""
    labels: str = LABELS
    event_type: str | None = None    # anomaly outputs only
    severity: str | None = None      # anomaly outputs only
    output_class: str = "value"      # YAML key `class`
    on_change_of: str | None = None  # transition outputs only: a declared state field
    stamp: str = "producer"
    many: bool = False               # the step returns a list of payloads for this kind


@dataclass(frozen=True)
class Declaration:
    unit: str
    version: str
    entrypoint: str
    key: str
    composition: str
    input_topic: str
    roles: tuple[InputRole, ...]
    params: tuple[Param, ...]
    state_table: str | None             # None under memory persistence
    state_partitions: int | None
    state_record_namespace: str | None
    state_fields: tuple[StateField, ...]
    outputs: tuple[OutputDecl, ...]
    memory_mi: float
    cpu_m: float
    state_persistence: str = "durable"
    input_format: str = "protobuf"
    measured: Mapping | None = None     # the unit's measured block, or None

    def param(self, name: str) -> Param | None:
        return next((p for p in self.params if p.name == name), None)


def _is_num(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _coerce(value: Any, typ: str, where: str) -> int | float:
    """Typed value for a declared number/integer, or refuse. Integers are
    accepted for number and coerced with float(); numbers are refused for
    integer unless integral. Strings and booleans are never accepted."""
    if not _is_num(value):
        raise DeclarationError(f"{where}: {value!r} is not a {typ}")
    if typ == "number":
        return float(value)
    if isinstance(value, float):
        if not value.is_integer():
            raise DeclarationError(f"{where}: {value!r} is not an integer")
        return int(value)
    return value


def parse_bands(cfg: Any) -> dict:
    """Validate a band mapping (field -> spec); ValueError on any bad shape.
    These are the rules and messages of the old `element_bands.parse_config`."""
    if not isinstance(cfg, dict) or not cfg:
        raise ValueError("band config must be a non-empty object of field -> spec")
    for field, spec in cfg.items():
        if not isinstance(spec, dict):
            raise ValueError(f"{field}: spec must be an object")
        limits = spec.get("limits")
        names = spec.get("names")
        hyst = spec.get("hysteresis")
        sev = spec.get("severity")
        if not isinstance(limits, list) or not limits or not all(_is_num(x) for x in limits):
            raise ValueError(f"{field}: limits must be a non-empty list of numbers")
        if any(b <= a for a, b in zip(limits, limits[1:])):
            raise ValueError(f"{field}: limits must be strictly ascending")
        if (not isinstance(names, list) or len(names) != len(limits) + 1
                or not all(isinstance(n, str) and n for n in names)
                or len(set(names)) != len(names)):
            raise ValueError(
                f"{field}: names must be {len(limits) + 1} distinct non-empty strings")
        if not _is_num(hyst) or hyst < 0:
            raise ValueError(f"{field}: hysteresis must be a number >= 0")
        if not isinstance(sev, dict):
            raise ValueError(f"{field}: severity must be an object of band -> string")
        for n in names:
            if not isinstance(sev.get(n), str) or not sev[n]:
                raise ValueError(f"{field}: band {n!r} has no severity")
    return copy.deepcopy(cfg)


def _bands(value: Any, where: str) -> dict:
    try:
        return parse_bands(value)
    except ValueError as exc:
        raise DeclarationError(f"{where}: {exc}") from None


def _mapping(v: Any, where: str, allowed: set[str], required: set[str]) -> Mapping:
    if not isinstance(v, dict):
        raise DeclarationError(f"{where}: must be a mapping")
    for k in v:
        if k not in allowed:
            raise DeclarationError(f"{where}: unknown key {k!r}")
    for k in sorted(required):
        if k not in v:
            raise DeclarationError(f"{where}: missing key {k!r}")
    return v


def _string(v: Any, where: str) -> str:
    if not isinstance(v, str) or not v:
        raise DeclarationError(f"{where}: must be a non-empty string")
    return v


def _measured(raw: Any) -> dict:
    m = _mapping(raw, "measured", _MEASURED_KEYS, _MEASURED_KEYS)
    for k in ("date", "recording", "host"):
        _string(m[k], f"measured.{k}")
    try:
        if not _DATE.match(m["date"]):
            raise ValueError
        datetime.date.fromisoformat(m["date"])
    except ValueError:
        raise DeclarationError(f"measured.date: {m['date']!r} must be a quoted YYYY-MM-DD string") from None
    if m["basis"] not in MEASURED_BASES:
        raise DeclarationError(f"measured.basis: {m['basis']!r} is not one of {list(MEASURED_BASES)}")
    for k in ("records", "assets", "state_bytes_per_asset"):
        if isinstance(m[k], bool) or not isinstance(m[k], int) or m[k] < 0:
            raise DeclarationError(f"measured.{k}: must be a non-negative integer")
    for k in ("rate_per_s", "peak_python_mib"):
        if not _is_num(m[k]) or m[k] < 0:
            raise DeclarationError(f"measured.{k}: must be a non-negative number")
    us = _mapping(m["per_sample_us"], "measured.per_sample_us", {"mean", "p99", "max"}, {"mean", "p99", "max"})
    for k, v in us.items():
        if not _is_num(v) or v < 0:
            raise DeclarationError(f"measured.per_sample_us.{k}: must be a non-negative number")
    return copy.deepcopy(dict(m))


def validate(raw: Any) -> Declaration:
    d = _mapping(raw, "declaration", _TOP_KEYS, _REQUIRED_TOP)

    if d["apiVersion"] != API_VERSION:
        raise DeclarationError(f"apiVersion: {d['apiVersion']!r} is not {API_VERSION!r}")
    if d["runtime"] != RUNTIME:
        raise DeclarationError(
            f"runtime: {d['runtime']!r} is not {RUNTIME!r}, the only class this runner accepts")
    unit = _string(d["unit"], "unit")
    if not (unit[0].islower() and all(c.islower() or c.isdigit() or c == "_" for c in unit)):
        raise DeclarationError(f"unit: {unit!r} must match [a-z][a-z0-9_]*")
    version = _string(d["version"], "version")
    entrypoint = _string(d["entrypoint"], "entrypoint")
    if entrypoint.count(":") != 1 or not all(entrypoint.split(":")):
        raise DeclarationError(f"entrypoint: {entrypoint!r} must be <file>.py:<Class>")
    if d["key"] != "asset_id":
        raise DeclarationError(
            f"key: {d['key']!r} is not 'asset_id', the only key this runner partitions by")
    composition = d["composition"]
    if composition not in COMPOSITIONS:
        raise DeclarationError(f"composition: {composition!r} is not one of {list(COMPOSITIONS)}")

    if d.get("dependencies", []) != []:
        raise DeclarationError(
            "dependencies: must be empty; dependencies ship in the image, never fetched")

    inp = _mapping(d["inputs"], "inputs", {"topic", "roles", "format"}, {"topic", "roles"})
    input_topic = _string(inp["topic"], "inputs.topic")
    input_format = inp.get("format", "protobuf")
    if input_format not in INPUT_FORMATS:
        raise DeclarationError(f"inputs.format: {input_format!r} is not one of {list(INPUT_FORMATS)}")
    if not isinstance(inp["roles"], list) or not inp["roles"]:
        raise DeclarationError("inputs.roles: must be a non-empty list")
    roles = []
    for i, r in enumerate(inp["roles"]):
        r = _mapping(r, f"inputs.roles[{i}]", {"role", "required"}, {"role"})
        if r["role"] not in ROLES:
            raise DeclarationError(
                f"inputs.roles[{i}].role: unknown role {r['role']!r}; known: {sorted(ROLES)}")
        req = r.get("required", False)
        if not isinstance(req, bool):
            raise DeclarationError(f"inputs.roles[{i}].required: must be a boolean")
        if (r["role"] in JSON_ENVELOPE_ROLES) != (input_format == "json-envelope"):
            raise DeclarationError(
                f"inputs.roles[{i}].role: {r['role']!r} is "
                + ("not a role of a json-envelope input" if input_format == "json-envelope"
                   else "a role of a json-envelope input only"))
        roles.append(InputRole(r["role"], req))

    params = []
    if not isinstance(d["params"], dict):
        raise DeclarationError("params: must be a mapping")
    for name, p in d["params"].items():
        w = f"params.{name}"
        if isinstance(p, dict) and p.get("type") == "bands":
            p = _mapping(p, w, {"type", "default"}, {"type", "default"})
            params.append(Param(name, "bands", _bands(p["default"], f"{w}.default")))
            continue
        p = _mapping(p, w, {"type", "default", "minimum", "maximum", "unit"}, {"type", "default"})
        if p["type"] not in DECLARED_PARAM_TYPES:
            raise DeclarationError(f"{w}.type: {p['type']!r} is not one of {list(DECLARED_PARAM_TYPES)}")
        default = _coerce(p["default"], p["type"], f"{w}.default")
        lo, hi = p.get("minimum"), p.get("maximum")
        for bound, label in ((lo, "minimum"), (hi, "maximum")):
            if bound is not None and not _is_num(bound):
                raise DeclarationError(f"{w}.{label}: must be a number")
        if lo is not None and default < lo:
            raise DeclarationError(f"{w}.default: {default!r} is below minimum {lo!r}")
        if hi is not None and default > hi:
            raise DeclarationError(f"{w}.default: {default!r} is above maximum {hi!r}")
        if "unit" in p and not isinstance(p["unit"], str):
            raise DeclarationError(f"{w}.unit: must be a string")
        params.append(Param(name, p["type"], default, lo, hi, p.get("unit")))

    if not isinstance(d["state"], dict):
        raise DeclarationError("state: must be a mapping")
    persistence = d["state"].get("persistence", "durable")
    if persistence not in PERSISTENCES:
        raise DeclarationError(
            f"state.persistence: {persistence!r} is not one of {list(PERSISTENCES)}")
    table_keys = {"table", "partitions", "record_namespace"}
    if persistence == "memory":
        for k in sorted(table_keys & set(d["state"])):
            raise DeclarationError(
                f"state.{k}: a memory-persistence unit has no table, partitions or record namespace")
        st = _mapping(d["state"], "state", {"persistence", "fields"}, {"fields"})
        table = parts = ns = None
    else:
        st = _mapping(d["state"], "state", {"persistence"} | table_keys | {"fields"},
                      table_keys | {"fields"})
        table = _string(st["table"], "state.table")
        parts = st["partitions"]
        if not isinstance(parts, int) or isinstance(parts, bool) or parts < 1:
            raise DeclarationError("state.partitions: must be an integer >= 1")
        ns = _string(st["record_namespace"], "state.record_namespace")
    if not isinstance(st["fields"], dict) or not st["fields"]:
        raise DeclarationError("state.fields: must be a non-empty mapping")
    fields = []
    for name, f in st["fields"].items():
        w = f"state.fields.{name}"
        if name in RESERVED_STATE_FIELDS:
            raise DeclarationError(
                f"{w}: {name!r} is reserved for the runner's own record fields {list(RESERVED_STATE_FIELDS)}")
        f = _mapping(f, w, {"type", "default", "nullable", "persistence"}, {"type", "default"})
        field_persistence = f.get("persistence", persistence)
        if field_persistence not in PERSISTENCES:
            raise DeclarationError(
                f"{w}.persistence: {field_persistence!r} is not one of {list(PERSISTENCES)}")
        if persistence == "memory" and field_persistence != "memory":
            raise DeclarationError(f"{w}.persistence: a memory-persistence unit has no durable field")
        allowed = STATE_FIELD_TYPES if field_persistence == "memory" else DURABLE_FIELD_TYPES
        if f["type"] not in allowed:
            raise DeclarationError(f"{w}.type: {f['type']!r} is not one of {list(allowed)}")
        nullable = f.get("nullable", False)
        if not isinstance(nullable, bool):
            raise DeclarationError(f"{w}.nullable: must be a boolean")
        if f["type"] in ("string", "boolean"):
            if nullable:
                raise DeclarationError(f"{w}.nullable: a {f['type']} field is never null")
            want = str if f["type"] == "string" else bool
            if not isinstance(f["default"], want):
                raise DeclarationError(f"{w}.default: {f['default']!r} is not a {f['type']}")
            default = f["default"]
        elif f["type"] == "object":
            if nullable:
                raise DeclarationError(f"{w}.nullable: an object field is never null")
            if not isinstance(f["default"], dict):
                raise DeclarationError(f"{w}.default: {f['default']!r} is not a mapping")
            default = copy.deepcopy(f["default"])
        elif f["default"] is None:
            if not nullable:
                raise DeclarationError(f"{w}.default: null needs nullable: true")
            default = None
        else:
            default = _coerce(f["default"], f["type"], f"{w}.default")
        fields.append(StateField(name, f["type"], default, nullable, field_persistence))
    if persistence == "durable" and all(f.persistence == "memory" for f in fields):
        raise DeclarationError("state.fields: a durable unit needs at least one durable field")

    outs = []
    if not isinstance(d["outputs"], list) or not d["outputs"]:
        raise DeclarationError("outputs: must be a non-empty list")
    keys = {"kind", "topic", "direction", "labels"}
    producer_keys = {"producer_id", "source_protocol"}
    class_keys = {"class", "on_change_of", "stamp", "many"}
    anomaly_keys = {"event_type", "severity"}
    state_names = {f.name for f in fields}
    for i, o in enumerate(d["outputs"]):
        w = f"outputs[{i}]"
        o = _mapping(o, w, keys | producer_keys | class_keys | anomaly_keys, keys)
        if o["kind"] not in OUTPUT_KINDS:
            raise DeclarationError(
                f"{w}.kind: {o['kind']!r} is not in the kind table {list(OUTPUT_KINDS)}")
        stamp = o.get("stamp", "producer")
        if stamp not in STAMPS:
            raise DeclarationError(f"{w}.stamp: {stamp!r} is not one of {list(STAMPS)}")
        if (stamp == "none") != (o["kind"] in UNSTAMPED_KINDS):
            raise DeclarationError(
                f"{w}.stamp: 'none' is for the kinds {list(UNSTAMPED_KINDS)}, and only for them")
        for k in sorted(producer_keys):
            if stamp == "none" and k in o:
                raise DeclarationError(f"{w}.{k}: an output with stamp: none carries no producer fields")
            if stamp != "none" and k not in o:
                raise DeclarationError(f"{w}: missing key {k!r}")
        many = o.get("many", False)
        if not isinstance(many, bool):
            raise DeclarationError(f"{w}.many: must be a boolean")
        klass = o.get("class", "value")
        if klass not in OUTPUT_CLASSES:
            raise DeclarationError(f"{w}.class: {klass!r} is not one of {list(OUTPUT_CLASSES)}")
        on_change = o.get("on_change_of")
        if klass == "transition":
            if on_change is None:
                raise DeclarationError(f"{w}: missing key 'on_change_of', which a transition output needs")
            if on_change not in state_names:
                raise DeclarationError(
                    f"{w}.on_change_of: {on_change!r} is not a declared state field {sorted(state_names)}")
        elif on_change is not None:
            raise DeclarationError(f"{w}.on_change_of: only a transition output carries it")
        event_type = severity = None
        if o["kind"] == "anomaly":
            for k in sorted(anomaly_keys):
                if k not in o:
                    raise DeclarationError(f"{w}: missing key {k!r}, which an anomaly output needs")
            event_type = _string(o["event_type"], f"{w}.event_type")
            if not EVENT_TYPE.match(event_type):
                raise DeclarationError(
                    f"{w}.event_type: {event_type!r} must match {EVENT_TYPE.pattern}")
            severity = _string(o["severity"], f"{w}.severity")
        else:
            for k in sorted(anomaly_keys & set(o)):
                raise DeclarationError(f"{w}.{k}: only an anomaly output carries it")
        if o["direction"] not in DIRECTIONS:
            raise DeclarationError(
                f"{w}.direction: {o['direction']!r} is not one of {list(DIRECTIONS)}")
        if composition == "terminal" and o["direction"] == "upward":
            raise DeclarationError(
                f"{w}.direction: a terminal unit may not emit upward; "
                "a lossy result is valid only at presentation")
        if o["labels"] != LABELS:
            raise DeclarationError(
                f"{w}.labels: {o['labels']!r} is not {LABELS!r}, the only accepted value")
        outs.append(OutputDecl(
            o["kind"], _string(o["topic"], f"{w}.topic"), o["direction"],
            _string(o["producer_id"], f"{w}.producer_id") if stamp != "none" else "",
            _string(o["source_protocol"], f"{w}.source_protocol") if stamp != "none" else "",
            o["labels"], event_type, severity, klass, on_change, stamp, many,
        ))

    res = _mapping(d["resources"], "resources", {"memory_mi", "cpu_m"}, {"memory_mi", "cpu_m"})
    for k in ("memory_mi", "cpu_m"):
        if not _is_num(res[k]) or res[k] <= 0:
            raise DeclarationError(f"resources.{k}: must be a positive number")

    measured = _measured(d["measured"]) if "measured" in d else None

    return Declaration(
        unit=unit, version=version, entrypoint=entrypoint, key="asset_id",
        composition=composition, input_topic=input_topic, roles=tuple(roles),
        params=tuple(params), state_table=table, state_partitions=parts,
        state_record_namespace=ns, state_fields=tuple(fields), outputs=tuple(outs),
        memory_mi=res["memory_mi"], cpu_m=res["cpu_m"], state_persistence=persistence,
        input_format=input_format, measured=measured,
    )


def load(path: str | Path) -> Declaration:
    with open(path, encoding="utf-8") as fh:
        try:
            raw = yaml.safe_load(fh)
        except yaml.YAMLError as exc:
            raise DeclarationError(f"{path}: not valid YAML: {exc}") from exc
    try:
        return validate(raw)
    except DeclarationError as exc:
        raise DeclarationError(f"{path}: {exc}") from None


def resolve_params(decl: Declaration, overrides: Mapping[str, Any] | None) -> dict[str, Any]:
    """Declaration defaults with the deployment's overrides applied, typed
    and bounds-checked. An override naming a param the declaration lacks is
    refused (a typo would otherwise run on defaults without a sign)."""
    overrides = dict(overrides or {})
    for k in overrides:
        if decl.param(k) is None:
            raise DeclarationError(f"params override {k!r}: {decl.unit} declares no such param")
    out: dict[str, Any] = {}
    for p in decl.params:
        v = copy.deepcopy(p.default)
        if p.name in overrides:
            w = f"params override {p.name!r}"
            if p.type == "bands":
                out[p.name] = _bands(overrides[p.name], w)
                continue
            v = _coerce(overrides[p.name], p.type, w)
            if p.minimum is not None and v < p.minimum:
                raise DeclarationError(f"{w}: {v!r} is below minimum {p.minimum!r}")
            if p.maximum is not None and v > p.maximum:
                raise DeclarationError(f"{w}: {v!r} is above maximum {p.maximum!r}")
        out[p.name] = v
    return out


def config_hash(unit: str, version: str, params: Mapping[str, int | float]) -> str:
    """sha256 hex of the canonical JSON of the resolved configuration: the
    same effective parameters hash the same whichever file set them."""
    canon = json.dumps({"unit": unit, "version": version, "params": dict(params)},
                       sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()
