"""The contract a declared analytic unit is written against.

A unit is a class with one method, `step(sample, state)`. It is built once
with its resolved parameters, is handed one sample at a time for one key,
mutates that key's declared state in place, and returns the outputs it wants
sent (output kind -> payload dict) or None. There are no other hooks: no
window callback, no startup or shutdown, no access to the broker or the table.

One key of the returned mapping is not an output: `COUNTS_KEY` ("counts")
maps counter names to positive ints, which the core adds to its counters as
`unit.<name>` and never sends. It is how a unit says what it did with a sample
it chose not to fold; a malformed one is refused whole and counted
`counts_refused`.

Network guarantee, and its limits. Units may import only the allowlist in
`guard.py` (`__future__`, `math`, `dataclasses`, `typing` and this module),
checked statically over the unit's source at load. The tests also run units
with sockets disabled. That is a guard against accident in a bundle someone
reviewed, not a sandbox: it does not stop code that is deliberately written
to get around a static check.

Stdlib only.
"""
from __future__ import annotations

from collections import deque
from typing import Mapping

# The reserved key of a step's result that carries counts, not an output.
COUNTS_KEY = "counts"

# The fixed role vocabulary: what a declaration may name as an input. Code
# defines it so a typo in a declaration is a refusal, not a silently empty
# input. Value is the Python type the role carries when present.
ROLES: dict[str, str] = {
    "position_ecef_m": "tuple[float, float, float]",
    "pitch_deg": "float",
    "roll_deg": "float",
    "sample_time_ns": "int",
    # Kelvin, converted through detection.units (pint) from whatever UCUM unit
    # the source stated; present only when the source set the quantity.
    "component_temp_k": "float",
    "ambient_temp_k": "float",
    # The input record's broker timestamp (ms * 1_000_000), passed to the core by
    # the runner (the Faust message time) or the replay (the recording line's
    # ts_ms). It is not read from the event, and is present only when given.
    "record_time_ns": "int",
    # True when the event had no sample time of its own (valid_at at or before
    # the epoch) and `sample_time_ns` is the wall clock read at extraction;
    # always present when named, protobuf inputs only.
    "sample_time_fallback": "bool",
    # Sustainment, from the event's own quantities (host side, through pint).
    # A quantity is (magnitude, unit) with unit = str(pint units), and is
    # absent when the source left it unset or stated a unit pint cannot read.
    "fuel_remaining": "tuple[float, str]",
    # {slot: {"remaining": float, "capacity": <as the proto gives it>, "nsn": str}},
    # every item in the event, in the proto's map order.
    "consumables": "dict[str, dict]",
    "wear_hours": "dict[str, tuple[float, str]]",
    "wear_rul": "dict[str, tuple[float, str]]",
    "active_fault_codes": "tuple[str, ...]",
    # Posture inputs, always present when named; None means absent. The
    # deployment signal is the variant's own (launcher_raised, else emitting);
    # the speed is |ecef velocity| in m/s; the time is the record's own
    # provenance.sample_time as seconds.
    "deploy_signal": "bool | None",
    "speed_mps": "float | None",
    "sample_time_s": "float",
    # Roles of a `json-envelope` input (the element snapshot), from the
    # envelope the host already gated. `observed_at_s` is observed_at_ns / 1e9,
    # present only when that is numeric and not a bool. `elements` is a tuple of
    # (element_id, layer_name or "", {field: raw value}) in envelope order, with
    # non-dict elements and empty or non-str ids left out; the values are not
    # filtered, so the unit applies its own numeric rule.
    "observed_at_s": "float",
    "elements": "tuple[tuple[str, str, dict], ...]",
    # The element rollup's inputs, also from the gated envelope, each extracted
    # only when the unit names it. `element_values` is a tuple of a shallow
    # copy of every entry of `elements`, in order and unfiltered (an entry with
    # no id counts). `observed_at_ns` is int(observed_at_ns) when that is a
    # number and not a bool, else None. `profile_name` is the envelope's or "".
    # `operational` is a deep copy of the envelope's block, {} when absent.
    # `envelope_labels` is (originator_nation str or "", the str members of
    # releasable_to, empty when it is not a list). `platform_variant` is a str.
    "element_values": "tuple[dict, ...]",
    "observed_at_ns": "int | None",
    "profile_name": "str",
    "operational": "dict",
    "envelope_labels": "tuple[str, tuple[str, ...]]",
    "platform_variant": "str",
}


class Unit:
    """Base class for a declared unit. `params` is resolved and typed: the
    declaration's defaults with the deployment's overrides applied."""

    def __init__(self, params: Mapping[str, int | float]):
        self.params = params

    def step(self, sample: Mapping[str, object], state: dict) -> Mapping[str, dict] | None:
        """Fold one sample into `state` (declared fields only, mutated in
        place) and return {output kind: payload dict}, or None for no output.

        `sample` holds the declared input roles that are present; a role
        declared `required` is always there."""
        raise NotImplementedError


class SlidingWindow:
    """Time window over (t_ns, value) pairs with a count cap.

    Same behaviour as the deque + `windows._filter_window` pair the edge
    trends use: `push` into a deque with maxlen `cap` (the oldest drops),
    `in_window` keeps `now_ns - window_ns <= t <= now_ns` and returns the
    pairs sorted by time (stable, so equal times keep arrival order)."""

    def __init__(self, window_ns: int, cap: int):
        self.window_ns = window_ns
        self.cap = cap
        self._items: deque[tuple[int, float]] = deque(maxlen=cap)

    def push(self, t_ns: int, value: float) -> None:
        self._items.append((t_ns, value))

    def in_window(self, now_ns: int) -> list[tuple[int, float]]:
        cutoff = now_ns - self.window_ns
        kept = [p for p in self._items if cutoff <= p[0] <= now_ns]
        return sorted(kept, key=lambda p: p[0])

    def to_state(self) -> list[list]:
        """JSON-safe, so a window can live in a unit's declared state."""
        return [[t, v] for t, v in self._items]

    @classmethod
    def from_state(cls, window_ns: int, cap: int, state: list[list]) -> "SlidingWindow":
        w = cls(window_ns, cap)
        for t, v in state:
            w.push(int(t), v)
        return w
