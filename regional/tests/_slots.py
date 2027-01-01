"""Test helper: fill an AssetState's label slots (one per input).

Writes the same label (or nation pair) on the inputs of an asset.
"""
from __future__ import annotations

INPUTS = ("logistics", "sustainment", "claim", "cm")


def fill_slots(state, *, key="", body="", nation="", release=(), only=None):
    """Set one slot value on every input (or on exactly the inputs named in
    `only`). Tests set an asset's data after building it, so the slots do not
    wait for the data. Returns the state."""
    names = list(only) if only is not None else list(INPUTS)
    slots = dict(state.labels or {})
    for n in names:
        slots[n] = {"key": key, "body": body, "nation": nation,
                    "release": list(release)}
    state.labels = slots
    return state
