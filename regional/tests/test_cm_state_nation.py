"""`_apply_cm_state` reads cm-service's nation pair from the top level.

The pair lands in the asset's "cm" label slot, which describes the latest
cm-state record only: a record with no nation leaves the slot unlabelled and
the earlier pair is not kept. `AssetState.originator_nation` and
`releasable_to` are kept only so that old entries still load; nothing writes
them, so these tests read the slot.

No Kafka, no Faust runtime: `_FakeTable` reproduces the one behaviour the
function relies on (a missing key returns a fresh default).

Run with: pytest regional/tests/test_cm_state_nation.py -v
"""
from __future__ import annotations

import asyncio

import aggregator_app as agg


class _FakeTable(dict):
    def __missing__(self, key):
        return agg.AssetState()


def _run(coro):
    return asyncio.get_event_loop().run_until_complete(coro)


def _table(nation="FRA", releasable=("USA",)):
    t = _FakeTable()
    st = agg.AssetState()
    # The earlier record's pair, in the slot the region reads it from.
    agg._set_slot(st, "cm", "", "", nation, list(releasable))
    t["a1"] = st
    return t


def _apply(table, **fields):
    env = {"asset_id": "a1", "overall_status": 2, "lifecycle": 3, **fields}
    _run(agg._apply_cm_state(env, table))
    return table["a1"]


def _cm(st):
    slot = st.labels["cm"]
    return slot["nation"], slot["release"]


def test_top_level_pair_is_read():
    # Changed: reads the cm slot; the old field is no longer written.
    st = _apply(_FakeTable(), originator_nation="GBR", releasable_to=["USA"])
    assert _cm(st) == ("GBR", ["USA"])


def test_older_provenance_shape_still_read():
    # Changed: reads the cm slot; the old field is no longer written.
    st = _apply(_FakeTable(), provenance={
        "originator_nation": "GBR", "releasable_to": ["USA"]})
    assert _cm(st) == ("GBR", ["USA"])


def test_labelled_row_with_empty_release_replaces_earlier_pair():
    # Changed: reads the cm slot; the old field is no longer written.
    st = _apply(_table(), originator_nation="GBR", releasable_to=[])
    assert _cm(st) == ("GBR", [])


def test_unlabelled_row_does_not_keep_earlier_pair():
    # Inverted: the slot describes the latest record only, so a record with
    # no nation leaves it unlabelled instead of keeping ("FRA", ["USA"]).
    st = _apply(_table(), originator_nation="", releasable_to=[])
    assert _cm(st) == ("", [])


def test_payload_without_either_key_does_not_keep_earlier_pair():
    # Inverted: a record with neither key has no nation, so the slot is
    # unlabelled; the earlier pair is not kept.
    st = _apply(_table())
    assert _cm(st) == ("", [])


def test_null_nation_does_not_keep_earlier_pair():
    # Inverted: a null nation is no nation, so the earlier pair is not kept.
    # The slot holds this record's own release list, with no nation.
    st = _apply(_table(), originator_nation=None, releasable_to=["DEU"])
    assert _cm(st) == ("", ["DEU"])


def test_status_and_lifecycle_still_set():
    st = _apply(_FakeTable(), originator_nation="GBR", releasable_to=[])
    assert st.cm_overall_status == 2
    assert st.cm_lifecycle == 3


def test_slot_audience_after_top_level_pair():
    # Changed: `_effective_audience` was replaced by `_slot_audience`, which
    # reads one input's slot.
    st = _apply(_FakeTable(), originator_nation="GBR", releasable_to=["USA"])
    assert agg._slot_audience(st.labels["cm"]) == frozenset({"GBR", "USA"})
