"""`_apply_cm_state` reads cm-service's nation pair from the top level.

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
    st.originator_nation = nation
    st.releasable_to = list(releasable)
    t["a1"] = st
    return t


def _apply(table, **fields):
    env = {"asset_id": "a1", "overall_status": 2, "lifecycle": 3, **fields}
    _run(agg._apply_cm_state(env, table))
    return table["a1"]


def test_top_level_pair_is_read():
    st = _apply(_FakeTable(), originator_nation="GBR", releasable_to=["USA"])
    assert st.originator_nation == "GBR"
    assert st.releasable_to == ["USA"]


def test_older_provenance_shape_still_read():
    st = _apply(_FakeTable(), provenance={
        "originator_nation": "GBR", "releasable_to": ["USA"]})
    assert st.originator_nation == "GBR"
    assert st.releasable_to == ["USA"]


def test_labelled_row_with_empty_release_replaces_earlier_pair():
    st = _apply(_table(), originator_nation="GBR", releasable_to=[])
    assert st.originator_nation == "GBR"
    assert st.releasable_to == []


def test_unlabelled_row_leaves_earlier_pair():
    st = _apply(_table(), originator_nation="", releasable_to=[])
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])


def test_payload_without_either_key_leaves_earlier_pair():
    st = _apply(_table())
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])


def test_null_nation_changes_neither_field():
    st = _apply(_table(), originator_nation=None, releasable_to=["DEU"])
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])


def test_status_and_lifecycle_still_set():
    st = _apply(_FakeTable(), originator_nation="GBR", releasable_to=[])
    assert st.cm_overall_status == 2
    assert st.cm_lifecycle == 3


def test_effective_audience_after_top_level_pair():
    st = _apply(_FakeTable(), originator_nation="GBR", releasable_to=["USA"])
    assert agg._effective_audience(st) == frozenset({"GBR", "USA"})
