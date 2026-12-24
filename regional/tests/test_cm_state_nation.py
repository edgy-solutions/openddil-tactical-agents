"""`_apply_cm_state` reads cm-service's nation pair from the top level.

No Kafka, no Faust runtime: `_FakeTable` reproduces the one behaviour the
function relies on (a missing key returns a fresh default).

Run with: pytest regional/tests/test_cm_state_nation.py -v
"""
from __future__ import annotations

import asyncio

import pytest

import aggregator_app as agg


class _FakeTable(dict):
    def __missing__(self, key):
        return agg.AssetState()


def _run(coro):
    return asyncio.get_event_loop().run_until_complete(coro)


# The earlier good record behind `_table()`: values no record in these tests
# sends, so a refused record that wrote anything would show.
EARLIER = {"cm_overall_status": 1, "cm_lifecycle": 1,
           "last_updated_ns": 111, "last_source_edge_id": "edge-old"}


def _table(nation="FRA", releasable=("USA",)):
    t = _FakeTable()
    st = agg.AssetState()
    st.originator_nation = nation
    st.releasable_to = list(releasable)
    for k, v in EARLIER.items():
        setattr(st, k, v)
    t["a1"] = st
    return t


def _unchanged(st):
    """The row is exactly the earlier good record: pair and all."""
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])
    assert {k: getattr(st, k) for k in EARLIER} == EARLIER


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


# --- shapes the first set did not cover ---------------------------------------------------
def test_top_level_release_list_without_a_nation_applies_nothing():
    # Neither key's absence sends the reader to provenance: with one top-level
    # key present, provenance is not consulted, and with no nation nothing is set.
    st = _apply(_table(), releasable_to=["DEU"],
                provenance={"originator_nation": "GBR", "releasable_to": ["USA"]})
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])


def test_nation_without_a_list_replaces_the_earlier_list_with_empty():
    st = _apply(_table(), originator_nation="GBR")
    assert (st.originator_nation, st.releasable_to) == ("GBR", [])


def test_provenance_nation_without_a_list_also_empties_the_release():
    st = _apply(_table(), provenance={"originator_nation": "GBR"})
    assert (st.originator_nation, st.releasable_to) == ("GBR", [])


def test_top_level_pair_wins_over_provenance_when_both_are_present():
    st = _apply(_FakeTable(), originator_nation="GBR", releasable_to=["USA"],
                provenance={"originator_nation": "DEU", "releasable_to": ["ITA"]})
    assert (st.originator_nation, st.releasable_to) == ("GBR", ["USA"])


def test_unlabelled_top_level_row_does_not_fall_back_to_provenance():
    st = _apply(_table(), originator_nation="", releasable_to=[],
                provenance={"originator_nation": "DEU", "releasable_to": ["ITA"]})
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])


def test_a_nation_that_is_not_a_string_is_ignored():
    for bad in (7, ["GBR"], {"n": "GBR"}, True):
        st = _apply(_table(), originator_nation=bad, releasable_to=["DEU"])
        assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])


def test_release_items_that_are_not_strings_refuse_the_pair():
    st = _apply(_table(), originator_nation="GBR", releasable_to=["USA", 5, None])
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])


def test_release_that_is_a_string_is_not_split_into_characters():
    st = _apply(_table(), originator_nation="GBR", releasable_to="USA")
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])


def test_release_that_is_a_number_does_not_raise_and_leaves_the_row():
    t = _table()
    st = _apply(t, originator_nation="GBR", releasable_to=5)
    _unchanged(st)


def test_release_that_is_an_object_is_not_read_as_its_keys():
    st = _apply(_table(), originator_nation="GBR", releasable_to={"USA": 1})
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])


# --- a bad releasable_to refuses the whole pair ---------------------------------------------
BAD_RELEASES = {
    "string": "USA",
    "number": 5,
    "bool": True,
    "object": {"USA": 1},
    "list_with_non_string": ["USA", 5],
    "list_with_null": ["USA", None],
}


@pytest.mark.parametrize("bad", list(BAD_RELEASES.values()), ids=list(BAD_RELEASES))
def test_bad_release_leaves_the_whole_row_and_counts_once(bad):
    before = agg.refused_nation_pairs()
    st = _apply(_table(), originator_nation="GBR", releasable_to=bad)
    _unchanged(st)
    assert agg.refused_nation_pairs() == before + 1


def test_bad_release_on_the_older_provenance_shape_is_refused_too():
    before = agg.refused_nation_pairs()
    st = _apply(_table(), provenance={"originator_nation": "GBR", "releasable_to": "USA"})
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])
    assert agg.refused_nation_pairs() == before + 1


def test_null_release_is_read_as_empty_and_not_counted():
    before = agg.refused_nation_pairs()
    st = _apply(_table(), originator_nation="GBR", releasable_to=None)
    assert (st.originator_nation, st.releasable_to) == ("GBR", [])
    assert agg.refused_nation_pairs() == before


def test_refusal_log_carries_the_shape_and_not_the_value(caplog):
    secret = "ZQXJ-RELEASE-7731"
    with caplog.at_level("WARNING", logger="faust_regional.aggregator"):
        _apply(_table(), originator_nation="GBR", releasable_to=[secret, 5, None])
        _apply(_table(), originator_nation="GBR", releasable_to=secret)
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert len(caplog.records) == 2
    assert "a1" in text and "list" in text and "int" in text and "NoneType" in text
    assert "str" in text
    assert secret not in text and "ZQXJ" not in text
    assert str(agg.refused_nation_pairs()) in text


# The record cm-service publishes on asset-cm-state is dataclasses.asdict of its
# as-maintained record: the pair is at the top level, beside the rest.
CM_SERVICE_RECORD = {
    "asset_id": "asset-t-0001", "baseline_id": "BL-T-1", "as_of_ns": 1700000500000000000,
    "installed": [{"slot_id": "engine", "ci_id": "ci-t-1", "installed_at_ns": 1700000000000000000},
                  {"slot_id": "transmission", "ci_id": "ci-t-2", "installed_at_ns": 0}],
    "mod_status": [{"mod_id": "MWO-T-1", "state": 2, "applied_at_ns": 1700000000000000000,
                    "applied_by_work_order": ""}],
    "discrepancies": [], "overall_status": 1, "lifecycle": 1, "last_alerted_status": 0,
    "manual_discrepancies": [], "edge_id": "edge-a", "region_id": "region-a",
    "originator_nation": "ATL", "releasable_to": ["BDR"],
}


def test_the_record_cm_service_publishes_is_read():
    t = _FakeTable()
    _run(agg._apply_cm_state(dict(CM_SERVICE_RECORD), t))
    st = t["asset-t-0001"]
    assert (st.originator_nation, st.releasable_to) == ("ATL", ["BDR"])
    assert (st.cm_overall_status, st.cm_lifecycle) == (1, 1)
    assert st.last_source_edge_id == "edge-a"


def test_the_record_cm_service_publishes_when_unlabelled_leaves_the_pair():
    t = _FakeTable()
    t["asset-t-0001"] = _table().pop("a1")
    rec = {**CM_SERVICE_RECORD, "originator_nation": "", "releasable_to": []}
    _run(agg._apply_cm_state(rec, t))
    st = t["asset-t-0001"]
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])


# --- shapes that are dropped but must be counted and logged, by type only ----------------
LOGGER = "faust_regional.aggregator"


def _warnings(caplog):
    return [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]


@pytest.mark.parametrize("bad", [424242, True, ["ZZZ"], {"k": "ZZZ"}])
@pytest.mark.parametrize("where", ["top", "provenance"])
def test_nation_that_is_not_a_string_is_counted_and_logged_by_type(bad, where, caplog):
    before = agg.refused_nation_pairs()
    pair = {"originator_nation": bad, "releasable_to": ["DEU"]}
    fields = pair if where == "top" else {"provenance": pair}
    with caplog.at_level("WARNING", logger=LOGGER):
        st = _apply(_table(), **fields)
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])
    assert agg.refused_nation_pairs() == before + 1
    msgs = _warnings(caplog)
    assert len(msgs) == 1
    assert "originator_nation" in msgs[0] and type(bad).__name__ in msgs[0]
    assert "424242" not in msgs[0] and "ZZZ" not in msgs[0] and "DEU" not in msgs[0]


@pytest.mark.parametrize("nation", [None, "", "MISSING"])
@pytest.mark.parametrize("where", ["top", "provenance"])
def test_release_without_a_nation_is_counted_and_logged_by_type(nation, where, caplog):
    before = agg.refused_nation_pairs()
    pair = {"releasable_to": ["ZZZ"]}
    if nation != "MISSING":
        pair["originator_nation"] = nation
    fields = pair if where == "top" else {"provenance": pair}
    with caplog.at_level("WARNING", logger=LOGGER):
        st = _apply(_table(), **fields)
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])
    assert agg.refused_nation_pairs() == before + 1
    msgs = _warnings(caplog)
    assert len(msgs) == 1
    assert "releasable_to" in msgs[0] and "originator_nation" in msgs[0] and "list" in msgs[0]
    assert "ZZZ" not in msgs[0]


def test_release_without_a_nation_logs_item_types_not_items(caplog):
    with caplog.at_level("WARNING", logger=LOGGER):
        _apply(_table(), releasable_to=["ZZZ", 424242])
    msgs = _warnings(caplog)
    assert len(msgs) == 1 and "int" in msgs[0]
    assert "ZZZ" not in msgs[0] and "424242" not in msgs[0]


@pytest.mark.parametrize("fields", [
    {"originator_nation": "", "releasable_to": []},
    {},
    {"originator_nation": None, "releasable_to": None},
    {"provenance": {"originator_nation": "", "releasable_to": []}},
    {"provenance": {}},
])
def test_unlabelled_row_is_neither_counted_nor_logged(fields, caplog):
    before = agg.refused_nation_pairs()
    with caplog.at_level("WARNING", logger=LOGGER):
        st = _apply(_table(), **fields)
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])
    assert agg.refused_nation_pairs() == before
    assert _warnings(caplog) == []


def test_a_list_of_strings_is_logged_as_a_plain_list(caplog):
    # The item types are named only when an item is not a string; a list of
    # strings must not log "non-string items of type" followed by nothing.
    with caplog.at_level("WARNING", logger=LOGGER):
        _apply(_table(), originator_nation=["ZZZ"], releasable_to=["DEU"])
        _apply(_table(), releasable_to=["ZZZ"])
    msgs = _warnings(caplog)
    assert len(msgs) == 2
    for m in msgs:
        assert " is list (" in m and "non-string" not in m and "ZZZ" not in m


# --- the first record ever seen for an asset, and a run of refusals -------------------------

@pytest.mark.parametrize("fields", [
    {"originator_nation": "GBR", "releasable_to": "USA"},
    {"originator_nation": "GBR", "releasable_to": ["USA", 5]},
    {"originator_nation": 424242, "releasable_to": ["USA"]},
    {"releasable_to": ["USA"]},
    {"provenance": {"originator_nation": "GBR", "releasable_to": {"USA": 1}}},
])
def test_first_ever_record_with_a_bad_pair_stores_no_row(fields, caplog):
    # Nothing from a refused record is applied, so a first record that is
    # refused leaves the table without the asset; the drop counts.
    table = _FakeTable()
    before = agg.refused_nation_pairs()
    with caplog.at_level("WARNING", logger=LOGGER):
        _run(agg._apply_cm_state(
            {"asset_id": "a1", "overall_status": 2, "lifecycle": 3,
             "edge_id": "edge-new", **fields}, table))
    assert "a1" not in table
    assert agg.refused_nation_pairs() == before + 1
    assert len(_warnings(caplog)) == 1


def test_two_refusals_then_a_good_pair(caplog):
    # Each refusal leaves the earlier pair and counts once; the good pair
    # that follows is applied whole and is neither counted nor logged.
    table = _table()
    before = agg.refused_nation_pairs()
    with caplog.at_level("WARNING", logger=LOGGER):
        st = _apply(table, originator_nation="GBR", releasable_to="DEU")
        assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])
        assert agg.refused_nation_pairs() == before + 1
        st = _apply(table, originator_nation=["GBR"], releasable_to=["DEU"])
        assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])
        assert agg.refused_nation_pairs() == before + 2
        st = _apply(table, originator_nation="GBR", releasable_to=["DEU", "ITA"])
    assert (st.originator_nation, st.releasable_to) == ("GBR", ["DEU", "ITA"])
    assert agg.refused_nation_pairs() == before + 2
    msgs = _warnings(caplog)
    assert len(msgs) == 2
    assert f"(refused so far: {before + 1})" in msgs[0]
    assert f"(refused so far: {before + 2})" in msgs[1]


def test_first_ever_bad_pair_then_a_good_pair_labels_the_row():
    table = _FakeTable()
    before = agg.refused_nation_pairs()
    _apply(table, originator_nation="GBR", releasable_to=7)
    st = _apply(table, originator_nation="GBR", releasable_to=[])
    assert (st.originator_nation, st.releasable_to) == ("GBR", [])
    assert agg.refused_nation_pairs() == before + 1


# --- a refused record applies nothing, a good one applies everything ----------------------

REFUSED_RECORDS = {
    "release_string": {"originator_nation": "GBR", "releasable_to": "DEU"},
    "release_number": {"originator_nation": "GBR", "releasable_to": 5},
    "release_list_with_non_string": {"originator_nation": "GBR", "releasable_to": ["DEU", 5]},
    "nation_not_a_string": {"originator_nation": 424242, "releasable_to": ["DEU"]},
    "release_with_no_nation": {"releasable_to": ["DEU"]},
    "provenance_release_object": {"provenance": {"originator_nation": "GBR",
                                                 "releasable_to": {"DEU": 1}}},
}


@pytest.mark.parametrize("fields", list(REFUSED_RECORDS.values()), ids=list(REFUSED_RECORDS))
def test_a_refused_record_leaves_status_lifecycle_time_and_edge(fields):
    # The asset looks as old as its last good record: the refused record's
    # status, lifecycle and source edge are not applied, and the update time
    # does not move.
    t = _table()
    before = agg.refused_nation_pairs()
    st = _apply(t, edge_id="edge-new", **fields)
    _unchanged(st)
    assert agg.refused_nation_pairs() == before + 1


def test_a_good_unlabelled_record_still_applies_status_time_and_edge():
    st = _apply(_table(), edge_id="edge-new", originator_nation="", releasable_to=[])
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])
    assert (st.cm_overall_status, st.cm_lifecycle) == (2, 3)
    assert st.last_updated_ns > 111
    assert st.last_source_edge_id == "edge-new"


def test_the_refusal_log_says_the_record_was_dropped_whole(caplog):
    with caplog.at_level("WARNING", logger=LOGGER):
        _apply(_table(), originator_nation="GBR", releasable_to=7)
    msgs = _warnings(caplog)
    assert len(msgs) == 1
    assert "nothing applied" in msgs[0] and " is int " in msgs[0]
