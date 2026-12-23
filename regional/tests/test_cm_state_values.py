"""`_apply_cm_state` refuses a record whose status or lifecycle is not an
integer, and the envelope path counts JSON it cannot use.

No Kafka, no Faust runtime. The table helpers come from the nation-pair tests.

Run with: pytest regional/tests/test_cm_state_values.py -v
"""
from __future__ import annotations

import math

import pytest

import aggregator_app as agg
from aggregator_app import inp_pb
from tests.test_cm_state_nation import (
    CM_SERVICE_RECORD, _FakeTable, _apply, _run, _table, _unchanged, _warnings,
)

LOGGER = "faust_regional.aggregator"
SECRET = "ZQXJ-STATUS-7731"

# Not integers: a string (even of digits), an empty string, a bool, a float
# that is not whole or not finite, a list, an object.
NOT_INTEGERS = ["2", "", SECRET, True, False, 1.5, math.nan, math.inf,
                [], [2], {}, {"v": 2}]


@pytest.mark.parametrize("field", ["overall_status", "lifecycle"])
@pytest.mark.parametrize("bad", NOT_INTEGERS)
def test_a_value_that_is_not_an_integer_refuses_the_whole_record(field, bad):
    before = agg.refused_cm_values()
    pairs_before = agg.refused_nation_pairs()
    st = _apply(_table(), originator_nation="GBR", releasable_to=["DEU"],
                edge_id="edge-new", **{field: bad})
    _unchanged(st)
    assert agg.refused_cm_values() == before + 1
    assert agg.refused_nation_pairs() == pairs_before


@pytest.mark.parametrize("field", ["overall_status", "lifecycle"])
def test_a_first_ever_record_with_a_bad_value_stores_no_row(field):
    table = _FakeTable()
    _run(agg._apply_cm_state(
        {"asset_id": "a1", "overall_status": 2, "lifecycle": 3, field: "x"},
        table))
    assert "a1" not in table


def test_a_record_with_both_values_bad_is_counted_once():
    before = agg.refused_cm_values()
    _unchanged(_apply(_table(), overall_status="x", lifecycle="y"))
    assert agg.refused_cm_values() == before + 1


def test_a_bad_value_beside_a_bad_pair_is_counted_once():
    values, pairs = agg.refused_cm_values(), agg.refused_nation_pairs()
    _unchanged(_apply(_table(), overall_status="x", originator_nation=5))
    assert agg.refused_cm_values() + agg.refused_nation_pairs() == values + pairs + 1


@pytest.mark.parametrize("status,lifecycle", [(2, 3), (2.0, 3.0), (0, 0)])
def test_integers_and_whole_floats_still_apply(status, lifecycle):
    before = agg.refused_cm_values()
    st = _apply(_table(), overall_status=status, lifecycle=lifecycle)
    assert (st.cm_overall_status, st.cm_lifecycle) == (int(status), int(lifecycle))
    assert type(st.cm_overall_status) is int and type(st.cm_lifecycle) is int
    assert agg.refused_cm_values() == before


def test_missing_or_null_values_still_read_as_zero():
    table = _table()
    _run(agg._apply_cm_state({"asset_id": "a1"}, table))
    assert (table["a1"].cm_overall_status, table["a1"].cm_lifecycle) == (0, 0)
    st = _apply(_table(), overall_status=None, lifecycle=None)
    assert (st.cm_overall_status, st.cm_lifecycle) == (0, 0)


def test_the_record_cm_service_publishes_is_not_refused():
    before = agg.refused_cm_values()
    table = _FakeTable()
    _run(agg._apply_cm_state(dict(CM_SERVICE_RECORD), table))
    st = table["asset-t-0001"]
    assert (st.cm_overall_status, st.cm_lifecycle) == (1, 1)
    assert agg.refused_cm_values() == before


def test_the_refusal_log_names_the_field_and_type_and_not_the_value(caplog):
    with caplog.at_level("WARNING", logger=LOGGER):
        _apply(_table(), overall_status=SECRET)
        _apply(_table(), lifecycle=[SECRET])
    text = "\n".join(_warnings(caplog))
    assert len(_warnings(caplog)) == 2
    assert "overall_status is str, not an integer" in text
    assert "lifecycle is list" in text
    assert "nothing applied" in text and "a1" in text
    assert SECRET not in text and "ZQXJ" not in text
    assert "(refused so far: %d)" % agg.refused_cm_values() in text


# --- the envelope path -----------------------------------------------------

def _envelope(json_text, asset_id="a1"):
    env = inp_pb.RegionalAggregatorInput()
    env.asset_id = asset_id
    # The field is bytes on the wire.
    env.asset_cm_state_json = (json_text.encode("utf-8")
                               if isinstance(json_text, str) else json_text)
    return env


def _dispatch(table, json_text):
    _run(agg._dispatch_envelope(_envelope(json_text), table))


@pytest.mark.parametrize("text", ["{not json " + SECRET, "", b"\xff\xfe{", "[1, 2]", '"a1"', "7", "null"])
def test_enveloped_json_that_is_not_an_object_is_counted_and_applies_nothing(text):
    before = agg.bad_cm_json()
    table = _table()
    _dispatch(table, text)
    _unchanged(table["a1"])
    assert agg.bad_cm_json() == before + 1


def test_the_json_log_carries_the_type_and_not_the_text(caplog):
    with caplog.at_level("WARNING", logger=LOGGER):
        _dispatch(_table(), "{not json " + SECRET)
        _dispatch(_table(), "[1, 2]")
    text = "\n".join(_warnings(caplog))
    assert len(_warnings(caplog)) == 2
    assert "did not parse: JSONDecodeError" in text
    assert "parsed to list, not an object" in text
    assert SECRET not in text and "ZQXJ" not in text and "not json" not in text
    assert "(dropped so far: %d)" % agg.bad_cm_json() in text


def test_good_enveloped_json_still_applies():
    before = agg.bad_cm_json()
    table = _table()
    _dispatch(table, '{"asset_id": "a1", "overall_status": 2, "lifecycle": 3}')
    assert (table["a1"].cm_overall_status, table["a1"].cm_lifecycle) == (2, 3)
    assert agg.bad_cm_json() == before


def test_an_enveloped_record_with_a_bad_value_is_refused_not_raised():
    before = agg.refused_cm_values()
    table = _table()
    _dispatch(table, '{"asset_id": "a1", "overall_status": "x", "lifecycle": 3}')
    _unchanged(table["a1"])
    assert agg.refused_cm_values() == before + 1


# --- the asset_id and the provenance ----------------------------------------

def _dropped():
    """Every CM record dropped since start, by the counters' own sum."""
    return (agg.refused_nation_pairs() + agg.refused_cm_values()
            + agg.bad_cm_json() + agg.bad_cm_asset_ids())


# Not a non-empty string: missing or null, empty, a number (0 included), a
# bool, a list, an object.
BAD_ASSET_IDS = [None, "", 0, 5, 1.5, True, False, [], ["a1"], {}, {"a": 1}]


@pytest.mark.parametrize("bad", BAD_ASSET_IDS)
def test_an_asset_id_that_is_not_a_non_empty_string_refuses_the_record(bad):
    before, all_before = agg.bad_cm_asset_ids(), _dropped()
    table = _table()
    _run(agg._apply_cm_state(
        {"asset_id": bad, "overall_status": 2, "lifecycle": 3,
         "originator_nation": "GBR", "releasable_to": ["DEU"]}, table))
    assert list(table) == ["a1"]
    _unchanged(table["a1"])
    assert agg.bad_cm_asset_ids() == before + 1
    assert _dropped() == all_before + 1


def test_a_record_with_no_asset_id_key_is_counted():
    before = agg.bad_cm_asset_ids()
    table = _FakeTable()
    _run(agg._apply_cm_state({"overall_status": 2, "lifecycle": 3}, table))
    assert dict(table) == {}
    assert agg.bad_cm_asset_ids() == before + 1


# Read only when the top level has neither key. Missing or null is no pair.
BAD_PROVENANCE = ["GBR", "", 5, True, [], ["GBR", ["DEU"]]]


@pytest.mark.parametrize("bad", BAD_PROVENANCE)
def test_a_provenance_that_is_not_an_object_refuses_the_whole_record(bad):
    pairs, all_before = agg.refused_nation_pairs(), _dropped()
    st = _apply(_table(), edge_id="edge-new", provenance=bad)
    _unchanged(st)
    assert agg.refused_nation_pairs() == pairs + 1
    assert _dropped() == all_before + 1


def test_a_first_ever_record_with_a_bad_provenance_stores_no_row():
    table = _FakeTable()
    _run(agg._apply_cm_state(
        {"asset_id": "a1", "overall_status": 2, "lifecycle": 3,
         "provenance": "GBR"}, table))
    assert "a1" not in table


def test_a_null_provenance_is_no_pair_and_the_record_applies():
    pairs = agg.refused_nation_pairs()
    st = _apply(_table(), provenance=None)
    assert (st.cm_overall_status, st.cm_lifecycle) == (2, 3)
    assert (st.originator_nation, st.releasable_to) == ("FRA", ["USA"])
    assert agg.refused_nation_pairs() == pairs


def test_a_provenance_is_not_read_when_the_top_level_has_the_pair():
    pairs = agg.refused_nation_pairs()
    st = _apply(_table(), originator_nation="GBR", releasable_to=["DEU"],
                provenance="not read")
    assert (st.originator_nation, st.releasable_to) == ("GBR", ["DEU"])
    assert agg.refused_nation_pairs() == pairs


def test_an_envelope_with_an_empty_asset_id_and_a_cm_record_is_counted():
    before, all_before = agg.bad_cm_asset_ids(), _dropped()
    table = _table()
    _run(agg._dispatch_envelope(
        _envelope('{"asset_id": "a1", "overall_status": 2, "lifecycle": 3}',
                  asset_id=""), table))
    _unchanged(table["a1"])
    assert agg.bad_cm_asset_ids() == before + 1
    assert _dropped() == all_before + 1


def test_an_envelope_with_an_empty_asset_id_and_another_payload_is_counted():
    before, cm_before = agg.envelopes_without_asset_id(), _dropped()
    env = inp_pb.RegionalAggregatorInput()
    env.logistics_status.SetInParent()
    table = _table()
    _run(agg._dispatch_envelope(env, table))
    _unchanged(table["a1"])
    assert agg.envelopes_without_asset_id() == before + 1
    assert _dropped() == cm_before


def _counters():
    return {"refused_nation_pairs": agg.refused_nation_pairs(),
            "refused_cm_values": agg.refused_cm_values(),
            "bad_cm_json": agg.bad_cm_json(),
            "bad_cm_asset_ids": agg.bad_cm_asset_ids()}


def _all_counters():
    """The CM counters and the envelope counters: a record counted in the CM
    sum must not also be counted as a dropped envelope."""
    return dict(_counters(),
                envelopes_without_asset_id=agg.envelopes_without_asset_id(),
                envelopes_for_other_region=agg.envelopes_for_other_region(),
                bad_envelope_bytes=agg.bad_envelope_bytes())


def test_the_counters_add_up_to_every_cm_record_dropped():
    """One record of each kind of fault, and two faults in one record: each
    record moves its own counter by one and no other, and the sum moves by
    one per record."""
    all_before = _dropped()
    table = _table()
    cases = [
        ({"asset_id": "a1", "overall_status": "x"}, "refused_cm_values"),
        ({"asset_id": "a1", "lifecycle": [1]}, "refused_cm_values"),
        ({"asset_id": "a1", "originator_nation": 5}, "refused_nation_pairs"),
        ({"asset_id": "a1", "provenance": "GBR"}, "refused_nation_pairs"),
        ({"asset_id": 7}, "bad_cm_asset_ids"),
        ({"asset_id": [SECRET], "overall_status": "x", "provenance": 5},
         "bad_cm_asset_ids"),
        ("{not json", "bad_cm_json"),
        (_envelope("{}", asset_id=""), "bad_cm_asset_ids"),
    ]
    for record, counter in cases:
        before = _all_counters()
        if isinstance(record, dict):
            _run(agg._apply_cm_state(record, table))
        elif isinstance(record, str):
            _dispatch(table, record)
        else:
            _run(agg._dispatch_envelope(record, table))
        after = _all_counters()
        expected = dict(before, **{counter: before[counter] + 1})
        assert after == expected, (record, counter)
    _unchanged(table["a1"])
    assert _dropped() == all_before + len(cases)


def test_the_asset_id_and_provenance_logs_carry_the_type_and_not_the_value(caplog):
    ids = agg.bad_cm_asset_ids()
    pairs = agg.refused_nation_pairs()
    envs = agg.envelopes_without_asset_id()
    with caplog.at_level("WARNING", logger=LOGGER):
        _run(agg._apply_cm_state({"asset_id": [SECRET]}, _table()))
        _run(agg._apply_cm_state({"asset_id": None}, _table()))
        _apply(_table(), provenance=SECRET)
        env = inp_pb.RegionalAggregatorInput()
        env.logistics_status.SetInParent()
        _run(agg._dispatch_envelope(env, _table()))
    lines = _warnings(caplog)
    assert len(lines) == 4
    assert "the record's asset_id is list, not a non-empty string" in lines[0]
    assert lines[0].endswith("(refused so far: %d)" % (ids + 1))
    assert "the record's asset_id is missing or null" in lines[1]
    assert lines[1].endswith("(refused so far: %d)" % (ids + 2))
    assert "nation pair provenance (not an object) is str" in lines[2]
    assert lines[2].endswith("(refused so far: %d)" % (pairs + 1))
    assert "dropped envelope with payload logistics_status" in lines[3]
    assert lines[3].endswith("(dropped so far: %d)" % (envs + 1))
    text = "\n".join(lines)
    assert SECRET not in text and "ZQXJ" not in text


REGION = "region-a"


def _wire(asset_id="a1", region_id="", json_text='{"asset_id": "a1"}'):
    env = _envelope(json_text, asset_id=asset_id)
    env.region_id = region_id
    return env.SerializeToString()


def test_an_envelope_for_another_region_is_counted_logged_and_applies_nothing(caplog):
    table = _table()
    before = agg.envelopes_for_other_region()
    cm_before = _counters()
    with caplog.at_level("WARNING", logger=LOGGER):
        _run(agg._handle_fan_in_record(
            _wire(region_id="region-b", json_text='{"asset_id": "a1", "overall_status": 3}'),
            REGION, table))
    _unchanged(table["a1"])
    assert agg.envelopes_for_other_region() == before + 1
    assert _counters() == cm_before
    lines = _warnings(caplog)
    assert len(lines) == 1
    assert "dropped envelope tagged region_id='region-b'" in lines[0]
    assert lines[0].endswith("(dropped so far: %d)" % (before + 1))


@pytest.mark.parametrize("tag", [REGION, ""])
def test_an_envelope_for_this_region_or_untagged_is_dispatched(tag, monkeypatch):
    seen = []

    async def fake_dispatch(env, table):
        seen.append((env.asset_id, env.region_id))

    monkeypatch.setattr(agg, "_dispatch_envelope", fake_dispatch)
    before = agg.envelopes_for_other_region()
    _run(agg._handle_fan_in_record(_wire(region_id=tag), REGION, _table()))
    assert seen == [("a1", tag)]
    assert agg.envelopes_for_other_region() == before


def test_empty_and_unparseable_fan_in_bytes_dispatch_nothing(monkeypatch):
    seen = []

    async def fake_dispatch(env, table):
        seen.append(env)

    monkeypatch.setattr(agg, "_dispatch_envelope", fake_dispatch)
    _run(agg._handle_fan_in_record(b"", REGION, _table()))
    _run(agg._handle_fan_in_record(b"\xff\xff\xff", REGION, _table()))
    assert seen == []


def test_fan_in_bytes_that_do_not_parse_are_counted_and_logged_by_length(
        monkeypatch, caplog):
    seen = []

    async def fake_dispatch(env, table):
        seen.append(env)

    monkeypatch.setattr(agg, "_dispatch_envelope", fake_dispatch)
    raw = b"\xff\xff\xff" + SECRET.encode()
    before, others = agg.bad_envelope_bytes(), _all_counters()
    with caplog.at_level("WARNING", logger=LOGGER):
        _run(agg._handle_fan_in_record(raw, REGION, _table()))
        _run(agg._handle_fan_in_record(b"", REGION, _table()))
    assert seen == []
    assert agg.bad_envelope_bytes() == before + 1
    assert _all_counters() == dict(others, bad_envelope_bytes=before + 1)
    lines = _warnings(caplog)
    assert len(lines) == 1
    assert "its bytes did not parse as an envelope" in lines[0]
    assert ", %d bytes (dropped so far: %d)" % (len(raw), before + 1) in lines[0]
    # The exception's type, never its text, names why the parse failed.
    assert "envelope: DecodeError, %d bytes" % len(raw) in lines[0]
    assert SECRET not in lines[0]
