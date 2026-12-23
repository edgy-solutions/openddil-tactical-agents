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
    assert str(agg.refused_cm_values()) in text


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
    assert str(agg.bad_cm_json()) in text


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
