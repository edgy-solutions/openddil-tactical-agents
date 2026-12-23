"""The aggregator writes one withheld tally per rollup per sweep (label mode).

The tally holds the contributors a rollup left out of every class row, as
counts by reason and nothing else. Offline, in the style of
test_rollup_row_not_sent.py: fake topics record (key, value).

Test 9 reaches the aggregator's own reasons from records, and checks the
words the code and the labels library can produce against the tally's name
rule; see its docstring for what it covers.

Run with: pytest regional/tests/test_withheld_tally.py -v
"""
from __future__ import annotations

import ast
import asyncio
import inspect
import json
import logging
import textwrap

import pytest
from faust.exceptions import ProducerSendError

tally_pb = pytest.importorskip("openddil.regional.v1.region_withheld_tally_pb2")

from openddil.regional.v1 import region_fleet_summary_pb2 as fs_pb  # noqa: E402

import aggregator_app as agg  # noqa: E402
from openddil_labels import admission as lib_admission  # noqa: E402
from openddil_labels import lk2 as lib_lk2  # noqa: E402
from openddil_labels import rollup as lib_rollup  # noqa: E402
from openddil_labels.lk2 import compile_label  # noqa: E402
from tests._slots import INPUTS, fill_slots  # noqa: E402
from tests.test_outputs_by_input_label import (  # noqa: E402
    _apply_cm, _asset, _cm_label, _cm_payload, _put,
)
from tests.test_region_label_classes import (  # noqa: E402
    POLICY_A, POLICY_B, REGION, _dims, _policy,
)

OUTPUTS = ("fleet", "factors", "wear")
KEYS = [f"{REGION}|{n}" for n in ("fleet_summary", "top_factors", "wear_trends")]
NAME_OF = dict(zip(OUTPUTS, KEYS))


class _Topic:
    def __init__(self):
        self.sent = []

    async def send(self, key, value):
        self.sent.append((key, value))


class _Table(dict):
    def __missing__(self, key):
        return agg.AssetState()


class _Delivered(_Topic):
    async def send(self, key, value):
        self.sent.append((key, value))
        fut = asyncio.get_running_loop().create_future()
        fut.set_result(None)
        return fut


class _NeverReports(_Topic):
    async def send(self, key, value):
        self.sent.append((key, value))
        return asyncio.get_running_loop().create_future()


class _RefusesOne(_Topic):
    def __init__(self, key):
        super().__init__()
        self.refused = key

    async def send(self, key, value):
        if key == self.refused:
            raise ProducerSendError("Error while sending: refused")
        self.sent.append((key, value))


class _Rig:
    def __init__(self, tally=None):
        self.assets = _Table()
        self.emitted = {}
        self.fleet, self.factors, self.wear = _Topic(), _Topic(), _Topic()
        self.tally = tally or _Delivered()

    def topics(self):
        return (self.fleet, self.factors, self.wear, self.tally)

    def sweep(self):
        for t in self.topics():
            t.sent.clear()

        async def go():
            await agg._emit_rollups(
                region_id=REGION, assets_latest=self.assets,
                emitted=self.emitted, out_fleet_summary=self.fleet,
                out_top_factors=self.factors, out_wear_trends=self.wear,
                out_withheld_tally=self.tally)
            await asyncio.sleep(0)
            await asyncio.sleep(0)

        asyncio.new_event_loop().run_until_complete(go())

    def tallies(self):
        out = {}
        for k, v in self.tally.sent:
            m = tally_pb.RegionWithheldTally()
            m.ParseFromString(v)
            out[k] = m
        return out


@pytest.fixture(autouse=True)
def _label_mode():
    agg._LABEL_POLICY = _policy(POLICY_A)
    # The shared fixture in conftest.py clears the tally state.
    for name in ("_ROWS_NOT_SENT", "_ROWS_DELIVERY_UNKNOWN", "_ROW_PENDING",
                 "_EARLIER_ENTRY_LOGGED"):
        getattr(agg, name).clear()
    yield
    agg._LABEL_POLICY = None


def _classed(severity=1, **fields):
    st = _asset(logistics_severity=severity,
                logistics_factors=[("F1", "HIGH")],
                sustainment_wear={"engine": {"unit": "h", "rul": 5.0}},
                **fields)
    _put(st, "logistics", _dims())
    _put(st, "sustainment", _dims())
    return st


def _mixed(r):
    r.assets["asset-classed-1"] = _classed()
    r.assets["asset-classed-2"] = _classed(2)
    r.assets["asset-unlabelled"] = fill_slots(
        _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")],
               sustainment_wear={"engine": {"unit": "h", "rul": 5.0}}),
        only=["logistics", "sustainment"])
    r.assets["asset-other-policy"] = _put(
        _put(_asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")],
                    sustainment_wear={"engine": {"unit": "h", "rul": 5.0}}),
             "logistics", _dims(), policy_id=POLICY_B),
        "sustainment", _dims(), policy_id=POLICY_B)
    r.assets["asset-empty"] = _asset()


def _snapshot(r):
    return list(r.assets.items())


# 1
def test_mixed_fleet_gives_three_tallies_that_match_the_partition():
    r = _Rig()
    _mixed(r)
    r.sweep()
    assert [k for k, _ in r.tally.sent] == KEYS
    tallies = r.tallies()
    (fleet_row,) = [fs_pb.RegionFleetSummary.FromString(v) for _k, v in r.fleet.sent]
    for output, key in NAME_OF.items():
        m = tallies[key]
        _classes, withheld = agg._partition_by_label(
            _snapshot(r), agg._LABEL_POLICY, output)
        assert withheld
        assert m.region_id == REGION
        assert key == m.region_id + "|" + tally_pb.RegionRollup.Name(
            m.rollup)[len("REGION_ROLLUP_"):].lower()
        assert dict(m.withheld_by_reason) == withheld
        assert m.withheld_total == sum(m.withheld_by_reason.values())
        assert m.observed_at == fleet_row.observed_at
        assert m.provenance.producer_id and m.provenance.region_id == REGION
        assert list(m.provenance.releasable_to) == []
        assert m.provenance.originator_nation == ""
        assert m.provenance.label.key == ""
        assert m.provenance.label.body == b""
    assert len(tallies[KEYS[0]].withheld_by_reason) >= 2


# 2
def test_nothing_withheld_still_gives_three_empty_tallies():
    r = _Rig()
    r.assets["a"] = _classed()
    r.sweep()
    tallies = r.tallies()
    assert list(tallies) == KEYS
    for m in tallies.values():
        assert dict(m.withheld_by_reason) == {} and m.withheld_total == 0


# 3
def test_every_contributor_withheld_gives_no_class_row_and_three_tallies():
    r = _Rig()
    for i in range(4):
        r.assets[f"a{i}"] = fill_slots(
            _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")],
                   sustainment_wear={"engine": {"unit": "h", "rul": 5.0}}),
            only=["logistics", "sustainment"])
    r.sweep()
    assert not (r.fleet.sent or r.factors.sent or r.wear.sent)
    tallies = r.tallies()
    assert list(tallies) == KEYS
    assert tallies[KEYS[0]].withheld_total == 4


# 4
def test_cold_start_sends_nothing():
    r = _Rig()
    r.sweep()
    assert not any(t.sent for t in r.topics())


# 5
def test_outputs_do_not_share_a_tally():
    r = _Rig()
    # Classed for fleet (cm is seen and labelled), withheld from factors
    # (logistics seen, unlabelled).
    st = _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")],
                cm_overall_status=1)
    fill_slots(st, only=["logistics"])
    _put(st, "cm", _dims())
    r.assets["a1"] = st
    # Classed for factors, withheld from fleet (logistics and cm authors differ).
    st2 = _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")],
                 cm_overall_status=1)
    _put(st2, "logistics", _dims(nation="ATL"))
    _put(st2, "cm", _dims(nation="BDR"))
    r.assets["a2"] = st2
    r.sweep()
    t = r.tallies()
    assert dict(t[KEYS[0]].withheld_by_reason) == {
        "input_unlabelled_logistics": 1, "dimension_missing": 1}
    assert dict(t[KEYS[1]].withheld_by_reason) == {"input_unlabelled_logistics": 1}
    assert t[KEYS[2]].withheld_total == 0
    _c, fleet_w = agg._partition_by_label(_snapshot(r), agg._LABEL_POLICY, "fleet")
    assert dict(t[KEYS[0]].withheld_by_reason) == fleet_w
    assert "dimension_missing" not in t[KEYS[1]].withheld_by_reason


# 6
def test_nation_mode_sends_no_tally_and_the_class_rows_are_as_before():
    agg._LABEL_POLICY = None
    r = _Rig()
    r.assets["a1"] = fill_slots(_asset(logistics_severity=1), nation="ATL",
                                only=["logistics"])
    r.assets["a2"] = _asset(logistics_severity=1, label_key="lk2:old",
                            label_body="{}")
    r.sweep()
    assert r.tally.sent == []
    assert len(r.fleet.sent) >= 1


# 7
def test_tally_reasons_keeps_plain_names_and_counts_the_rest(caplog):
    raw = {"ok_word": 2, "Bad:Word": 3, "": 1, "x" * 65: 1, "zero": 0,
           "has space": 2, 7: 1}
    with caplog.at_level(logging.ERROR, logger="faust_regional.aggregator"):
        out = agg._tally_reasons(raw)
    assert out == {"ok_word": 2, "reason_name_refused": 8}
    text = "\n".join(caplog.messages)
    assert caplog.messages
    assert "Bad:Word" not in text and "has space" not in text
    assert "x" * 65 not in text


# 8
def test_a_reason_with_data_in_it_never_reaches_the_tally(monkeypatch):
    def partition(snapshot, policy, output):
        return {}, {"ATL only: asset-7": 3}

    monkeypatch.setattr(agg, "_partition_by_label", partition)
    r = _Rig()
    r.assets["asset-7"] = _classed()
    r.sweep()
    assert len(r.tally.sent) == 3
    for _k, raw in r.tally.sent:
        assert b"asset-7" not in raw
        m = tally_pb.RegionWithheldTally.FromString(raw)
        assert all(agg._REASON_NAME.fullmatch(k) for k in m.withheld_by_reason)
        assert dict(m.withheld_by_reason) == {"reason_name_refused": 3}
        assert m.withheld_total == 3


LIBRARY_NAMES = [
    (lib_admission, n) for n in (
        "DIMENSION_UNDECLARED", "DIMENSION_MISSING", "VALUE_OUT_OF_VOCABULARY",
        "HIERARCHICAL_EMPTY", "VALUE_MALFORMED", "DIMENSION_AMBIGUOUS")
] + [(lib_rollup, "NO_LABEL")] + [
    (lib_lk2, n) for n in (
        "NO_POLICY", "POLICY_ID_NOT_URN_OID", "DECLARATION_NOT_LK2",
        "AUTHOR_EMPTY", "ROLLUP_WITH_AUTHOR", "RELEASE_ABSENT",
        "LIFE_MALFORMED", "FORM_IS_LK1")
]


def _output_label_words() -> set:
    """The string literals _output_label returns as a reason."""
    tree = ast.parse(textwrap.dedent(inspect.getsource(agg._output_label)))
    words = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Return):
            for c in ast.walk(node):
                if (isinstance(c, ast.Constant) and isinstance(c.value, str)
                        and c.value not in OUTPUTS):
                    words.add(c.value)
    return words


# 9
def test_every_reason_the_aggregator_produces_is_a_plain_name():
    """Reasons reached from records through a whole sweep are plain names,
    and so is every word the code can produce: the aggregator's own
    constants and the literals returned by _output_label, and each refusal
    name of the labels library under the class_key_ prefix and bare. The
    library exports no list of its refusal names, so those are the constants
    of that name in its source: admission.py (Refused), rollup.py (NO_LABEL)
    and lk2.py (NoKey). The words come from the code itself, not from a list
    here; a new constant the library adds to those files is not seen until it
    is added to LIBRARY_NAMES below."""
    pol = agg._LABEL_POLICY
    key, body = compile_label(
        {"nation": {"author": ["ATL", "BDR"], "release": []},
         "data_rights_holder": []}, pol.declaration, life=None)
    r = _Rig()

    def full(name):
        # Data on every input; fleet reads the claim alone once the asset
        # has a terminal status, logistics and cm before that.
        return _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")],
                      sustainment_wear={"engine": {"unit": "h", "rul": 5.0}},
                      cm_overall_status=1,
                      operational_status="destroyed" if name == "claim" else "")

    for name in INPUTS:
        # input_unlabelled_<input>: every other input labelled, this one not.
        st = full(name)
        for other in INPUTS:
            if other != name:
                _put(st, other, _dims())
        fill_slots(st, only=[name])
        r.assets[f"unl-{name}"] = st
        # earlier_entry_<input>: data on this input without a slot.
        st = full(name)
        for other in INPUTS:
            if other != name:
                _put(st, other, _dims())
        r.assets[f"early-{name}"] = st
    # other_policy: every input under another policy.
    st = full("logistics")
    for i in INPUTS:
        _put(st, i, _dims(), policy_id=POLICY_B)
    r.assets["other"] = st
    st = full("logistics")
    fill_slots(st, key=key, body=json.dumps(body))
    r.assets["not-admissible"] = st
    r.assets["no-input"] = _asset()
    r.sweep()
    seen = set()
    for m in r.tallies().values():
        for reason in m.withheld_by_reason:
            assert agg._REASON_NAME.fullmatch(reason), reason
            seen.add(reason)
    assert "reason_name_refused" not in seen
    expected = {f"input_unlabelled_{n}" for n in INPUTS}
    expected |= {f"earlier_entry_{n}" for n in INPUTS}
    expected |= {"no_input", "other_policy", "label_body_not_admissible"}
    assert expected <= seen, expected - seen
    # The words the code can produce, taken from the code.
    own = {agg.OTHER_POLICY, agg.NOT_ADMISSIBLE}
    own |= _output_label_words()
    assert {"no_input", "high_water_failed"} <= own
    lib = {getattr(mod, name) for mod, name in LIBRARY_NAMES}
    assert len(lib) == len(LIBRARY_NAMES)
    words = own | {f"class_key_{w}" for w in lib} | lib
    for word in sorted(words):
        assert agg._REASON_NAME.fullmatch(word), word
    kept = agg._tally_reasons({w: 1 for w in words})
    assert kept == {w: 1 for w in words}


# 10
def test_a_refused_tally_is_counted_and_the_rest_go_out():
    r = _Rig(tally=_RefusesOne(KEYS[1]))
    _mixed(r)
    r.sweep()
    assert agg._ROWS_NOT_SENT.get(("tally", "ProducerSendError")) == 1
    assert [k for k, _ in r.tally.sent] == [KEYS[0], KEYS[2]]
    assert r.fleet.sent and r.factors.sent and r.wear.sent


# 11
def test_a_tally_whose_delivery_never_reports_is_counted_once_at_the_next_sweep():
    r = _Rig(tally=_NeverReports())
    _mixed(r)
    r.sweep()
    assert not any(k[0] == "tally" for k in agg._ROWS_DELIVERY_UNKNOWN)
    r.sweep()
    tally_unknown = {k: n for k, n in agg._ROWS_DELIVERY_UNKNOWN.items()
                     if k[0] == "tally"}
    assert tally_unknown == {
        ("tally", "delivery_not_reported_by_next_sweep"): 3}


# 12
def test_tallies_are_never_tracked_or_retired():
    r = _Rig()
    _mixed(r)
    r.sweep()
    r.sweep()
    assert r.emitted
    assert all(k.startswith(("fleet|", "factors|", "wear|")) for k in r.emitted)
    assert len(r.tally.sent) == 3
    # The class vanishes: its retirement goes to the class topics only.
    for aid in list(r.assets):
        fill_slots(r.assets[aid], only=list(INPUTS))
    r.sweep()
    assert r.fleet.sent
    assert len(r.tally.sent) == 3
    assert all(k in KEYS for k, _ in r.tally.sent)


# 13
def test_tally_bytes_hold_no_asset_id():
    r = _Rig()
    _mixed(r)
    r.sweep()
    for _k, raw in r.tally.sent:
        for aid in r.assets:
            assert aid.encode() not in raw


class _Futs(_Topic):
    """A tally topic whose deliveries stay open; the test settles them."""

    def __init__(self):
        super().__init__()
        self.futs = []

    async def send(self, key, value):
        self.sent.append((key, value))
        fut = asyncio.get_running_loop().create_future()
        self.futs.append(fut)
        return fut


def _sweeps_then_settle(r, settle):
    """Two sweeps in one loop, then settle the first sweep's deliveries."""
    async def sweep():
        await agg._emit_rollups(
            region_id=REGION, assets_latest=r.assets, emitted=r.emitted,
            out_fleet_summary=r.fleet, out_top_factors=r.factors,
            out_wear_trends=r.wear, out_withheld_tally=r.tally)
        await asyncio.sleep(0)

    async def go():
        await sweep()
        first = list(r.tally.futs)
        assert len(first) == 3
        await sweep()
        settle(first)
        await asyncio.sleep(0)
        await asyncio.sleep(0)

    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(go())
    finally:
        loop.close()


def _tally_counts():
    return ({k: n for k, n in agg._ROWS_DELIVERY_UNKNOWN.items()
             if k[0] == "tally"},
            {k: n for k, n in agg._ROWS_NOT_SENT.items() if k[0] == "tally"})


# 14
def test_all_withheld_then_an_empty_table_sends_a_zero_tally_every_sweep():
    r = _Rig()
    for i in range(4):
        r.assets[f"a{i}"] = fill_slots(
            _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")],
                   sustainment_wear={"engine": {"unit": "h", "rul": 5.0}}),
            only=["logistics", "sustainment"])
    r.sweep()
    assert r.tallies()[KEYS[0]].withheld_total == 4
    assert not r.emitted
    r.assets.clear()
    for _ in range(2):
        r.sweep()
        assert not (r.fleet.sent or r.factors.sent or r.wear.sent)
        tallies = r.tallies()
        assert [k for k, _ in r.tally.sent] == KEYS
        for m in tallies.values():
            assert dict(m.withheld_by_reason) == {}
            assert m.withheld_total == 0
            assert m.observed_at.seconds > 0


# 15
def test_a_zero_tally_follows_a_non_zero_one_while_class_rows_go_out():
    r = _Rig()
    r.assets["classed"] = _classed()
    r.assets["late"] = fill_slots(
        _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")],
               sustainment_wear={"engine": {"unit": "h", "rul": 5.0}}),
        only=["logistics", "sustainment"])
    r.sweep()
    first = r.tallies()
    assert first[KEYS[1]].withheld_total == 1
    # The withheld contributor gets a usable label.
    _put(r.assets["late"], "logistics", _dims())
    _put(r.assets["late"], "sustainment", _dims())
    r.sweep()
    assert r.fleet.sent and r.factors.sent and r.wear.sent
    second = r.tallies()
    assert list(second) == KEYS
    for m in second.values():
        assert dict(m.withheld_by_reason) == {}
        assert m.withheld_total == 0


# 16
def test_a_tally_counted_unknown_at_the_next_sweep_is_not_counted_again_on_cancel():
    r = _Rig(tally=_Futs())
    _mixed(r)
    _sweeps_then_settle(r, lambda futs: [f.cancel() for f in futs])
    unknown, not_sent = _tally_counts()
    assert unknown == {("tally", "delivery_not_reported_by_next_sweep"): 3}
    assert not_sent == {}


# 17
def test_a_tally_counted_unknown_at_the_next_sweep_and_failing_later_is_also_not_sent():
    r = _Rig(tally=_Futs())
    _mixed(r)

    def fail(futs):
        for f in futs:
            f.set_exception(ProducerSendError("late failure"))

    _sweeps_then_settle(r, fail)
    unknown, not_sent = _tally_counts()
    assert unknown == {("tally", "delivery_not_reported_by_next_sweep"): 3}
    assert not_sent == {("tally", "ProducerSendError"): 3}


# 18
def test_counts_that_are_not_positive_whole_numbers_are_left_out_and_logged(caplog):
    names = ("good_reason", "zero_reason", "negative_reason", "true_reason",
             "string_reason")
    raw = {names[0]: 2, names[1]: 0, names[2]: -1, names[3]: True,
           names[4]: "3"}
    with caplog.at_level(logging.ERROR, logger="faust_regional.aggregator"):
        out = agg._tally_reasons(raw)
    assert out == {"good_reason": 2}
    assert len(caplog.records) == 1
    msg = caplog.records[0].getMessage()
    assert "4 withheld counts left out" in msg
    assert not any(n in msg for n in names)
    caplog.clear()
    with caplog.at_level(logging.ERROR, logger="faust_regional.aggregator"):
        agg._tally_reasons({"good_reason": 2})
    assert not caplog.records


def test_the_left_out_count_keeps_running_across_sweeps(caplog):
    with caplog.at_level(logging.ERROR, logger="faust_regional.aggregator"):
        agg._tally_reasons({"a_reason": 0, "b_reason": -1})
        agg._tally_reasons({"c_reason": "3"})
    msgs = [rec.getMessage() for rec in caplog.records]
    assert len(msgs) == 2
    assert "2 withheld counts left out" in msgs[0] and "2 so far" in msgs[0]
    assert "1 withheld counts left out" in msgs[1] and "3 so far" in msgs[1]
    assert agg._TALLY_COUNTS_LEFT_OUT == {"counts": 3}


def test_after_a_restart_with_an_empty_table_no_tally_is_sent_and_the_old_one_stays():
    r = _Rig()
    r.assets["a"] = fill_slots(
        _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")],
               sustainment_wear={"engine": {"unit": "h", "rul": 5.0}}),
        only=["logistics", "sustainment"])
    r.sweep()
    assert r.tallies()[KEYS[0]].withheld_total == 1
    # The restart: no memory of a tally sent, and the table not restored.
    agg._TALLY_SENT.clear()
    r.assets.clear()
    r.sweep()
    assert not r.tally.sent
    assert not (r.fleet.sent or r.factors.sent or r.wear.sent)


def test_a_rollup_never_tallied_gets_no_zero_when_another_one_was():
    r = _Rig()
    agg._TALLY_SENT.add((REGION, "fleet"))
    r.sweep()
    assert [k for k, _ in r.tally.sent] == [KEYS[0]]
    m = r.tallies()[KEYS[0]]
    assert dict(m.withheld_by_reason) == {}
    assert m.withheld_total == 0
    assert m.rollup == tally_pb.RegionRollup.Value("REGION_ROLLUP_FLEET_SUMMARY")


# 19
def test_a_cm_record_without_a_label_is_withheld_and_counted_in_once_labelled():
    """A maintenance status record written before its writer carried labels
    has none: the asset is out of the fleet row and in the fleet tally. Its
    next record, with a label, puts it in the row and the tally goes to zero."""
    r = _Rig()
    r.assets["a1"] = _classed()
    _apply_cm(r.assets, _cm_payload())
    r.sweep()
    assert not r.fleet.sent
    assert r.factors.sent and r.wear.sent
    first = r.tallies()
    assert dict(first[KEYS[0]].withheld_by_reason) == {"input_unlabelled_cm": 1}
    assert first[KEYS[0]].withheld_total == 1
    assert first[KEYS[1]].withheld_total == 0 and first[KEYS[2]].withheld_total == 0
    # The asset's next maintenance status record carries a label.
    _apply_cm(r.assets, _cm_payload(label=_cm_label(_dims())))
    r.sweep()
    [(_key, raw)] = r.fleet.sent
    row = fs_pb.RegionFleetSummary()
    row.ParseFromString(raw)
    assert row.asset_count == 1
    second = r.tallies()
    assert dict(second[KEYS[0]].withheld_by_reason) == {}
    assert second[KEYS[0]].withheld_total == 0
