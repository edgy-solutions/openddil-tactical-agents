"""The aggregator writes one withheld tally per rollup per sweep (label mode).

The tally holds the contributors a rollup left out of every class row, as
counts by reason and nothing else. Offline, in the style of
test_rollup_row_not_sent.py: fake topics record (key, value).

Reasons the aggregator itself can produce, and how test 9 reaches them:
input_unlabelled_<input> for logistics, sustainment, claim and cm,
earlier_entry_<input> for each input, no_input, other_policy and
label_body_not_admissible. Every one of them is reached from a record here;
none is left out.

Run with: pytest regional/tests/test_withheld_tally.py -v
"""
from __future__ import annotations

import asyncio
import json
import logging

import pytest
from faust.exceptions import ProducerSendError

tally_pb = pytest.importorskip("openddil.regional.v1.region_withheld_tally_pb2")

from openddil.regional.v1 import region_fleet_summary_pb2 as fs_pb  # noqa: E402

import aggregator_app as agg  # noqa: E402
from openddil_labels.lk2 import compile_label  # noqa: E402
from tests._slots import INPUTS, fill_slots  # noqa: E402
from tests.test_outputs_by_input_label import _asset, _put  # noqa: E402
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


# 9
def test_every_reason_the_aggregator_produces_is_a_plain_name():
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
