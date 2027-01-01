"""Regional rollups classed by full label (ADR-0055 section 3a), label mode.

Label mode is on only when a label policy is held (`agg._LABEL_POLICY`,
set at app creation from OPENDDIL_LABEL_POLICY_SET / _FILE). Offline, in the
style of test_retire_partials.py: fake topics record sends, a dict stands in
for the emitted Table.

Run with: pytest regional/tests/test_region_label_classes.py -v
"""
from __future__ import annotations

import asyncio
import json
import logging

import pytest

from openddil.regional.v1 import region_fleet_summary_pb2 as fs_pb
from openddil.regional.v1 import region_top_factors_pb2 as tf_pb
from openddil.regional.v1 import region_wear_trends_pb2 as wt_pb

import aggregator_app as agg
from openddil_labels.lk2 import compile_label
from openddil_labels.rollup import admits_class, class_key
from tests._slots import fill_slots

REGION = "region-east"
POLICY_A = "urn:oid:1.3.6.1.4.1.32473.2"
POLICY_B = "urn:oid:1.3.6.1.4.1.32473.3"


def _policy(policy_id):
    return agg.policy_from_data({"policy": {
        "id": policy_id,
        "policy_identifier": "region label test",
        "exports_4774": False,
        "review_period": None,
        "supersedes": None,
        "declared_by": "nation-steward",
        "declared_at": "2026-12-02T04:10:00Z",
        "reason": "test policy",
        "dimensions": [
            {"name": "nation", "type": "permissive", "author": True,
             "vocabulary": ["ATL", "BDR", "CRD"], "owner": "nation-steward",
             "widen_roles": []},
            {"name": "data_rights_holder", "type": "restrictive", "author": False,
             "vocabulary": ["H1", "H2"], "owner": "rights-steward",
             "widen_roles": ["supervisor"]},
        ],
    }})


@pytest.fixture(autouse=True)
def _label_mode_off_after():
    yield
    agg._LABEL_POLICY = None


class _Topic:
    def __init__(self):
        self.sent = []

    async def send(self, key, value):
        self.sent.append((key, value))


class _Table(dict):
    def __missing__(self, key):
        return agg.AssetState()


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _dims(nation="ATL", release=(), holder=()):
    return {"nation": {"author": nation, "release": list(release)},
            "data_rights_holder": list(holder)}


def _labelled(policy_id=POLICY_A, dims=None, key="lk2:contributor"):
    body = {"policy": policy_id, "v": 2, "dims": dims or _dims()}
    return fill_slots(agg.AssetState(), key=key, body=json.dumps(body))


class _Rig:
    def __init__(self):
        self.assets = _Table()
        self.emitted = {}
        self.fleet, self.factors, self.wear = _Topic(), _Topic(), _Topic()

    def sweep(self):
        for t in (self.fleet, self.factors, self.wear):
            t.sent.clear()
        _run(agg._emit_rollups(
            region_id=REGION, assets_latest=self.assets, emitted=self.emitted,
            out_fleet_summary=self.fleet, out_top_factors=self.factors,
            out_wear_trends=self.wear,
            out_withheld_tally=_Topic()))

    def fleet_msgs(self):
        out = {}
        for k, v in self.fleet.sent:
            m = fs_pb.RegionFleetSummary()
            m.ParseFromString(v)
            out[k] = m
        return out


def _class_part(kafka_key):
    return kafka_key.split("|", 1)[1]


def test_label_mode_off_keeps_nation_classes():
    assert agg._LABEL_POLICY is None
    r = _Rig()
    r.assets["a1"] = fill_slots(agg.AssetState(), release=["ATL"])
    r.assets["a2"] = fill_slots(agg.AssetState())
    r.sweep()
    assert set(r.fleet_msgs()) == {REGION + "|", REGION + "|ATL"}
    assert set(r.emitted) == {"fleet|", "fleet|ATL"}
    assert all(v is True for v in r.emitted.values())
    for m in r.fleet_msgs().values():
        assert not m.provenance.HasField("label")


def test_two_atl_assets_one_with_h1_give_two_keyed_classes():
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    r = _Rig()
    r.assets["1001"] = _labelled(dims=_dims())
    r.assets["1010"] = _labelled(dims=_dims(holder=["H1"]))
    r.sweep()
    msgs = r.fleet_msgs()
    assert len(msgs) == 2
    keys = {_class_part(k) for k in msgs}
    assert len(keys) == 2 and all(k.startswith("lk2:") for k in keys)
    for kafka_key, m in msgs.items():
        assert m.asset_count == 1
        lab = m.provenance.label
        assert lab.key == _class_part(kafka_key)
        assert lab.policy == POLICY_A and lab.v == 2
        assert m.provenance.label_declared_under == POLICY_A
        body = json.loads(lab.body)
        assert lab.body.decode() == json.dumps(body, sort_keys=True, separators=(",", ":"))
        again = class_key(body["dims"], pol.declaration)
        assert again[0] == lab.key and again[1] == body
        assert list(m.provenance.releasable_to) == ["ATL"]
        assert m.provenance.originator_nation == ""
    # emitted remembers each class's body.
    assert all(isinstance(v, dict) and v["key"] and v["body"] for v in r.emitted.values())


def test_admits_class_reads_the_row_the_way_the_gateway_will():
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    r = _Rig()
    r.assets["1001"] = _labelled(dims=_dims())
    r.assets["1010"] = _labelled(dims=_dims(holder=["H1"]))
    r.sweep()
    by_holder = {}
    for m in r.fleet_msgs().values():
        body = json.loads(m.provenance.label.body)
        by_holder[tuple(body["dims"]["data_rights_holder"])] = body["dims"]
    with_h1 = {"nation": ["ATL"], "data_rights_holder": ["H1"]}
    without = {"nation": ["ATL"], "data_rights_holder": []}
    h1_class, plain_class = by_holder[("H1",)], by_holder[()]
    assert admits_class(with_h1, h1_class, pol.declaration)
    assert admits_class(with_h1, plain_class, pol.declaration)
    assert not admits_class(without, h1_class, pol.declaration)
    assert admits_class(without, plain_class, pol.declaration)


def test_unlabelled_refused_and_other_policy_form_no_class(caplog):
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    r.assets["SECRET-ID-1"] = fill_slots(agg.AssetState())  # unlabelled
    r.assets["SECRET-ID-2"] = fill_slots(agg.AssetState(), key="refused:no_label")
    r.assets["SECRET-ID-3"] = _labelled(policy_id=POLICY_B)
    r.assets["SECRET-ID-4"] = fill_slots(agg.AssetState(), key="lk2:x", body="{not json")
    with caplog.at_level(logging.INFO, logger="faust_regional.aggregator"):
        r.sweep()
    assert not r.fleet.sent and not r.emitted
    lines = [m for m in caplog.messages if "fleet withheld" in m]
    assert lines == [f"aggregator({REGION}): fleet withheld 4 "
                     "(input_unlabelled_logistics=3, other_policy=1)"]
    assert all("SECRET-ID" not in m for m in caplog.messages)


def test_withheld_contributor_is_not_in_a_class_row():
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    r.assets["a1"] = _labelled()
    r.assets["a2"] = fill_slots(agg.AssetState())
    r.sweep()
    (m,) = r.fleet_msgs().values()
    assert m.asset_count == 1


def test_policy_change_retires_old_keys_with_their_old_labels():
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    r.assets["a1"] = _labelled(POLICY_A, _dims(), key="lk2:a1")
    r.sweep()
    (old_key,) = {_class_part(k) for k in r.fleet_msgs()}
    # Policy B activates; the contributor's record is restamped under it.
    agg._LABEL_POLICY = _policy(POLICY_B)
    r.assets["a1"] = _labelled(POLICY_B, _dims(), key="lk2:a1b")
    r.sweep()
    msgs = r.fleet_msgs()
    assert len(msgs) == 2
    old = msgs[REGION + "|" + old_key]
    assert old.asset_count == 0
    assert old.provenance.label.policy == POLICY_A
    assert old.provenance.label.key == old_key
    assert old.provenance.label_declared_under == POLICY_A
    new = [m for k, m in msgs.items() if _class_part(k) != old_key]
    assert len(new) == 1 and new[0].asset_count == 1
    assert new[0].provenance.label.policy == POLICY_B
    # No row in the sweep carries policy A's label except the zero retirement.
    assert [m for m in msgs.values()
            if m.provenance.label.policy == POLICY_A and m.asset_count] == []
    assert "fleet|" + old_key not in r.emitted
    r.sweep()
    assert set(r.fleet_msgs()) == {k for k in msgs if _class_part(k) != old_key}


def test_mode_switch_retires_nation_keys_the_nation_way():
    r = _Rig()
    r.assets["a1"] = fill_slots(agg.AssetState(), release=["ATL"])
    r.sweep()
    assert r.emitted == {"fleet|ATL": True}
    agg._LABEL_POLICY = _policy(POLICY_A)
    r.assets["a1"] = _labelled()
    r.sweep()
    msgs = r.fleet_msgs()
    retired = msgs[REGION + "|ATL"]
    assert retired.asset_count == 0
    assert list(retired.provenance.releasable_to) == ["ATL"]
    assert not retired.provenance.HasField("label")
    assert retired.provenance.label_declared_under == ""
    assert "fleet|ATL" not in r.emitted
    (new_key,) = [k for k in msgs if k != REGION + "|ATL"]
    assert _class_part(new_key).startswith("lk2:")
    assert msgs[new_key].asset_count == 1


def test_no_class_row_carries_originator_nation():
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    r.assets["a1"] = _labelled(dims=_dims(release=["BDR"]))
    r.assets["a2"] = _labelled(dims=_dims(holder=["H2"]))
    r.assets["a1"].logistics_factors = [("F1", "HIGH")]
    r.assets["a1"].sustainment_wear = {"c": {"unit": "h", "rul": 5.0}}
    r.sweep()
    sent = r.fleet.sent + r.factors.sent + r.wear.sent
    assert r.factors.sent and r.wear.sent
    for (_k, raw), cls in ((s, c) for s, c in zip(
            sent, [fs_pb.RegionFleetSummary] * len(r.fleet.sent)
            + [tf_pb.RegionTopFactors] * len(r.factors.sent)
            + [wt_pb.RegionWearTrends] * len(r.wear.sent))):
        m = cls()
        m.ParseFromString(raw)
        assert m.provenance.originator_nation == ""
        assert m.provenance.label.key.startswith("lk2:")
    # The release list of a rollup class is the sorted nation release.
    rels = {tuple(m.provenance.releasable_to) for m in r.fleet_msgs().values()}
    assert rels == {("ATL", "BDR"), ("ATL",)}


def test_carry_labels_copies_provenance_label():
    from openddil.telemetry.v1 import telemetry_pb2 as tpb
    prov = tpb.Provenance()
    prov.label.key = "lk2:abc"
    prov.label.body = b'{"policy":"p","v":2,"dims":{}}'
    st = agg.AssetState()
    agg._carry_labels(st, "logistics", prov)
    assert st.labels["logistics"] == {
        "key": "lk2:abc", "body": '{"policy":"p","v":2,"dims":{}}',
        "nation": "", "release": []}
    # The slot holds the latest record of its input: a record with no label
    # leaves an empty value there, and other inputs' slots are not touched.
    agg._carry_labels(st, "sustainment", prov)
    agg._carry_labels(st, "logistics", tpb.Provenance())
    assert st.labels["logistics"]["key"] == ""
    assert st.labels["sustainment"]["key"] == "lk2:abc"


def test_lk2_body_as_stamped_forms_a_class():
    """The body the stamp really writes holds nation.author as a one-item
    list; label_from_body turns it into the string the admission form needs."""
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    key, body = compile_label(_dims(holder=["H1"]), pol.declaration, life=None)
    assert body["dims"]["nation"]["author"] == ["ATL"]
    st = fill_slots(agg.AssetState(), key=key, body=json.dumps(body))
    classes, withheld = agg._partition_by_label([("a1", st)], pol, "fleet")
    assert withheld == {} and len(classes) == 1
    (ckey, (cbody, members)), = classes.items()
    assert ckey.startswith("lk2:") and [a for a, _ in members] == ["a1"]
    # And the sweep emits it.
    r = _Rig()
    r.assets["a1"] = st
    r.sweep()
    (m,) = r.fleet_msgs().values()
    assert m.asset_count == 1 and m.provenance.label.key == ckey


def test_two_author_body_is_withheld_not_admissible(caplog):
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    key, body = compile_label(
        {"nation": {"author": ["ATL", "BDR"], "release": []},
         "data_rights_holder": []}, pol.declaration, life=None)
    assert body["dims"]["nation"]["author"] == ["ATL", "BDR"]
    r = _Rig()
    r.assets["a1"] = fill_slots(agg.AssetState(), key=key, body=json.dumps(body))
    r.assets["a2"] = fill_slots(agg.AssetState())
    with caplog.at_level(logging.INFO, logger="faust_regional.aggregator"):
        r.sweep()
    assert not r.fleet.sent
    assert [m for m in caplog.messages if "fleet withheld" in m] == [
        f"aggregator({REGION}): fleet withheld 2 "
        "(input_unlabelled_logistics=1, label_body_not_admissible=1)"]


def test_env_policy_loading(tmp_path):
    doc = tmp_path / "p.json"
    doc.write_text(json.dumps({"policy": {
        "id": POLICY_A, "policy_identifier": "t", "exports_4774": False,
        "review_period": None, "supersedes": None, "declared_by": "s",
        "declared_at": "2026-12-02T04:10:00Z", "reason": "t",
        "dimensions": [{"name": "nation", "type": "permissive", "author": True,
                        "vocabulary": ["ATL"], "owner": "s", "widen_roles": []}]}}))
    idx = tmp_path / "set.json"
    idx.write_text(json.dumps({"policy_set": {
        "active": "p.json", "no_body": "p.json", "files": ["p.json"]}}))
    assert agg.load_label_policy_from_env({}) is None
    assert agg.load_label_policy_from_env(
        {"OPENDDIL_LABEL_POLICY_FILE": str(doc)}).policy_id == POLICY_A
    assert agg.load_label_policy_from_env(
        {"OPENDDIL_LABEL_POLICY_SET": str(idx)}).policy_id == POLICY_A
    with pytest.raises(agg.LabelPolicyError):
        agg.load_label_policy_from_env({"OPENDDIL_LABEL_POLICY_SET": str(idx),
                                        "OPENDDIL_LABEL_POLICY_FILE": str(doc)})
    with pytest.raises(agg.LabelPolicyError) as e:
        agg.load_label_policy_from_env({"OPENDDIL_LABEL_POLICY_FILE": str(tmp_path / "no")})
    assert "file_unreadable" in str(e.value)


# --- top factors: a label class row carries every factor's count --------------------------------

def _factor_rows(rig):
    out = {}
    for k, v in rig.factors.sent:
        m = tf_pb.RegionTopFactors()
        m.ParseFromString(v)
        out[k] = {f.factor_id: f.count for f in m.factors}
    return out


def test_label_class_row_is_not_cut_to_top_n(monkeypatch):
    """Twelve factors in one class, with N set to 10 here: all twelve are in the row."""
    monkeypatch.setattr(agg, "_TOP_FACTORS_N", 10)
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    r.assets["a1"] = _labelled()
    r.assets["a1"].logistics_factors = [(f"F{i:02d}", "HIGH") for i in range(12)]
    r.sweep()
    (row,) = _factor_rows(r).values()
    assert row == {f"F{i:02d}": 1 for i in range(12)}


def test_factor_below_n_in_every_class_leads_when_rows_are_added(monkeypatch):
    """X ranks 11th in each of two classes and first in the region. Adding the two rows must show it."""
    monkeypatch.setattr(agg, "_TOP_FACTORS_N", 10)
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    for cls, dims in (("p", _dims()), ("q", _dims(holder=["H1"]))):
        # Ten factors of this class alone, each on three assets; X on two assets.
        for n in range(3):
            st = _labelled(dims=dims)
            st.logistics_factors = [(f"{cls}{i}", "HIGH") for i in range(10)]
            if n < 2:
                st.logistics_factors.append(("X", "HIGH"))
            r.assets[f"{cls}-{n}"] = st
    r.sweep()
    rows = _factor_rows(r)
    assert len(rows) == 2
    added = {}
    for row in rows.values():
        for factor, count in row.items():
            added[factor] = added.get(factor, 0) + count
    assert added["X"] == 4
    assert max(added.values()) == 4 and [f for f, c in added.items() if c == 4] == ["X"]


def test_nation_mode_keeps_its_top_n_cut(monkeypatch):
    monkeypatch.setattr(agg, "_TOP_FACTORS_N", 10)
    r = _Rig()
    st = fill_slots(agg.AssetState(), nation="ATL", release=["ATL"])
    st.logistics_factors = [(f"F{i:02d}", "HIGH") for i in range(12)]
    r.assets["a1"] = st
    r.sweep()
    (row,) = _factor_rows(r).values()
    assert len(row) == 10

