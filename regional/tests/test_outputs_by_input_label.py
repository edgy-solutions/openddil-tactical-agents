"""Each rollup output classes an asset by the labels of the inputs it reads.

fleet reads the operational claim alone for an asset with a terminal status,
and logistics plus CM otherwise; factors read logistics; wear reads
sustainment. Offline, in the style of test_region_label_classes.py.

Run with: pytest regional/tests/test_outputs_by_input_label.py -v
"""
from __future__ import annotations

import base64
import json
import logging

from openddil.regional.v1 import region_fleet_summary_pb2 as fs_pb
from openddil.regional.v1 import region_top_factors_pb2 as tf_pb
from openddil.telemetry.v1 import telemetry_pb2 as tpb

import aggregator_app as agg
from tests._slots import fill_slots
from tests.test_region_label_classes import (
    POLICY_A, POLICY_B, REGION, _dims, _policy, _run, _Rig,
    _label_mode_off_after,  # noqa: F401  (autouse fixture: label mode off after)
)


def _body(dims, policy_id=POLICY_A):
    return {"policy": policy_id, "v": 2, "dims": dims}


def _slot(dims, policy_id=POLICY_A, key="lk2:input"):
    return {"key": key, "body": json.dumps(_body(dims, policy_id)),
            "nation": "", "release": []}


def _put(state, name, dims, **kw):
    slots = dict(state.labels or {})
    slots[name] = _slot(dims, **kw)
    state.labels = slots
    return state


def _asset(**fields):
    return agg.AssetState(**fields)


def _fleet_rows(rig):
    """{release tuple: asset_count} over the fleet rows of the last sweep."""
    out = {}
    for m in rig.fleet_msgs().values():
        out[tuple(m.provenance.releasable_to)] = (
            out.get(tuple(m.provenance.releasable_to), 0) + m.asset_count)
    return out


def _factor_releases(rig):
    out = []
    for _k, raw in rig.factors.sent:
        m = tf_pb.RegionTopFactors()
        m.ParseFromString(raw)
        out.append(tuple(m.provenance.releasable_to))
    return out


def _wear_releases(rig):
    from openddil.regional.v1 import region_wear_trends_pb2 as wt_pb
    out = []
    for _k, raw in rig.wear.sent:
        m = wt_pb.RegionWearTrends()
        m.ParseFromString(raw)
        out.append(tuple(m.provenance.releasable_to))
    return out


def _cm_payload(asset_id="a1", **extra):
    payload = {"asset_id": asset_id, "overall_status": 1, "lifecycle": 1,
               "edge_id": "edge-01"}
    payload.update(extra)
    return payload


def _cm_label(dims, policy_id=POLICY_A, key="lk2:cm"):
    raw = json.dumps(_body(dims, policy_id)).encode()
    return {"policy": policy_id, "v": 1, "key": key,
            "body": base64.b64encode(raw).decode()}


def _apply_cm(table, payload):
    _run(agg._apply_cm_state(payload, table))


def _prov(dims, key="lk2:p"):
    prov = tpb.Provenance()
    prov.label.key = key
    prov.label.body = json.dumps(_body(dims)).encode()
    return prov


# 1
def test_cm_label_narrower_than_logistics_gives_the_narrower_fleet_class():
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    st = _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")])
    _put(st, "logistics", _dims(release=["BDR", "CRD"]))
    _put(st, "cm", _dims(release=["BDR"]))
    r.assets["a1"] = st
    r.sweep()
    assert _fleet_rows(r) == {("ATL", "BDR"): 1}
    assert _factor_releases(r) == [("ATL", "BDR", "CRD")]


# 2
def test_asset_seen_only_through_cm_forms_a_fleet_class():
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    r.assets["a1"] = _put(_asset(cm_overall_status=1), "cm",
                          _dims(release=["CRD"]))
    r.sweep()
    assert _fleet_rows(r) == {("ATL", "CRD"): 1}
    assert not r.factors.sent and not r.wear.sent


# 3
def test_terminal_claim_uses_the_claim_label_alone_for_fleet():
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    st = _asset(operational_status="destroyed", logistics_severity=1)
    _put(st, "claim", _dims(release=["BDR"]))
    _put(st, "logistics", _dims(release=["CRD"]))
    _put(st, "cm", _dims(nation="BDR"))
    r.assets["a1"] = st
    r.sweep()
    (m,) = r.fleet_msgs().values()
    assert tuple(m.provenance.releasable_to) == ("ATL", "BDR")
    assert m.destroyed == 1 and m.asset_count == 1


# 4
def test_wear_goes_out_under_sustainment_label_and_factors_under_logistics():
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    st = _asset(logistics_severity=2, logistics_factors=[("F1", "HIGH")],
                sustainment_wear={"c": {"unit": "h", "rul": 5.0}})
    _put(st, "logistics", _dims(release=["BDR"]))
    _put(st, "sustainment", _dims(release=["CRD"]))
    r.assets["a1"] = st
    r.sweep()
    assert _factor_releases(r) == [("ATL", "BDR")]
    assert _wear_releases(r) == [("ATL", "CRD")]
    assert _fleet_rows(r) == {("ATL", "BDR"): 1}


# 5
def test_alternating_inputs_do_not_move_the_asset_between_fleet_classes():
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    st = _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")])
    r.assets["a1"] = st
    classes = []

    def sweep():
        r.assets["a1"] = st
        r.sweep()
        msgs = r.fleet_msgs()
        assert all(m.asset_count == 1 for m in msgs.values())
        classes.append(set(msgs))

    agg._carry_labels(st, "logistics", _prov(_dims(release=["BDR"]), "lk2:a"))
    sweep()
    st.sustainment_wear = {"c": {"unit": "h", "rul": 5.0}}
    agg._carry_labels(st, "sustainment", _prov(_dims(release=["CRD"]), "lk2:b"))
    sweep()
    agg._carry_labels(st, "logistics", _prov(_dims(release=["BDR"]), "lk2:a"))
    sweep()
    assert classes[0] == classes[1] == classes[2] and len(classes[0]) == 1
    assert set(r.emitted) >= {"fleet|" + k.split("|", 1)[1] for k in classes[0]}


# 6
def test_cm_without_a_label_withholds_fleet_but_factors_still_go_out():
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    r = _Rig()
    st = _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")])
    r.assets["a1"] = _put(st, "logistics", _dims())
    _apply_cm(r.assets, _cm_payload())
    snapshot = list(r.assets.items())
    _classes, tally = agg._partition_by_label(snapshot, pol, "fleet")
    assert tally == {"input_unlabelled_cm": 1}
    r.sweep()
    assert not r.fleet.sent
    assert _factor_releases(r) == [("ATL",)]


# 7
def test_logistics_and_cm_with_different_authors_are_withheld_from_fleet():
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    r = _Rig()
    st = _asset(logistics_severity=1, cm_overall_status=1)
    _put(st, "logistics", _dims(nation="ATL"))
    _put(st, "cm", _dims(nation="BDR"))
    r.assets["a1"] = st
    _classes, tally = agg._partition_by_label(list(r.assets.items()), pol, "fleet")
    assert tally == {"dimension_missing": 1}
    r.sweep()
    assert not r.fleet.sent


# 8
def test_entry_with_old_single_fields_is_withheld_until_its_input_sends_again():
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    r = _Rig()
    old = _asset(logistics_severity=2, logistics_factors=[("F1", "HIGH")],
                 label_key="lk2:old",
                 label_body=json.dumps(_body(_dims())))
    r.assets["a1"] = old
    snapshot = list(r.assets.items())
    for output in ("fleet", "factors"):
        classes, tally = agg._partition_by_label(snapshot, pol, output)
        assert classes == {} and tally == {"earlier_entry_logistics": 1}
    r.sweep()
    assert not (r.fleet.sent or r.factors.sent or r.wear.sent)
    agg._carry_labels(old, "logistics", _prov(_dims()))
    r.assets["a1"] = old
    r.sweep()
    assert _fleet_rows(r) == {("ATL",): 1}
    assert _factor_releases(r) == [("ATL",)]


# 9
def test_nation_mode_cm_pair_narrows_the_fleet_class_top_level_or_provenance():
    results = []
    for shape in ("top", "provenance"):
        r = _Rig()
        st = _asset(logistics_severity=1)
        fill_slots(st, only=["logistics"], nation="ATL", release=["BDR", "CRD"])
        r.assets["a1"] = st
        pair = {"originator_nation": "ATL", "releasable_to": ["BDR"]}
        payload = (_cm_payload(**pair) if shape == "top"
                   else _cm_payload(provenance=pair))
        _apply_cm(r.assets, payload)
        r.sweep()
        results.append(set(r.fleet_msgs()))
        assert r.assets["a1"].labels["cm"]["nation"] == "ATL"
        assert r.assets["a1"].labels["cm"]["release"] == ["BDR"]
    assert results[0] == results[1] == {REGION + "|ATL,BDR"}


# 10
def test_cm_label_is_decoded_and_bad_labels_withhold_the_asset_from_fleet():
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    class T(dict):
        def __missing__(self, k):
            return agg.AssetState()

    table = T()
    label = _cm_label(_dims(release=["BDR"]))
    _apply_cm(table, _cm_payload(label=label))
    slot = table["a1"].labels["cm"]
    assert slot["key"] == "lk2:cm"
    assert slot["body"] == json.dumps(_body(_dims(release=["BDR"])))

    bad = {
        "not_base64": {**label, "body": "***not base64***"},
        "not_a_dict": "lk2:cm",
        "refused": {**label, "key": "refused:no_label"},
    }
    for name, bad_label in bad.items():
        t = T()
        t["a1"] = _put(_asset(logistics_severity=1), "logistics", _dims())
        _apply_cm(t, _cm_payload(label=bad_label))
        s = t["a1"].labels["cm"]
        assert s["body"] == "", name
        assert s["key"] in ("", "refused:no_label"), name
        _classes, tally = agg._partition_by_label(list(t.items()), pol, "fleet")
        assert tally == {"input_unlabelled_cm": 1}, name


# 11
def test_fleet_counts_plus_tally_equal_the_snapshot_size():
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    r = _Rig()
    ok = _dims()
    r.assets["classed1"] = _put(_asset(logistics_severity=1), "logistics", ok)
    r.assets["classed2"] = _put(_put(_asset(logistics_severity=2), "logistics", ok),
                                "cm", ok)
    r.assets["claimed"] = _put(_asset(operational_status="removed"), "claim", ok)
    r.assets["unlabelled"] = fill_slots(_asset(logistics_severity=1),
                                        only=["logistics"])
    r.assets["other_policy"] = _put(_asset(logistics_severity=1), "logistics",
                                    ok, policy_id=POLICY_B)
    r.assets["split_authors"] = _put(_put(_asset(logistics_severity=1),
                                          "logistics", _dims(nation="ATL")),
                                     "cm", _dims(nation="BDR"))
    r.assets["no_input"] = _asset()
    snapshot = list(r.assets.items())
    _classes, tally = agg._partition_by_label(snapshot, pol, "fleet")
    assert tally == {"input_unlabelled_logistics": 1, "other_policy": 1,
                     "dimension_missing": 1, "no_input": 1}
    r.sweep()
    rows = sum(m.asset_count for m in r.fleet_msgs().values())
    assert rows == 3
    assert rows + sum(tally.values()) == len(snapshot)


# 12
def test_tally_log_line_names_the_output_and_holds_no_asset_id(caplog):
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    r.assets["SECRET-ID-1"] = fill_slots(
        _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")]),
        only=["logistics"])
    r.assets["SECRET-ID-2"] = _asset()
    with caplog.at_level(logging.INFO, logger="faust_regional.aggregator"):
        r.sweep()
    lines = [m for m in caplog.messages if "withheld" in m]
    assert lines == [
        f"aggregator({REGION}): fleet withheld 2 "
        "(input_unlabelled_logistics=1, no_input=1)",
        f"aggregator({REGION}): factors withheld 1 (input_unlabelled_logistics=1)",
    ]
    assert all("SECRET-ID" not in m for m in caplog.messages)


# 13
def test_nation_mode_cm_record_without_a_pair_is_withheld_and_counted():
    assert agg._LABEL_POLICY is None
    r = _Rig()
    paired = _asset(logistics_severity=1, logistics_factors=["f1"])
    fill_slots(paired, only=["logistics"], nation="ATL", release=["BDR"])
    r.assets["paired"] = paired
    _apply_cm(r.assets, _cm_payload(asset_id="paired"))
    assert r.assets["paired"].labels["cm"]["nation"] == ""
    assert r.assets["paired"].labels["cm"]["release"] == []
    # An asset with no pair on any input stays in the class released to
    # nobody, counted there, as before.
    bare = _asset(logistics_severity=1)
    fill_slots(bare, only=["logistics"])
    r.assets["bare"] = bare
    _apply_cm(r.assets, _cm_payload(asset_id="bare"))

    snapshot = list(r.assets.items())
    classes, tally = agg._partition_by_audience(snapshot, "fleet")
    assert tally == {"input_no_nation_cm": 1}
    assert {k: [a for a, _s in v] for k, v in classes.items()} == {"": ["bare"]}
    r.sweep()
    assert _fleet_rows(r) == {(): 1}
    rows = sum(m.asset_count for m in r.fleet_msgs().values())
    assert rows + sum(tally.values()) == len(snapshot)
    # Factors read logistics alone and still go out under its pair.
    assert ("ATL", "BDR") in _factor_releases(r)

    # A maintenance record with a pair clears the count.
    _apply_cm(r.assets, _cm_payload(asset_id="paired", originator_nation="ATL",
                                    releasable_to=["BDR"]))
    _classes, tally = agg._partition_by_audience(list(r.assets.items()),
                                                 "fleet")
    assert tally == {}


# 14
def test_nation_mode_logistics_record_without_a_pair_is_withheld_and_counted():
    assert agg._LABEL_POLICY is None
    r = _Rig()
    unpaired = _asset(logistics_severity=1, logistics_factors=["f1"])
    fill_slots(unpaired, only=["logistics"])
    r.assets["unpaired"] = unpaired
    _apply_cm(r.assets, _cm_payload(asset_id="unpaired",
                                    originator_nation="ATL"))
    assert r.assets["unpaired"].labels["cm"]["nation"] == "ATL"
    # An asset with no pair on either input stays in the class released to
    # nobody, uncounted.
    bare = _asset(logistics_severity=1)
    fill_slots(bare, only=["logistics"])
    r.assets["bare"] = bare
    _apply_cm(r.assets, _cm_payload(asset_id="bare"))

    snapshot = list(r.assets.items())
    classes, tally = agg._partition_by_audience(snapshot, "fleet")
    assert tally == {"input_no_nation_logistics": 1}
    assert {k: [a for a, _s in v] for k, v in classes.items()} == {"": ["bare"]}
    r.sweep()
    assert _fleet_rows(r) == {(): 1}
    rows = sum(m.asset_count for m in r.fleet_msgs().values())
    assert rows + sum(tally.values()) == len(snapshot)


# 15
def test_nation_mode_factors_do_not_count_a_logistics_record_without_a_pair():
    r = _Rig()
    st = _asset(logistics_severity=1, logistics_factors=["f1"])
    fill_slots(st, only=["logistics"])
    r.assets["a1"] = st
    _apply_cm(r.assets, _cm_payload(asset_id="a1", originator_nation="ATL"))
    classes, tally = agg._partition_by_audience(list(r.assets.items()),
                                                "factors")
    assert tally == {}
    assert {k: [a for a, _s in v] for k, v in classes.items()} == {"": ["a1"]}


# 16
def test_nation_mode_logistics_record_with_a_pair_clears_the_count():
    r = _Rig()
    st = _asset(logistics_severity=1, logistics_factors=["f1"])
    fill_slots(st, only=["logistics"])
    r.assets["a1"] = st
    _apply_cm(r.assets, _cm_payload(asset_id="a1", originator_nation="ATL"))
    _classes, tally = agg._partition_by_audience(list(r.assets.items()),
                                                 "fleet")
    assert tally == {"input_no_nation_logistics": 1}

    # A later logistics record carries a pair: the slot is rewritten whole.
    fill_slots(r.assets["a1"], only=["logistics"], nation="ATL")
    classes, tally = agg._partition_by_audience(list(r.assets.items()),
                                                "fleet")
    assert tally == {}
    assert {k: [a for a, _s in v] for k, v in classes.items()} == {"ATL": ["a1"]}
