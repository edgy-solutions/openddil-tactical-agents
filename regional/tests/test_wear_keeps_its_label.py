"""Wear goes out only under the label of the record it arrived under, and an
entry written before per-input labels is withheld under its own word.

Pure unit tests: records are applied through the aggregator's own handlers
with a fake table. Run with: pytest tests/test_wear_keeps_its_label.py -v
"""
from __future__ import annotations

import logging
import re
from types import SimpleNamespace

import aggregator_app as agg
from tests.test_outputs_by_input_label import (
    _asset, _dims, _prov, _put, _wear_releases, _fleet_rows, _factor_releases,
)
from tests.test_region_label_classes import (
    POLICY_A, REGION, _policy, _run, _Rig,
    _label_mode_off_after,  # noqa: F401  (autouse fixture: label mode off after)
)
from openddil.regional.v1 import region_wear_trends_pb2 as wt_pb

WORD = re.compile(r"^[a-z0-9_]+$")
LOGGER = "faust_regional.aggregator"


def _reset():
    agg._WEAR_DROPPED = {"records": 0, "components": 0}
    agg._EARLIER_ENTRY_LOGGED = {}


def _sustainment(table, asset_id, components, provenance):
    comps = {cid: SimpleNamespace(remaining_useful_life=SimpleNamespace(
        value=value, unit=unit)) for cid, (value, unit) in components.items()}
    env = SimpleNamespace(
        asset_id=asset_id, source_edge_id="edge-01",
        derived_sustainment=SimpleNamespace(
            asset=SimpleNamespace(asset_id=asset_id),
            sustainment=SimpleNamespace(wear=SimpleNamespace(components=comps)),
            provenance=provenance))
    _run(agg._apply_derived_sustainment(env, table))


def _wear_text(rig):
    return [raw for _k, raw in rig.wear.sent]


def _holds(rig, component):
    return any(component.encode() in raw for raw in _wear_text(rig))


def _nation_prov(nation, release):
    prov = _prov(_dims())
    prov.ClearField("label")
    prov.originator_nation = nation
    prov.releasable_to.extend(release)
    return prov


def test_label_mode_wear_under_an_earlier_label_is_dropped():
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    _sustainment(r.assets, "a1", {"c1": (5.0, "h")}, _prov(_dims(), "lk2:one"))
    _sustainment(r.assets, "a1", {"c2": (6.0, "h")},
                 _prov(_dims(release=["BDR"]), "lk2:two"))
    r.sweep()
    assert _wear_releases(r) == [("ATL", "BDR")]
    assert _holds(r, "c2") and not _holds(r, "c1")
    assert set(r.assets["a1"].sustainment_wear) == {"c2"}
    assert agg._WEAR_DROPPED == {"records": 1, "components": 1}


def test_nation_mode_wear_under_an_earlier_pair_is_dropped():
    _reset()
    agg._LABEL_POLICY = None
    r = _Rig()
    _sustainment(r.assets, "a1", {"c1": (5.0, "h")}, _nation_prov("ATL", []))
    _sustainment(r.assets, "a1", {"c2": (6.0, "h")},
                 _nation_prov("ATL", ["BDR"]))
    r.sweep()
    assert _wear_releases(r) == [("ATL", "BDR")]
    assert _holds(r, "c2") and not _holds(r, "c1")
    assert agg._WEAR_DROPPED == {"records": 1, "components": 1}


def test_same_label_twice_keeps_both_components_and_counts_no_drop():
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    _sustainment(r.assets, "a1", {"c1": (5.0, "h")}, _prov(_dims(), "lk2:one"))
    _sustainment(r.assets, "a1", {"c2": (6.0, "h")}, _prov(_dims(), "lk2:one"))
    r.sweep()
    assert len(r.wear.sent) == 1
    assert _holds(r, "c1") and _holds(r, "c2")
    assert agg._WEAR_DROPPED == {"records": 0, "components": 0}


def test_record_without_a_label_after_a_labelled_one_drops_the_wear():
    _reset()
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    r = _Rig()
    _sustainment(r.assets, "a1", {"c1": (5.0, "h")}, _prov(_dims(), "lk2:one"))
    bare = _prov(_dims())
    bare.ClearField("label")
    _sustainment(r.assets, "a1", {"c2": (6.0, "h")}, bare)
    assert set(r.assets["a1"].sustainment_wear) == {"c2"}
    _classes, tally = agg._partition_by_label(list(r.assets.items()), pol, "wear")
    assert tally == {"input_unlabelled_sustainment": 1}
    r.sweep()
    assert not r.wear.sent
    assert agg._WEAR_DROPPED == {"records": 1, "components": 1}


def test_entry_from_the_earlier_code_loses_its_wear_at_the_first_labelled_record():
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    old = _asset(sustainment_wear={"old1": {"unit": "h", "rul": 1.0},
                                   "old2": {"unit": "h", "rul": 2.0}},
                 label_key="lk2:old", originator_nation="ATL")
    r.assets["a1"] = old
    _sustainment(r.assets, "a1", {"c2": (6.0, "h")}, _prov(_dims(), "lk2:one"))
    assert set(r.assets["a1"].sustainment_wear) == {"c2"}
    r.sweep()
    assert _wear_releases(r) == [("ATL",)]
    assert _holds(r, "c2") and not _holds(r, "old1")
    assert agg._WEAR_DROPPED == {"records": 1, "components": 2}


def test_record_of_skipped_components_under_a_new_label_still_drops_the_wear():
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    _sustainment(r.assets, "a1", {"c1": (5.0, "h")}, _prov(_dims(), "lk2:one"))
    _sustainment(r.assets, "a1", {"c9": (0.0, "")},
                 _prov(_dims(release=["BDR"]), "lk2:two"))
    assert r.assets["a1"].sustainment_wear == {}
    assert agg._WEAR_DROPPED == {"records": 1, "components": 1}


# ---- part 2 and 3: an entry written before the slots ----------------------

def _earlier_logistics_entry():
    return _asset(logistics_severity=2, logistics_factors=[("F1", "HIGH")],
                  originator_nation="ATL", releasable_to=["BDR"])


def test_nation_mode_earlier_entry_is_withheld_not_put_in_the_empty_class():
    _reset()
    agg._LABEL_POLICY = None
    r = _Rig()
    st = _earlier_logistics_entry()
    r.assets["a1"] = st
    r.sweep()
    assert not r.fleet.sent and not r.factors.sent
    snap = list(r.assets.items())
    for output in ("fleet", "factors"):
        buckets, withheld = agg._partition_by_audience(snap, output)
        assert buckets == {}, output
        assert withheld == {"earlier_entry_logistics": 1}, output
        assert all(WORD.match(w) for w in withheld)
    agg._carry_labels(st, "logistics", _nation_prov("ATL", ["BDR"]))
    r.assets["a1"] = st
    buckets, withheld = agg._partition_by_audience(list(r.assets.items()), "fleet")
    assert list(buckets) == ["ATL,BDR"] and withheld == {}
    r.sweep()
    assert _fleet_rows(r) == {("ATL", "BDR"): 1}


def _lines(caplog, needle):
    return [m for m in caplog.messages if needle in m]


def test_label_mode_earlier_entry_line_is_written_once_per_change(caplog):
    _reset()
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    r = _Rig()
    st = _earlier_logistics_entry()
    r.assets["a1"] = st
    with caplog.at_level(logging.INFO, logger=LOGGER):
        r.sweep()
        r.sweep()
    early = _lines(caplog, "written before per-input labels")
    assert len(early) == 2
    assert any(" fleet withheld 1 " in m for m in early)
    assert any(" factors withheld 1 " in m for m in early)
    assert not [m for m in _lines(caplog, "withheld")
                if "written before" not in m and "earlier_entry_" in m]
    assert not _lines(caplog, "any more")
    for output in ("fleet", "factors"):
        _c, tally = agg._partition_by_label(list(r.assets.items()), pol, output)
        assert tally == {"earlier_entry_logistics": 1}
    caplog.clear()
    with caplog.at_level(logging.INFO, logger=LOGGER):
        agg._carry_labels(st, "logistics", _prov(_dims()))
        r.assets["a1"] = st
        r.sweep()
        r.sweep()
    assert len(_lines(caplog, "holds no entry written before per-input labels")) == 2
    assert not _lines(caplog, "written before per-input labels (")


def test_nation_mode_earlier_entry_line_is_written_once_per_change(caplog):
    _reset()
    agg._LABEL_POLICY = None
    r = _Rig()
    st = _earlier_logistics_entry()
    r.assets["a1"] = st
    with caplog.at_level(logging.INFO, logger=LOGGER):
        r.sweep()
        r.sweep()
    assert len(_lines(caplog, "written before per-input labels")) == 2
    assert not [m for m in _lines(caplog, "withheld")
                if "written before" not in m and "earlier_entry_" in m]
    caplog.clear()
    with caplog.at_level(logging.INFO, logger=LOGGER):
        agg._carry_labels(st, "logistics", _nation_prov("ATL", ["BDR"]))
        r.assets["a1"] = st
        r.sweep()
        r.sweep()
    assert len(_lines(caplog, "holds no entry written before per-input labels")) == 2


# ---- part 4 ---------------------------------------------------------------

def _fleet_counts(rig):
    return {k: m for k, m in rig.fleet_msgs().items()}


def test_retirement_after_an_input_alternates_label_mode():
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    st = _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")],
                cm_overall_status=1)
    _put(st, "logistics", _dims(release=["BDR", "CRD"]))
    _put(st, "cm", _dims(release=["BDR", "CRD"]))
    r.assets["a1"] = st
    r.sweep()
    (first_key, first), = r.fleet_msgs().items()
    assert first.asset_count == 1
    _put(st, "cm", _dims(release=["BDR"]))
    r.assets["a1"] = st
    r.sweep()
    msgs = r.fleet_msgs()
    assert len(msgs) == 2 and first_key in msgs
    assert msgs[first_key].asset_count == 0
    assert msgs[first_key].provenance.label.body == first.provenance.label.body
    (other,) = [m for k, m in msgs.items() if k != first_key]
    assert other.asset_count == 1


def test_withheld_line_is_written_once_per_output_per_sweep(caplog):
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    st = _asset(logistics_severity=1, logistics_factors=[("F1", "HIGH")],
                sustainment_wear={"c": {"unit": "h", "rul": 5.0}})
    from tests._slots import fill_slots
    fill_slots(st, only=["logistics", "sustainment"])
    r.assets["a1"] = st
    with caplog.at_level(logging.INFO, logger=LOGGER):
        r.sweep()
    for output in ("fleet", "factors", "wear"):
        assert len(_lines(caplog, f" {output} withheld ")) == 1, output
    assert len(_lines(caplog, " withheld ")) == 3


def test_high_water_failure_withholds_the_asset_from_fleet(monkeypatch):
    _reset()
    pol = _policy(POLICY_A)
    agg._LABEL_POLICY = pol
    monkeypatch.setattr(agg, "high_water", lambda *a, **k: None)
    r = _Rig()
    st = _asset(logistics_severity=1, cm_overall_status=1)
    _put(st, "logistics", _dims(release=["BDR"]))
    _put(st, "cm", _dims(release=["BDR"]))
    r.assets["a1"] = st
    classes, tally = agg._partition_by_label(list(r.assets.items()), pol, "fleet")
    assert classes == {} and tally == {"high_water_failed": 1}
    r.sweep()
    assert not r.fleet.sent


def test_a_drop_is_logged_under_its_fixed_word_and_nothing_of_the_asset(caplog):
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    _sustainment(r.assets, "a1", {"c1": (5.0, "h")}, _prov(_dims(), "lk2:one"))
    with caplog.at_level(logging.INFO, logger=LOGGER):
        _sustainment(r.assets, "a1", {"c2": (6.0, "h")},
                     _prov(_dims(release=["BDR"]), "lk2:two"))
    # The whole line: the fixed word and two counts, so no asset id, no
    # component name and no label text can be in it.
    assert _lines(caplog, "wear state dropped") == [
        "aggregator: wear state dropped (sustainment_label_changed): "
        "1 components; 1 drops so far"]
    assert WORD.match(agg._WEAR_DROP_REASON)


# ---- more cases around the drop ------------------------------------------

def _wear_rows(rig):
    """{kafka key: RegionWearTrends} over the wear rows of the last sweep."""
    out = {}
    for k, raw in rig.wear.sent:
        m = wt_pb.RegionWearTrends()
        m.ParseFromString(raw)
        out[k] = m
    return out


def _held(msg):
    """{component id: asset_count} of one wear row."""
    return {c.component_id: c.asset_count for c in msg.components}


def test_same_release_list_in_another_order_is_another_label_and_drops(caplog):
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    _sustainment(r.assets, "a1", {"c1": (5.0, "h")},
                 _prov(_dims(release=["BDR", "CRD"]), "lk2:one"))
    with caplog.at_level(logging.INFO, logger=LOGGER):
        # The label is compared as written, so this drops although the
        # audience is the same.
        _sustainment(r.assets, "a1", {"c2": (6.0, "h")},
                     _prov(_dims(release=["CRD", "BDR"]), "lk2:one"))
    assert agg._WEAR_DROPPED == {"records": 1, "components": 1}
    assert len(_lines(caplog, "wear state dropped")) == 1
    assert set(r.assets["a1"].sustainment_wear) == {"c2"}


def test_label_after_no_label_drops_the_wear(caplog):
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    bare = _prov(_dims())
    bare.ClearField("label")
    _sustainment(r.assets, "a1", {"c1": (5.0, "h")}, bare)
    with caplog.at_level(logging.INFO, logger=LOGGER):
        _sustainment(r.assets, "a1", {"c2": (6.0, "h")},
                     _prov(_dims(), "lk2:one"))
    assert agg._WEAR_DROPPED == {"records": 1, "components": 1}
    assert len(_lines(caplog, "wear state dropped")) == 1
    assert set(r.assets["a1"].sustainment_wear) == {"c2"}


def test_two_feeds_that_alternate_drop_at_every_record(caplog):
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    prov_a = _prov(_dims(), "lk2:a")
    prov_b = _prov(_dims(release=["BDR"]), "lk2:b")
    with caplog.at_level(logging.INFO, logger=LOGGER):
        for comp, prov in (("c1", prov_a), ("c2", prov_b),
                           ("c3", prov_a), ("c4", prov_b)):
            _sustainment(r.assets, "a1", {comp: (5.0, "h")}, prov)
    assert agg._WEAR_DROPPED == {"records": 3, "components": 3}
    assert len(_lines(caplog, "wear state dropped")) == 3
    assert set(r.assets["a1"].sustainment_wear) == {"c4"}
    r.sweep()
    rows = _wear_rows(r)
    assert [_held(m) for m in rows.values()] == [{"c4": 1}]
    assert _wear_releases(r) == [("ATL", "BDR")]


def test_old_class_wear_row_is_retired_once_after_a_drop():
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    prov_a = _prov(_dims(), "lk2:a")
    _sustainment(r.assets, "a1", {"c1": (5.0, "h")}, prov_a)
    r.sweep()
    (key_a, row_a), = _wear_rows(r).items()
    assert _held(row_a) == {"c1": 1}
    _sustainment(r.assets, "a1", {"c2": (6.0, "h")},
                 _prov(_dims(release=["BDR"]), "lk2:b"))
    r.sweep()
    rows = _wear_rows(r)
    assert len(rows) == 2 and key_a in rows
    assert _held(rows[key_a]) == {}
    assert rows[key_a].provenance.label.body == row_a.provenance.label.body
    (key_b,) = [k for k in rows if k != key_a]
    assert _held(rows[key_b]) == {"c2": 1}
    r.sweep()
    assert key_a not in _wear_rows(r)


def test_a_replayed_older_record_drops_the_newer_wear_again(caplog):
    """"Older" here means older by arrival only: the third record is the
    first one sent again. The sustainment path reads no time from a record
    to compare, so a record older by its own clock that arrives last is
    treated the same way as any other record with another label."""
    _reset()
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    prov_a = _prov(_dims(), "lk2:a")
    prov_b = _prov(_dims(release=["BDR"]), "lk2:b")
    _sustainment(r.assets, "a1", {"c1": (5.0, "h")}, prov_a)
    with caplog.at_level(logging.INFO, logger=LOGGER):
        _sustainment(r.assets, "a1", {"c2": (6.0, "h")}, prov_b)
        assert agg._WEAR_DROPPED == {"records": 1, "components": 1}
        # The same record as the first one, arriving again: the label is
        # compared with the stored one, not with any order of arrival, so
        # the wear that arrived under B is dropped as well.
        _sustainment(r.assets, "a1", {"c1": (5.0, "h")}, prov_a)
    assert agg._WEAR_DROPPED == {"records": 2, "components": 2}
    assert len(_lines(caplog, "wear state dropped")) == 2
    assert set(r.assets["a1"].sustainment_wear) == {"c1"}
    r.sweep()
    held = [_held(m) for m in _wear_rows(r).values()]
    assert held == [{"c1": 1}]
