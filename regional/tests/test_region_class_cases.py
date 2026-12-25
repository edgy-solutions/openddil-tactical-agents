"""Edge cases of the label-mode class rollups: dict entries left in `emitted`
when label mode is switched off, a class that gets no key, and a contributor
that moves between classes across sweeps. Offline, with the rig of
test_region_label_classes.py.

Run with: pytest regional/tests/test_region_class_cases.py -v
"""
from __future__ import annotations

import logging

import pytest

import aggregator_app as agg
from openddil_labels.lk2 import NoKey

from .test_region_label_classes import (
    POLICY_A, REGION, _Rig, _class_part, _dims, _labelled, _policy,
)


@pytest.fixture(autouse=True)
def _label_mode_off_after():
    yield
    agg._LABEL_POLICY = None


def test_rollback_with_dict_entries_in_emitted_retires_each_under_its_label():
    # Label mode ran, then the policy variables were removed: the table holds
    # dict entries and the sweep runs in nation mode.
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    r.assets["a1"] = _labelled(dims=_dims())
    r.sweep()
    (label_key,) = {_class_part(k) for k in r.fleet_msgs()}
    assert all(isinstance(v, dict) for v in r.emitted.values())
    agg._LABEL_POLICY = None
    r.assets["a1"] = agg.AssetState(releasable_to=["ATL"])
    r.sweep()
    msgs = r.fleet_msgs()
    retired = msgs[REGION + "|" + label_key]
    assert retired.asset_count == 0
    assert retired.provenance.label.key == label_key
    assert list(retired.provenance.releasable_to) == ["ATL"]
    assert msgs[REGION + "|ATL"].asset_count == 1
    assert not msgs[REGION + "|ATL"].provenance.HasField("label")
    # Only the nation entries are left, in the old `True` form.
    assert r.emitted and all(v is True for v in r.emitted.values())
    assert all(k.endswith("|ATL") for k in r.emitted)


def test_rollback_with_dict_entries_beside_true_entries():
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    r.assets["a1"] = _labelled(dims=_dims())
    r.sweep()
    r.emitted["fleet|BDR"] = True            # an older nation-mode partial
    agg._LABEL_POLICY = None
    r.assets["a1"] = agg.AssetState(releasable_to=["ATL"])
    r.sweep()
    msgs = r.fleet_msgs()
    gone = REGION + "|BDR"
    assert msgs[gone].asset_count == 0 and not msgs[gone].provenance.HasField("label")
    assert list(msgs[gone].provenance.releasable_to) == ["BDR"]
    assert sum(1 for m in msgs.values() if m.provenance.HasField("label")) == 1
    assert all(v is True for v in r.emitted.values())


def _no_key_for_holder(monkeypatch, holder="H1"):
    real = agg.class_key

    def fake(label, declaration):
        if holder in (label.get("data_rights_holder") or []):
            return NoKey("value_malformed", None)
        return real(label, declaration)

    monkeypatch.setattr(agg, "class_key", fake)


def test_a_class_with_no_key_is_withheld_whole_and_counted(monkeypatch, caplog):
    agg._LABEL_POLICY = _policy(POLICY_A)
    _no_key_for_holder(monkeypatch)
    r = _Rig()
    r.assets["plain-1"] = _labelled(dims=_dims())
    r.assets["held-1"] = _labelled(dims=_dims(holder=["H1"]))
    r.assets["held-2"] = _labelled(dims=_dims(holder=["H1"]))
    with caplog.at_level(logging.INFO, logger="faust_regional.aggregator"):
        r.sweep()
    (m,) = r.fleet_msgs().values()
    assert m.asset_count == 1                 # the keyed class only
    assert [x for x in caplog.messages if "withheld" in x] == [
        f"aggregator({REGION}): withheld 2 (class_key_value_malformed=2)"]
    assert "held-" not in caplog.text
    assert len(r.emitted) == 1 and all(v["key"] for v in r.emitted.values())


def test_a_class_that_loses_its_key_is_retired_not_left_standing(monkeypatch):
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    r.assets["a1"] = _labelled(dims=_dims(holder=["H1"]))
    r.sweep()
    (old_key,) = {_class_part(k) for k in r.fleet_msgs()}
    _no_key_for_holder(monkeypatch)
    r.sweep()
    msgs = r.fleet_msgs()
    assert set(msgs) == {REGION + "|" + old_key}
    assert msgs[REGION + "|" + old_key].asset_count == 0
    assert msgs[REGION + "|" + old_key].provenance.label.key == old_key
    assert r.emitted == {}


def test_a_contributor_that_changes_class_retires_the_old_and_emits_the_new_in_one_sweep():
    agg._LABEL_POLICY = _policy(POLICY_A)
    r = _Rig()
    r.assets["a1"] = _labelled(dims=_dims(), key="lk2:one")
    r.assets["a2"] = _labelled(dims=_dims(), key="lk2:two")
    r.sweep()
    (first,) = {_class_part(k) for k in r.fleet_msgs()}
    assert r.fleet_msgs()[REGION + "|" + first].asset_count == 2
    # a1 moves to the H1 class; a2 stays.
    r.assets["a1"] = _labelled(dims=_dims(holder=["H1"]), key="lk2:one-h1")
    r.sweep()
    msgs = r.fleet_msgs()
    assert len(msgs) == 2
    assert all(m.asset_count == 1 for m in msgs.values())
    assert {_class_part(k) for k in msgs} != {first}
    assert len({_class_part(k) for k in r.emitted}) == 2
    # Now a2 follows: the plain class empties and is retired in the same sweep
    # that the H1 class grows.
    r.assets["a2"] = _labelled(dims=_dims(holder=["H1"]), key="lk2:two-h1")
    r.sweep()
    msgs = r.fleet_msgs()
    assert len(msgs) == 2
    assert sorted(m.asset_count for m in msgs.values()) == [0, 2]
    (zero_key,) = [k for k, m in msgs.items() if m.asset_count == 0]
    assert _class_part(zero_key) == first
    assert msgs[zero_key].provenance.label.key == first
    assert len({_class_part(k) for k in r.emitted}) == 1
    r.sweep()
    assert len(r.fleet_msgs()) == 1
