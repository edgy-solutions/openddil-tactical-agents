"""Tactical-events records carry the source's label body (anomaly and posture
transition), only with a nation, and only when the proto has Provenance.label."""
from __future__ import annotations

import base64
import json
import logging
from types import SimpleNamespace

import pytest
from openddil.telemetry.v1 import telemetry_pb2 as pb

from algorithm_runtime import outputs
from algorithm_runtime.declaration import OutputDecl
from posture_event import build_transition_event

needs_label = pytest.mark.skipif(
    not outputs._HAS_LABEL, reason="proto has no Provenance.label")

BODY = json.dumps(
    {"policy": "urn:oid:1.3.6.1.4.1.32473.1", "v": 1,
     "dims": {"nation": {"author": "ATL", "release": []}, "data_rights_holder": ["H1"]}},
    sort_keys=True, separators=(",", ":")).encode()
HEX = "ab" * 32
KEY = "lk2:" + HEX
POLICY = "urn:oid:1.3.6.1.4.1.32473.1"

OUT = OutputDecl(kind="anomaly", topic="t", direction="out", event_type="x.y", severity="WARN")
UNIT = dict(unit="u", version="1", config_hash="h", tier="edge-test")
PAYLOAD = {"summary": "s", "evidence": {}}
TPAYLOAD = {
    "prev": {"posture": "moving", "posture_since": 1.0, "motion": "moving", "motion_since": 1.0},
    "new": {"posture": "emplaced", "posture_since": 100.0, "motion": "stopped", "motion_since": 99.0},
    "deploy_signal": True, "speed": 0.0,
}


def src(*, nation="NNN", label=False, key=KEY):
    e = pb.EntityTelemetryEvent()
    e.asset.asset_id = "a-1"
    if nation:
        e.provenance.originator_nation = nation
        e.provenance.releasable_to.extend(["AAA", "BBB"])
    if label:
        e.provenance.label.policy = POLICY
        e.provenance.label.v = 2
        e.provenance.label.key = key
        e.provenance.label.body = BODY
    return e


def anomaly(e):
    return outputs._anomaly_event(e, PAYLOAD, OUT, **UNIT)


def transition(e):
    return outputs._transition_event(e, TPAYLOAD, "edge-test")


def strip(ev):
    return {k: v for k, v in ev.items() if k not in ("id", "time")}


def test_label_member_is_none_without_the_proto_field(monkeypatch):
    monkeypatch.setattr(outputs, "_HAS_LABEL", False)
    assert outputs._label_member(src()) is None
    assert outputs._label_member(src(label=False)) is None


def test_build_transition_event_positional_is_todays_dict():
    prev = SimpleNamespace(**TPAYLOAD["prev"])
    new = SimpleNamespace(**TPAYLOAD["new"])
    ev = build_transition_event("a-1", prev, new, True, 0.0, "NNN", ["AAA"], "e", "r")
    assert "label" not in ev["data"]
    assert ev["data"]["originator_nation"] == "NNN"
    assert ev["data"]["releasable_to"] == ["AAA"]


@pytest.mark.parametrize("build", [anomaly, transition])
class TestBoth:
    @needs_label
    def test_labelled_with_nation(self, build):
        data = build(src(label=True))["data"]
        lab = data["label"]
        assert set(lab) == {"policy", "v", "key", "body"}
        assert base64.b64decode(lab["body"]) == BODY
        assert lab["key"] == KEY and lab["policy"] == POLICY
        assert data["originator_nation"] == "NNN"
        assert data["releasable_to"] == ["AAA", "BBB"]

    @needs_label
    def test_labelled_without_nation(self, build):
        data = build(src(nation="", label=True))["data"]
        assert "label" not in data
        assert "originator_nation" not in data and "releasable_to" not in data

    def test_unlabelled_equals_no_field_proto(self, build, monkeypatch):
        e = src()
        got = strip(build(e))
        monkeypatch.setattr(outputs, "_HAS_LABEL", False)
        want = strip(build(e))
        assert json.dumps(got, sort_keys=True) == json.dumps(want, sort_keys=True)
        assert "label" not in got["data"]

    @needs_label
    def test_refused_key_is_carried(self, build):
        data = build(src(label=True, key="refused:x"))["data"]
        assert data["label"]["key"] == "refused:x"

    @needs_label
    def test_empty_key_gives_no_label(self, build):
        assert "label" not in build(src(label=True, key=""))["data"]


@needs_label
def test_transition_id_is_the_same_with_and_without_a_label():
    assert transition(src(label=True))["id"] == transition(src())["id"]


@needs_label
def test_member_v_form():
    lab = outputs._label_member(src(label=True))
    assert isinstance(lab["v"], int) and lab["v"] == 2


@needs_label
def test_nothing_is_logged(caplog):
    caplog.set_level(logging.DEBUG)
    anomaly(src(label=True))
    transition(src(label=True))
    text = caplog.text
    assert BODY.decode() not in text and HEX not in text and "H1" not in text
    assert base64.b64encode(BODY).decode() not in text


def test_no_label_field_logs_one_line_at_start_and_none_per_record(monkeypatch, caplog):
    monkeypatch.setattr(outputs, "_HAS_LABEL", False)
    caplog.set_level(logging.DEBUG)
    outputs._note_label_support()
    assert [r.levelno for r in caplog.records] == [logging.WARNING]
    assert "Provenance.label" in caplog.records[0].getMessage()
    caplog.clear()
    for _ in range(5):
        anomaly(src(label=False))
        transition(src(label=False))
    assert caplog.records == []


def test_a_proto_with_the_field_logs_nothing_at_start(monkeypatch, caplog):
    monkeypatch.setattr(outputs, "_HAS_LABEL", True)
    caplog.set_level(logging.DEBUG)
    outputs._note_label_support()
    assert caplog.records == []


@needs_label
@pytest.mark.parametrize("build", [anomaly, transition])
def test_label_with_v_zero_has_no_v_member(build):
    # proto3 leaves a zero out of the dict form: the member has no "v".
    # The reader must treat a missing v as 0.
    e = src(label=True)
    e.provenance.label.v = 0
    lab = build(e)["data"]["label"]
    assert "v" not in lab
    assert set(lab) == {"policy", "key", "body"}


@needs_label
@pytest.mark.parametrize("build", [anomaly, transition])
def test_label_with_a_nation_and_an_empty_body_is_carried_without_a_body(build):
    e = src(label=True)
    e.provenance.label.body = b""
    data = build(e)["data"]
    assert data["label"] == {"policy": POLICY, "v": 2, "key": KEY}
    assert data["originator_nation"] == "NNN"
