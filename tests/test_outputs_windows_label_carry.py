"""Windows and derived sustainment events carry the source's label body
(C-3, 5 December), only with a nation, only when the proto has
Provenance.label; the element window takes it from the envelope dict."""
from __future__ import annotations

import base64
import json
import logging

import pytest
from openddil.logistics.v1 import windowed_telemetry_pb2 as winpb
from openddil.telemetry.v1 import telemetry_pb2 as pb

from algorithm_runtime import outputs
from algorithm_runtime.declaration import OutputDecl

needs_label = pytest.mark.skipif(
    not outputs._HAS_LABEL, reason="proto has no Provenance.label")

BODY = json.dumps(
    {"policy": "urn:oid:1.3.6.1.4.1.32473.1", "v": 1,
     "dims": {"nation": {"author": "ATL", "release": []}, "data_rights_holder": ["H1"]}},
    sort_keys=True, separators=(",", ":")).encode()
HEX = "ab" * 32
KEY = "lk2:" + HEX
POLICY = "urn:oid:1.3.6.1.4.1.32473.1"

SUST = OutputDecl(kind="sustainment", topic="t", direction="out", producer_id="p")
WIN = OutputDecl(kind="window", topic="t", direction="out", producer_id="p")
EWIN = OutputDecl(kind="element_window", topic="t", direction="out", stamp="none")
UNIT = dict(unit="u", version="1", config_hash="h", tier="edge-test")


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


def sust(e):
    return outputs.build_event(e, pb.SustainmentMetrics(), SUST, **UNIT)


def win(e, window=None):
    return outputs._window_event(e, window or winpb.WindowedTelemetry(), WIN,
                                 rollup=None, **UNIT)


def norm_sust(ev):
    ev = pb.EntityTelemetryEvent.FromString(ev.SerializeToString())
    ev.event_id = ""
    ev.provenance.ClearField("sample_time")
    ev.provenance.ClearField("ingest_time")
    return ev.SerializeToString(deterministic=True)


def norm_win(ev):
    ev = winpb.WindowedTelemetry.FromString(ev.SerializeToString())
    ev.ClearField("computed_at")
    ev.provenance.ClearField("ingest_time")
    return ev.SerializeToString(deterministic=True)


def same_label(got, want):
    assert (got.policy, got.v, got.key, got.body) == (want.policy, want.v, want.key, want.body)


@pytest.mark.parametrize("build,norm", [(sust, norm_sust), (win, norm_win)])
class TestBoth:
    @needs_label
    def test_nation_and_label(self, build, norm):
        e = src(label=True)
        ev = build(e)
        assert ev.provenance.HasField("label")
        same_label(ev.provenance.label, e.provenance.label)
        assert ev.provenance.originator_nation == "NNN"

    @needs_label
    def test_label_without_nation(self, build, norm):
        ev = build(src(nation="", label=True))
        assert not ev.provenance.HasField("label")

    @needs_label
    def test_empty_key_gives_no_label(self, build, norm):
        assert not build(src(label=True, key="")).provenance.HasField("label")

    def test_nation_without_label_equals_no_field_build(self, build, norm, monkeypatch):
        e = src()
        got = build(e)
        assert not got.provenance.HasField("label")
        monkeypatch.setattr(outputs, "_HAS_LABEL", False)
        assert norm(got) == norm(build(e))

    def test_has_label_false_gives_none_and_does_not_raise(self, build, norm, monkeypatch):
        monkeypatch.setattr(outputs, "_HAS_LABEL", False)
        ev = build(src(label=True))
        assert not ev.provenance.HasField("label")


LABEL_FIELDS = {"label_source": "declared", "label_declaration_id": "decl-1",
                "label_declared_under": POLICY}


def with_fields(e):
    for k, v in LABEL_FIELDS.items():
        setattr(e.provenance, k, v)
    return e


@needs_label
def test_window_carries_the_label_fields_with_the_label():
    ev = win(with_fields(src(label=True)))
    assert ev.provenance.HasField("label")
    assert {k: getattr(ev.provenance, k) for k in LABEL_FIELDS} == LABEL_FIELDS


@needs_label
@pytest.mark.parametrize("e", [
    lambda: with_fields(src(nation="", label=True)),
    lambda: with_fields(src(label=True, key="")),
], ids=["no_nation", "empty_key"])
def test_window_without_a_carried_label_has_none_of_its_fields(e):
    ev = win(e())
    assert not ev.provenance.HasField("label")
    assert {k: getattr(ev.provenance, k) for k in LABEL_FIELDS} == dict.fromkeys(LABEL_FIELDS, "")


@needs_label
def test_window_argument_label_fields_are_not_carried():
    w = winpb.WindowedTelemetry()
    for k, v in LABEL_FIELDS.items():
        setattr(w.provenance, k, v)
    for e in (src(), src(nation="")):
        ev = win(e, w)
        assert {k: getattr(ev.provenance, k) for k in LABEL_FIELDS} == dict.fromkeys(LABEL_FIELDS, "")


@needs_label
def test_window_argument_label_is_not_carried():
    w = winpb.WindowedTelemetry()
    w.provenance.label.policy = POLICY
    w.provenance.label.key = KEY
    w.provenance.label.body = BODY
    assert not win(src(), w).provenance.HasField("label")
    assert not win(src(nation="", label=False), w).provenance.HasField("label")


@needs_label
def test_window_argument_label_is_replaced_by_the_source_label():
    w = winpb.WindowedTelemetry()
    w.provenance.label.key = "lk2:other"
    e = src(label=True)
    same_label(win(e, w).provenance.label, e.provenance.label)


# ---- element window ----

def msg(nation="NNN"):
    m = winpb.WindowedTelemetry()
    if nation:
        m.provenance.originator_nation = nation
        m.provenance.releasable_to.extend(["AAA"])
    return m


def good_label(key=KEY, body=None):
    return {"policy": POLICY, "v": 2, "key": key,
            "body": base64.b64encode(BODY).decode() if body is None else body}


def ewin(label="absent", nation="NNN"):
    env = {"asset_id": "a-1"}
    if label != "absent":
        env["label"] = label
    return outputs._element_window_event(env, msg(nation), EWIN, "edge-test", None)


@needs_label
def test_element_window_carries_label():
    ev = ewin(good_label())
    lab = ev.provenance.label
    assert lab.key == KEY and lab.policy == POLICY and lab.v == 2 and lab.body == BODY
    assert ev.provenance.originator_nation == "NNN"


def test_element_window_without_label_member_has_none():
    assert not ewin().provenance.HasField("label")


@needs_label
def test_element_window_label_without_nation_has_none():
    assert not ewin(good_label(), nation="").provenance.HasField("label")


@needs_label
@pytest.mark.parametrize("bad", [
    "SECRETSTRING-" + HEX,
    good_label(key=""),
    good_label(body="SECRET!!not-base64@@"),
    None,
])
def test_element_window_malformed_label_is_refused(bad):
    with pytest.raises(outputs.OutputError) as ei:
        ewin(bad)
    text = str(ei.value)
    assert text == "element window label is malformed"
    assert HEX not in text and "SECRET" not in text and "H1" not in text


def test_element_window_has_label_false_ignores_member(monkeypatch):
    monkeypatch.setattr(outputs, "_HAS_LABEL", False)
    assert not ewin(good_label()).provenance.HasField("label")


@needs_label
def test_nothing_is_logged(caplog):
    caplog.set_level(logging.DEBUG)
    sust(src(label=True))
    win(src(label=True))
    ewin(good_label())
    text = caplog.text
    assert BODY.decode() not in text and HEX not in text and "H1" not in text
    assert base64.b64encode(BODY).decode() not in text
