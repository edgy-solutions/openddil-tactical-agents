"""Label mode needs the withheld tally message; nation mode does not.

A contracts package from before the tally lacks the message. These tests run
without it by setting the module's handle to None.

Run with: pytest regional/tests/test_withheld_tally_needs_its_message.py -v
"""
from __future__ import annotations

import asyncio
import json

import pytest

import aggregator_app as agg
from tests._slots import fill_slots
from tests.test_region_label_classes import POLICY_A, _policy

REGION = "region-east"


class _Topic:
    def __init__(self):
        self.sent = []

    async def send(self, key, value):
        self.sent.append((key, value))


class _Table(dict):
    def __missing__(self, key):
        return agg.AssetState()


@pytest.fixture(autouse=True)
def _reset():
    yield
    agg._LABEL_POLICY = None


def _assets():
    t = _Table()
    t["a1"] = fill_slots(agg.AssetState(logistics_severity=1), nation="ATL",
                         only=["logistics"])
    return t


def _policy_file(tmp_path):
    doc = tmp_path / "p.json"
    doc.write_text(json.dumps({"policy": {
        "id": POLICY_A, "policy_identifier": "t", "exports_4774": False,
        "review_period": None, "supersedes": None, "declared_by": "s",
        "declared_at": "2026-12-02T04:10:00Z", "reason": "t",
        "dimensions": [{"name": "nation", "type": "permissive", "author": True,
                        "vocabulary": ["ATL"], "owner": "s",
                        "widen_roles": []}]}}))
    return doc


# 1
def test_label_mode_refuses_to_start_without_the_message(monkeypatch, tmp_path):
    monkeypatch.setattr(agg, "tally_pb", None)
    monkeypatch.setenv("OPENDDIL_LABEL_POLICY_FILE", str(_policy_file(tmp_path)))
    monkeypatch.delenv("OPENDDIL_LABEL_POLICY_SET", raising=False)
    with pytest.raises(agg.LabelPolicyError) as e:
        agg.make_aggregator_app(region_id=REGION, hq_brokers="localhost:1",
                                fan_in_topic="fan-in", web_port=6066)
    assert "region_withheld_tally_pb2" in str(e.value)


# 2
def test_nation_mode_starts_and_sweeps_without_the_message(monkeypatch):
    monkeypatch.setattr(agg, "tally_pb", None)
    monkeypatch.delenv("OPENDDIL_LABEL_POLICY_FILE", raising=False)
    monkeypatch.delenv("OPENDDIL_LABEL_POLICY_SET", raising=False)
    app = agg.make_aggregator_app(region_id=REGION, hq_brokers="localhost:1",
                                  fan_in_topic="fan-in", web_port=6066)
    assert app is not None
    agg._LABEL_POLICY = None
    topics = {n: _Topic() for n in ("fleet", "factors", "wear", "tally")}

    async def go():
        await agg._emit_rollups(
            region_id=REGION, assets_latest=_assets(), emitted={},
            out_fleet_summary=topics["fleet"], out_top_factors=topics["factors"],
            out_wear_trends=topics["wear"], out_withheld_tally=topics["tally"])

    asyncio.new_event_loop().run_until_complete(go())
    assert topics["fleet"].sent
    assert topics["tally"].sent == []


# 3
def test_emit_rollups_in_label_mode_without_the_message_sends_nothing(monkeypatch):
    monkeypatch.setattr(agg, "tally_pb", None)
    agg._LABEL_POLICY = _policy(POLICY_A)
    topics = {n: _Topic() for n in ("fleet", "factors", "wear", "tally")}

    async def go():
        await agg._emit_rollups(
            region_id=REGION, assets_latest=_assets(), emitted={},
            out_fleet_summary=topics["fleet"], out_top_factors=topics["factors"],
            out_wear_trends=topics["wear"], out_withheld_tally=topics["tally"])

    with pytest.raises(agg.LabelPolicyError):
        asyncio.new_event_loop().run_until_complete(go())
    assert not any(t.sent for t in topics.values())
