"""A tally send that does not return must not stall the sweep.

With the tally topic missing, faust does not create it and the send waits for
the producer's request timeout (20 minutes unless set). The tally send is
bounded by `_TALLY_SEND_TIMEOUT_S`: a send cut off is counted under stream
"tally", cause "send_timed_out", and the sweep goes on. Offline, in the style
of test_withheld_tally.py. Each sweep runs under a 5 s wait_for so the
unbounded code fails instead of hanging.

Run with: pytest regional/tests/test_tally_topic_missing.py -v
"""
from __future__ import annotations

import asyncio
import logging

import pytest
from aiokafka.errors import UnknownTopicOrPartitionError
from faust.exceptions import ProducerSendError

pytest.importorskip("openddil.regional.v1.region_withheld_tally_pb2")

import aggregator_app as agg  # noqa: E402
from tests.test_outputs_by_input_label import _asset, _put  # noqa: E402
from tests.test_region_label_classes import POLICY_A, REGION, _dims, _policy  # noqa: E402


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


class _NeverReturns(_Topic):
    async def send(self, key, value):
        self.sent.append((key, value))
        await asyncio.Event().wait()


class _UnknownTopic(_Topic):
    async def send(self, key, value):
        try:
            raise UnknownTopicOrPartitionError()
        except UnknownTopicOrPartitionError as inner:
            raise ProducerSendError("Error while sending") from inner


@pytest.fixture(autouse=True)
def _label_mode():
    def clear():
        for name in ("_ROWS_NOT_SENT", "_ROWS_DELIVERY_UNKNOWN",
                     "_ROW_PENDING", "_EARLIER_ENTRY_LOGGED"):
            getattr(agg, name).clear()
    agg._LABEL_POLICY = _policy(POLICY_A)
    clear()
    yield
    clear()
    agg._LABEL_POLICY = None


def _classed(severity, holder):
    st = _asset(logistics_severity=severity,
                logistics_factors=[("F1", "HIGH")],
                sustainment_wear={"engine": {"unit": "h", "rul": 5.0}})
    d = _dims(holder=holder)
    _put(st, "logistics", d)
    _put(st, "sustainment", d)
    return st


class _Rig:
    def __init__(self, tally):
        self.assets = _Table()
        self.assets["a1"] = _classed(1, [])
        self.assets["a2"] = _classed(2, ["H1"])
        self.emitted = {}
        self.fleet, self.factors, self.wear = _Topic(), _Topic(), _Topic()
        self.tally = tally

    def sweep(self):
        for t in (self.fleet, self.factors, self.wear, self.tally):
            t.sent.clear()

        async def go():
            await asyncio.wait_for(agg._emit_rollups(
                region_id=REGION, assets_latest=self.assets,
                emitted=self.emitted, out_fleet_summary=self.fleet,
                out_top_factors=self.factors, out_wear_trends=self.wear,
                out_withheld_tally=self.tally), timeout=5)
            await asyncio.sleep(0)
            await asyncio.sleep(0)

        asyncio.new_event_loop().run_until_complete(go())

    def class_rows_sent(self):
        return all(len(t.sent) == 2
                   for t in (self.fleet, self.factors, self.wear))


def test_a_tally_send_that_never_returns_is_counted_and_the_sweep_goes_on(
        monkeypatch, caplog):
    monkeypatch.setattr(agg, "_TALLY_SEND_TIMEOUT_S", 0.05,
                        raising=False)
    r = _Rig(_NeverReturns())
    with caplog.at_level(logging.ERROR, logger=agg.log.name):
        r.sweep()
        assert r.class_rows_sent()
        assert len(r.tally.sent) == 3
        assert agg._ROWS_NOT_SENT == {("tally", "send_timed_out"): 3}
        assert "not sent (send_timed_out)" in caplog.text
        r.sweep()
    assert r.class_rows_sent()
    assert agg._ROWS_NOT_SENT == {("tally", "send_timed_out"): 6}


def test_a_tally_send_to_an_unknown_topic_is_counted_by_its_cause():
    r = _Rig(_UnknownTopic())
    r.sweep()
    assert r.class_rows_sent()
    assert agg._ROWS_NOT_SENT == {("tally", "UnknownTopicOrPartitionError"): 3}


def test_a_topic_that_takes_the_sends_counts_nothing(monkeypatch):
    monkeypatch.setattr(agg, "_TALLY_SEND_TIMEOUT_S", 0.05,
                        raising=False)
    r = _Rig(_Delivered())
    r.sweep()
    assert r.class_rows_sent()
    assert len(r.tally.sent) == 3
    assert agg._ROWS_NOT_SENT == {}
