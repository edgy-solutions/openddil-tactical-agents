"""A class row the producer or the broker does not take (ADR-0055 section 3a).

A label class row carries every factor's count and has no size cap. The
producer refuses a value over its own request limit at the call
(ProducerSendError); a value over the topic's limit fails afterwards, on the
future the send returned. Either way the row is counted and logged with its
stream, class, size and entry count, never its content, the sweep goes on to
the other rows, and the class's last delivered row is not retired.

Offline, in the style of test_region_label_classes.py: fake topics stand in
for the producer.

Run with: pytest regional/tests/test_rollup_row_not_sent.py -v
"""
from __future__ import annotations

import asyncio
import json
import logging

import pytest
from aiokafka.errors import KafkaConnectionError, MessageSizeTooLargeError
from faust.exceptions import ProducerSendError

from openddil.regional.v1 import region_top_factors_pb2 as tf_pb

import aggregator_app as agg

REGION = "region-east"
POLICY = "urn:oid:1.3.6.1.4.1.32473.2"
LIMIT = 2000
BIG_FACTOR = "factor-with-a-long-name-"


def _policy():
    return agg.policy_from_data({"policy": {
        "id": POLICY,
        "policy_identifier": "row size test",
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
        ],
    }})


class _Topic:
    """Takes every row, like a broker with room."""

    def __init__(self):
        self.sent = []

    async def send(self, key, value):
        self.sent.append((key, value))


class _RefusingTopic(_Topic):
    """The producer's own limit: an oversize value raises at the call, the
    way faust wraps the client's error."""

    def __init__(self, error=MessageSizeTooLargeError):
        super().__init__()
        self.error = error

    async def send(self, key, value):
        if len(value) > LIMIT:
            try:
                raise self.error()
            except self.error as exc:
                raise ProducerSendError(f"Error while sending: {exc!r}") from exc
        self.sent.append((key, value))


class _LateFailTopic(_Topic):
    """The topic's limit: the send returns a future, and an oversize value
    fails on it afterwards."""

    async def send(self, key, value):
        fut = asyncio.get_running_loop().create_future()
        if len(value) > LIMIT:
            fut.set_exception(MessageSizeTooLargeError())
        else:
            self.sent.append((key, value))
            fut.set_result(None)
        return fut


class _BrokenTopic(_Topic):
    async def send(self, key, value):
        raise RuntimeError("not a send error")


class _Table(dict):
    def __missing__(self, key):
        return agg.AssetState()


def _asset(nation, factors=(), wear=()):
    body = {"policy": POLICY, "v": 2,
            "dims": {"nation": {"author": nation, "release": []}}}
    state = agg.AssetState(label_key="lk2:contributor", label_body=json.dumps(body))
    state.logistics_factors = [(f, "SEVERITY_WARN") for f in factors]
    state.sustainment_wear = {c: {"unit": "h", "rul": 5.0} for c in wear}
    return state


def _many(prefix, n=200):
    return [f"{prefix}{i:04d}" for i in range(n)]


class _Rig:
    def __init__(self, factors=None, wear=None):
        self.assets = _Table()
        self.emitted = {}
        self.fleet = _Topic()
        self.factors = factors or _Topic()
        self.wear = wear or _Topic()

    def sweep(self):
        for t in (self.fleet, self.factors, self.wear):
            t.sent.clear()

        async def go():
            await agg._emit_rollups(
                region_id=REGION, assets_latest=self.assets, emitted=self.emitted,
                out_fleet_summary=self.fleet, out_top_factors=self.factors,
                out_wear_trends=self.wear)
            # Let a delivery that fails afterwards reach its callback.
            await asyncio.sleep(0)
            await asyncio.sleep(0)

        asyncio.new_event_loop().run_until_complete(go())

    def factor_rows(self):
        out = {}
        for k, v in self.factors.sent:
            m = tf_pb.RegionTopFactors()
            m.ParseFromString(v)
            out[k] = m
        return out


@pytest.fixture(autouse=True)
def _label_mode():
    agg._LABEL_POLICY = _policy()
    tally = getattr(agg, "_ROWS_NOT_SENT", None)
    if tally is not None:
        tally.clear()
    yield
    agg._LABEL_POLICY = None


def _not_sent_lines(caplog):
    return [r.getMessage() for r in caplog.records
            if r.levelno >= logging.ERROR and "not sent" in r.getMessage()]


def _three_classes(rig):
    """Three label classes; the ATL one has a top factors row over LIMIT."""
    rig.assets["a"] = _asset("ATL", factors=_many(BIG_FACTOR), wear=["engine"])
    rig.assets["b"] = _asset("BDR", factors=["f-small"], wear=["engine"])
    rig.assets["c"] = _asset("CRD", factors=["f-small"], wear=["engine"])


def test_a_refused_row_does_not_stop_the_other_rows(caplog):
    r = _Rig(factors=_RefusingTopic())
    _three_classes(r)
    with caplog.at_level(logging.ERROR):
        r.sweep()
    # Every class has its fleet and wear rows, the refused class included:
    # its wear row comes after its top factors row.
    assert len(r.fleet.sent) == 3
    assert len(r.wear.sent) == 3
    # The two classes with a small row have their top factors.
    rows = r.factor_rows()
    assert len(rows) == 2
    assert all([f.factor_id for f in m.factors] == ["f-small"] for m in rows.values())


def test_a_refused_row_is_counted_and_logged_without_its_content(caplog):
    r = _Rig(factors=_RefusingTopic())
    _three_classes(r)
    with caplog.at_level(logging.ERROR):
        r.sweep()
    assert agg._ROWS_NOT_SENT == {("factors", "MessageSizeTooLargeError"): 1}
    lines = _not_sent_lines(caplog)
    assert len(lines) == 1
    line = lines[0]
    assert "factors row for class lk2:" in line
    assert "(MessageSizeTooLargeError)" in line
    assert "200 entries" in line
    size = int(line.split("(MessageSizeTooLargeError): ")[1].split(" bytes")[0])
    assert size > LIMIT
    assert BIG_FACTOR not in line
    # A second sweep counts it again: the tally is rows not sent, not classes.
    with caplog.at_level(logging.ERROR):
        r.sweep()
    assert agg._ROWS_NOT_SENT == {("factors", "MessageSizeTooLargeError"): 2}
    assert _not_sent_lines(caplog)[-1].endswith("since start: 2")


def test_a_row_that_outgrows_the_limit_is_not_retired(caplog):
    r = _Rig(factors=_RefusingTopic())
    r.assets["a"] = _asset("ATL", factors=["f-small"])
    r.assets["b"] = _asset("BDR", factors=["f-small"])
    r.sweep()
    assert len(r.factor_rows()) == 2
    before = dict(r.emitted)
    # The ATL class's row grows past the limit.
    r.assets["a"] = _asset("ATL", factors=_many(BIG_FACTOR))
    with caplog.at_level(logging.ERROR):
        r.sweep()
    # One top factors row went out, the BDR one, and it is not an empty
    # retirement row written over the ATL class's last delivered row.
    rows = r.factor_rows()
    assert len(rows) == 1
    assert [len(m.factors) for m in rows.values()] == [1]
    assert r.emitted == before
    assert len(_not_sent_lines(caplog)) == 1


def test_a_delivery_that_fails_afterwards_is_counted(caplog):
    r = _Rig(factors=_LateFailTopic())
    _three_classes(r)
    with caplog.at_level(logging.ERROR):
        r.sweep()
    assert len(r.factor_rows()) == 2
    lines = _not_sent_lines(caplog)
    assert len(lines) == 1
    assert agg._ROWS_NOT_SENT == {("factors", "MessageSizeTooLargeError"): 1}
    assert "factors row for class lk2:" in lines[0]
    assert "200 entries" in lines[0]
    assert BIG_FACTOR not in lines[0]


def test_a_wear_row_is_handled_the_same_way(caplog):
    r = _Rig(wear=_RefusingTopic())
    r.assets["a"] = _asset("ATL", wear=_many("component-with-a-long-name-"))
    r.assets["b"] = _asset("BDR", wear=["engine"])
    with caplog.at_level(logging.ERROR):
        r.sweep()
    assert len(r.wear.sent) == 1
    assert agg._ROWS_NOT_SENT == {("wear", "MessageSizeTooLargeError"): 1}
    assert "component-with-a-long-name-" not in _not_sent_lines(caplog)[0]


def test_another_send_error_is_counted_under_its_own_cause(caplog):
    """faust wraps every client error at the call the same way. The count
    says which one it was; the row is not sent either way."""
    r = _Rig(factors=_RefusingTopic(error=KafkaConnectionError))
    _three_classes(r)
    with caplog.at_level(logging.ERROR):
        r.sweep()
    assert agg._ROWS_NOT_SENT == {("factors", "KafkaConnectionError"): 1}
    assert len(r.wear.sent) == 3


def test_rows_within_the_limit_are_sent_and_nothing_is_counted(caplog):
    r = _Rig(factors=_RefusingTopic(), wear=_LateFailTopic())
    r.assets["a"] = _asset("ATL", factors=["f1", "f2"], wear=["engine"])
    with caplog.at_level(logging.ERROR):
        r.sweep()
    assert len(r.fleet.sent) == len(r.factors.sent) == len(r.wear.sent) == 1
    assert getattr(agg, "_ROWS_NOT_SENT", {}) == {}
    assert _not_sent_lines(caplog) == []


def test_an_exception_that_is_not_a_send_error_is_still_raised():
    """Only the producer's send error is turned into a count. Anything else
    ends the sweep as it did before, so a fault in this code is not hidden."""
    r = _Rig(factors=_BrokenTopic())
    r.assets["a"] = _asset("ATL", factors=["f1"])
    with pytest.raises(RuntimeError):
        r.sweep()
