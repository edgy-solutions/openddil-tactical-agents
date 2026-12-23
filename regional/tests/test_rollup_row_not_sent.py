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
from tests._slots import fill_slots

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


class _DeliveredTopic(_Topic):
    """Takes every row and reports it delivered (the tally topic here)."""

    async def send(self, key, value):
        self.sent.append((key, value))
        fut = asyncio.get_running_loop().create_future()
        fut.set_result(None)
        return fut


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
    state = agg.AssetState()
    state.logistics_factors = [(f, "SEVERITY_WARN") for f in factors]
    state.sustainment_wear = {c: {"unit": "h", "rul": 5.0} for c in wear}
    fill_slots(state, key="lk2:contributor", body=json.dumps(body))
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
                out_wear_trends=self.wear,
                out_withheld_tally=_DeliveredTopic())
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
    for name in ("_ROWS_NOT_SENT", "_ROWS_DELIVERY_UNKNOWN", "_ROW_PENDING"):
        tally = getattr(agg, name, None)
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


# A delivery nobody reports. The row may have arrived, so it is counted
# apart from the rows not sent, as "delivery unknown".

class _AnsweringTopic(_Topic):
    """Like the real producer with room: the send returns a future, and the
    delivery succeeds on it."""

    async def send(self, key, value):
        self.sent.append((key, value))
        fut = asyncio.get_running_loop().create_future()
        fut.set_result(None)
        return fut


class _NoAnswerTopic(_Topic):
    """The send returns a future and the delivery never completes, the way
    the client holds a row while the broker is away."""

    async def send(self, key, value):
        self.sent.append((key, value))
        return asyncio.get_running_loop().create_future()


class _CancelledTopic(_Topic):
    async def send(self, key, value):
        fut = asyncio.get_running_loop().create_future()
        fut.cancel()
        return fut


def _unknown_lines(caplog):
    return [r.getMessage() for r in caplog.records
            if r.levelno == logging.WARNING
            and "delivery unknown" in r.getMessage()]


def _all_answering(**kw):
    topics = {"factors": _AnsweringTopic(), "wear": _AnsweringTopic()}
    topics.update(kw)
    r = _Rig(**topics)
    r.fleet = _AnsweringTopic()
    return r


def test_a_delivered_row_counts_nothing_and_is_not_held(caplog):
    r = _all_answering()
    _three_classes(r)
    with caplog.at_level(logging.WARNING):
        r.sweep()
        r.sweep()
    assert agg._ROWS_NOT_SENT == {}
    assert agg._ROWS_DELIVERY_UNKNOWN == {}
    assert agg._ROW_PENDING == {}
    assert _unknown_lines(caplog) == [] and _not_sent_lines(caplog) == []


def test_a_delivery_that_never_completes_is_counted_as_unknown_at_the_next_sweep(caplog):
    r = _all_answering(factors=_NoAnswerTopic())
    _three_classes(r)
    with caplog.at_level(logging.WARNING):
        r.sweep()
    # Nothing is known yet: the rows were handed over a moment ago.
    assert agg._ROWS_DELIVERY_UNKNOWN == {}
    assert _unknown_lines(caplog) == []
    with caplog.at_level(logging.WARNING):
        r.sweep()
    why = ("factors", "delivery_not_reported_by_next_sweep")
    assert agg._ROWS_DELIVERY_UNKNOWN == {why: 3}
    # Unknown is not "not sent": the row may have arrived.
    assert agg._ROWS_NOT_SENT == {}
    assert _not_sent_lines(caplog) == []
    lines = _unknown_lines(caplog)
    assert len(lines) == 3
    assert all("factors row for class lk2:" in line for line in lines)
    assert all("(delivery_not_reported_by_next_sweep)" in line for line in lines)
    assert sorted(line.rsplit(" ", 1)[1] for line in lines) == ["1", "2", "3"]
    assert [line for line in lines if "200 entries" in line and BIG_FACTOR not in line]
    assert not any(BIG_FACTOR in line or "f-small" in line for line in lines)
    # Each row is counted once: the third sweep counts the second sweep's
    # rows, not the first sweep's again.
    r.sweep()
    assert agg._ROWS_DELIVERY_UNKNOWN == {why: 6}


def test_the_last_row_of_a_class_that_has_gone_is_counted_too(caplog):
    r = _all_answering(factors=_NoAnswerTopic())
    _three_classes(r)
    r.sweep()
    del r.assets["a"]
    with caplog.at_level(logging.WARNING):
        r.sweep()
    assert agg._ROWS_DELIVERY_UNKNOWN == {
        ("factors", "delivery_not_reported_by_next_sweep"): 3}


def test_a_send_that_returns_nothing_to_watch_is_counted_as_unknown(caplog):
    r = _all_answering(factors=_Topic())
    _three_classes(r)
    with caplog.at_level(logging.WARNING):
        r.sweep()
    assert agg._ROWS_DELIVERY_UNKNOWN == {("factors", "no_delivery_report"): 3}
    assert agg._ROWS_NOT_SENT == {}
    lines = _unknown_lines(caplog)
    assert len(lines) == 3
    assert all("(no_delivery_report)" in line for line in lines)
    assert not any(BIG_FACTOR in line for line in lines)


def test_a_cancelled_delivery_is_counted_as_unknown(caplog):
    r = _all_answering(wear=_CancelledTopic())
    r.assets["a"] = _asset("ATL", factors=["f1"], wear=["engine"])
    with caplog.at_level(logging.WARNING):
        r.sweep()
    assert agg._ROWS_DELIVERY_UNKNOWN == {("wear", "delivery_cancelled"): 1}
    assert agg._ROWS_NOT_SENT == {}
    assert agg._ROW_PENDING == {}


def test_a_row_counted_as_unknown_that_fails_later_is_counted_as_not_sent_too(caplog):
    class _Held:
        async def send(self, key, value):
            self.fut = asyncio.get_running_loop().create_future()
            return self.fut

    async def go():
        out = _Held()
        await agg._send_row(out, region_id=REGION, stream="factors",
                            cls="lk2:some-class", value=b"row", entries=1)
        agg._count_unreported_rows()
        out.fut.set_exception(MessageSizeTooLargeError())
        await asyncio.sleep(0)
        await asyncio.sleep(0)

    with caplog.at_level(logging.WARNING):
        asyncio.new_event_loop().run_until_complete(go())
    assert agg._ROWS_DELIVERY_UNKNOWN == {
        ("factors", "delivery_not_reported_by_next_sweep"): 1}
    assert agg._ROWS_NOT_SENT == {("factors", "MessageSizeTooLargeError"): 1}
    assert len(_unknown_lines(caplog)) == 1 and len(_not_sent_lines(caplog)) == 1


class _HeldTopic(_Topic):
    """The send returns a future the test settles itself."""

    def __init__(self):
        super().__init__()
        self.futs = []

    async def send(self, key, value):
        self.sent.append((key, value))
        fut = asyncio.get_running_loop().create_future()
        self.futs.append(fut)
        return fut


def _settle(fut, step):
    """Run `step`, then let the callbacks of `fut` run on its own loop."""
    loop = fut.get_loop()
    step()
    loop.run_until_complete(asyncio.sleep(0))
    loop.run_until_complete(asyncio.sleep(0))


def test_a_row_counted_at_the_next_sweep_is_not_counted_again_when_cancelled(caplog):
    r = _all_answering(factors=_HeldTopic())
    r.assets["a"] = _asset("ATL", factors=["f1"])
    r.sweep()
    with caplog.at_level(logging.WARNING):
        r.sweep()
        why = ("factors", "delivery_not_reported_by_next_sweep")
        assert agg._ROWS_DELIVERY_UNKNOWN == {why: 1}
        # Both rows of the two sweeps are still open; the first one's
        # delivery is cancelled after it was counted.
        _settle(r.factors.futs[0], r.factors.futs[0].cancel)
    assert agg._ROWS_DELIVERY_UNKNOWN == {why: 1}
    assert agg._ROWS_NOT_SENT == {}
    assert len(_unknown_lines(caplog)) == 1


def test_a_cancel_whose_callback_has_not_run_when_the_sweep_counts_is_counted_once(caplog):
    r = _all_answering(factors=_HeldTopic())
    r.assets["a"] = _asset("ATL", factors=["f1"])
    r.sweep()
    fut = r.factors.futs[0]
    why = ("factors", "delivery_cancelled")
    with caplog.at_level(logging.WARNING):
        # cancel() queues the callback; the loop is not running, so the
        # count of the next sweep runs before it.
        fut.cancel()
        agg._count_unreported_rows()
        assert agg._ROWS_DELIVERY_UNKNOWN == {why: 1}
        _settle(fut, lambda: None)
    assert agg._ROWS_DELIVERY_UNKNOWN == {why: 1}
    assert agg._ROWS_NOT_SENT == {}
    assert len(_unknown_lines(caplog)) == 1


def test_a_failure_whose_callback_has_not_run_when_the_sweep_counts_is_counted_as_not_sent(caplog):
    r = _all_answering(factors=_HeldTopic())
    r.assets["a"] = _asset("ATL", factors=["f1"])
    r.sweep()
    fut = r.factors.futs[0]
    with caplog.at_level(logging.WARNING):
        fut.set_exception(KafkaConnectionError("away"))
        agg._count_unreported_rows()
        assert agg._ROWS_DELIVERY_UNKNOWN == {}
        _settle(fut, lambda: None)
    assert agg._ROWS_DELIVERY_UNKNOWN == {}
    assert agg._ROWS_NOT_SENT == {("factors", "KafkaConnectionError"): 1}


def test_a_row_counted_at_the_next_sweep_that_arrives_later_stays_counted(caplog):
    r = _all_answering(factors=_HeldTopic())
    r.assets["a"] = _asset("ATL", factors=["f1"])
    r.sweep()
    with caplog.at_level(logging.WARNING):
        r.sweep()
        _settle(r.factors.futs[0],
                lambda: r.factors.futs[0].set_result(None))
    assert agg._ROWS_DELIVERY_UNKNOWN == {
        ("factors", "delivery_not_reported_by_next_sweep"): 1}
    assert agg._ROWS_NOT_SENT == {}
    assert len(_unknown_lines(caplog)) == 1 and _not_sent_lines(caplog) == []


def _retire(out, **kw):
    from google.protobuf.timestamp_pb2 import Timestamp
    other = _Topic()
    args = dict(region_id=REGION, stream="factors", cls="ATL",
                now_ts=Timestamp(seconds=1), out_fleet_summary=other,
                out_top_factors=out, out_wear_trends=other)
    args.update(kw)
    return agg._send_retirement(**args)


def test_a_retirement_whose_delivery_fails_afterwards_is_counted_as_not_sent(caplog):
    out = _HeldTopic()

    async def go():
        await _retire(out)
        out.futs[0].set_exception(MessageSizeTooLargeError())
        await asyncio.sleep(0)
        await asyncio.sleep(0)

    with caplog.at_level(logging.WARNING):
        asyncio.new_event_loop().run_until_complete(go())
    assert agg._ROWS_NOT_SENT == {("factors", "MessageSizeTooLargeError"): 1}
    lines = _not_sent_lines(caplog)
    assert len(lines) == 1
    assert "factors row for class ATL not sent" in lines[0]
    assert "0 entries" in lines[0]


def test_a_retirement_still_pending_at_the_next_sweep_is_counted_as_unknown(caplog):
    out = _HeldTopic()

    async def go():
        await _retire(out)
        agg._count_unreported_rows()

    with caplog.at_level(logging.WARNING):
        asyncio.new_event_loop().run_until_complete(go())
    assert agg._ROWS_DELIVERY_UNKNOWN == {
        ("factors", "delivery_not_reported_by_next_sweep"): 1}
    assert agg._ROWS_NOT_SENT == {}
    assert len(_unknown_lines(caplog)) == 1


def test_a_retirement_the_producer_refuses_still_ends_the_sweep():
    class _Refuse(_Topic):
        async def send(self, key, value):
            raise ProducerSendError("refused")

    r = _Rig()
    r.assets["a"] = _asset("ATL", factors=["f1"])
    r.sweep()
    del r.assets["a"]
    r.factors = _Refuse()
    with pytest.raises(ProducerSendError):
        r.sweep()
    assert agg._ROWS_NOT_SENT == {}


def test_every_row_of_a_send_with_nothing_to_watch_is_reported_as_unknown(caplog):
    r = _Rig()
    r.assets["a"] = _asset("ATL", factors=["f1"], wear=["engine"])
    with caplog.at_level(logging.WARNING):
        r.sweep()
    lines = [r_.getMessage() for r_ in caplog.records
             if r_.levelno == logging.WARNING]
    for stream in ("fleet", "factors", "wear"):
        mine = [x for x in lines if f"{stream} row for class" in x]
        assert len(mine) == 1, stream
        assert "delivery unknown" in mine[0] and "no_delivery_report" in mine[0]
