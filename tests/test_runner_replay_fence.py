"""At-least-once redelivery must not fold a record twice.

Faust may write the changelog record for input offset k before the input
offset is committed; after a crash the Table holds the state after k and the
stream resumes at j+1 <= k. The runner keeps the input (partition, offset) in
the same changelog record as the state and skips what the record already
covers. The tests drive Wiring and the generated record class as the agent
does, with a dumps/loads round trip standing in for the changelog."""
from __future__ import annotations

import random

import pytest
from openddil.telemetry.v1 import telemetry_pb2 as pb

from algorithm_runtime import runner
from unit_helpers import make_thermal, make_wear

PARTITION = 3


@pytest.fixture(autouse=True)
def edge_id(monkeypatch):
    monkeypatch.setenv("OPENDDIL_EDGE_ID", "edge-tst")


def wear_event(asset, pos, pitch_deg):
    e = pb.EntityTelemetryEvent()
    e.asset.asset_id = asset
    e.kinematics.position.ecef.x.value = pos[0]
    e.kinematics.position.ecef.y.value = pos[1]
    e.kinematics.position.ecef.z.value = pos[2]
    e.kinematics.position.ecef.x.unit = "m"
    e.kinematics.attitude.euler.pitch.value = pitch_deg
    e.kinematics.attitude.euler.pitch.unit = "deg"
    e.kinematics.attitude.euler.roll.value = pitch_deg / 2
    e.kinematics.attitude.euler.roll.unit = "deg"
    return e.SerializeToString()


def thermal_event(asset, kelvin):
    e = pb.EntityTelemetryEvent()
    e.asset.asset_id = asset
    e.sustainment.thermal.component_temperature.value = kelvin
    e.sustainment.thermal.component_temperature.unit = "K"
    e.sustainment.thermal.ambient_temperature.value = 290.0
    e.sustainment.thermal.ambient_temperature.unit = "K"
    return e.SerializeToString()


class Agent:
    """The durable branch of the runner's agent, with a dict for the Table."""

    def __init__(self, unit, decl):
        self.decl = decl
        self.cls = runner.make_record_class(decl)
        self.names = [f.name for f in decl.state_fields if f.persistence != "memory"]
        self.wiring = runner.Wiring(unit, decl, lambda _a: None, {})
        self.table: dict[str, bytes] = {}      # asset -> changelog value

    def feed(self, asset, raw, offset):
        value = self.table.get(asset)
        rec = self.cls.loads(value, serializer="json") if value is not None else None
        state = {n: getattr(rec, n) for n in self.names + list(runner.FENCE_FIELDS)} if rec is not None else None
        new_state, sends = self.wiring.process(raw, 0, state, position=(PARTITION, offset))
        if new_state is not None:
            self.table[asset] = self.cls(**new_state).dumps()
        return sends

    def values(self, asset, *names):
        rec = self.cls.loads(self.table[asset], serializer="json")
        return tuple(getattr(rec, n) for n in names)


def wear_records():
    rng = random.Random(11)
    pos = {"a": [6_371_000.0, 0.0, 0.0], "b": [6_371_500.0, 900.0, 40.0]}
    out = []
    for offset in range(1, 15):
        asset = "ab"[offset % 2]
        for k in range(3):
            pos[asset][k] += rng.uniform(-900.0, 900.0)
        out.append((asset, wear_event(asset, pos[asset], rng.uniform(-30.0, 30.0)), offset))
    return out


WEAR_FIELDS = ("cumulative_distance_m", "terrain_integral_deg_km")


def test_wear_replayed_from_a_restored_table_equals_one_straight_pass():
    records = wear_records()
    straight = Agent(*make_wear())
    for rec in records:
        straight.feed(*rec)
    # State as the changelog holds it after record 10; the stream resumes at 6.
    crashed = Agent(*make_wear())
    for rec in records[:10]:
        crashed.feed(*rec)
    restored = Agent(*make_wear())
    restored.table = dict(crashed.table)
    skipped_before = restored.wiring.counters.get("replayed_record_skipped", 0)
    for rec in records[5:]:
        restored.feed(*rec)
    for asset in "ab":
        assert restored.values(asset, *WEAR_FIELDS) == straight.values(asset, *WEAR_FIELDS)
        assert straight.values(asset, *WEAR_FIELDS)[0] > 0.0
    assert restored.wiring.counters.get("replayed_record_skipped", 0) - skipped_before == 5


def test_a_fenced_record_sends_nothing_and_changes_nothing():
    records = wear_records()
    agent = Agent(*make_wear())
    for rec in records:
        agent.feed(*rec)
    before = dict(agent.table)
    for rec in records[-4:]:
        assert agent.feed(*rec) == []
    assert agent.table == before


def test_thermal_replayed_from_a_restored_table_equals_one_straight_pass():
    rng = random.Random(5)
    records = [("t", thermal_event("t", 300.0 + rng.uniform(0, 80)), o) for o in range(1, 15)]
    straight = Agent(*make_thermal())
    for rec in records:
        straight.feed(*rec)
    crashed = Agent(*make_thermal())
    for rec in records[:10]:
        crashed.feed(*rec)
    restored = Agent(*make_thermal())
    restored.table = dict(crashed.table)
    for rec in records[5:]:
        restored.feed(*rec)
    names = ("last_temp_k", "temp_ewma_k")
    assert restored.values("t", *names) == straight.values("t", *names)


# --- the outputs a skipped replay does not resend -------------------------------------
SENDS = "runner_input_sends"


def first_record_with_sends(records, agent_factory):
    """(agent after feeding up to it, record, n) for the first record that sent."""
    agent = agent_factory()
    for rec in records:
        n = len(agent.feed(*rec))
        if n > 0:
            return agent, rec, n
    raise AssertionError("no record produced a send")


def test_a_durable_record_stores_how_many_sends_it_produced():
    agent, rec, n = first_record_with_sends(thermal_records(), lambda: Agent(*make_thermal()))
    assert n > 0
    assert agent.values(rec[0], SENDS) == (n,)


def test_redelivering_a_record_with_sends_counts_them_as_not_resent(caplog):
    agent, rec, n = first_record_with_sends(thermal_records(), lambda: Agent(*make_thermal()))
    before = dict(agent.table)
    caplog.clear()
    with caplog.at_level("WARNING"):
        assert agent.feed(*rec) == []
    assert agent.table == before
    assert agent.wiring.counters["replayed_record_skipped"] == 1
    assert agent.wiring.counters[runner.REPLAYED_OUTPUTS_COUNTER] == n
    assert runner.REPLAYED_OUTPUTS_COUNTER == "replayed_outputs_not_resent"
    lines = [r.getMessage() for r in caplog.records]
    assert any("counter replayed_record_skipped=1" in m for m in lines)
    assert any(f"counter replayed_outputs_not_resent={n}" in m for m in lines)


def test_redelivering_a_record_with_no_sends_counts_zero_outputs(caplog):
    agent = Agent(*make_thermal())
    rec = None
    for candidate in thermal_records():
        if agent.feed(*candidate) == []:
            rec = candidate
            break
    assert rec is not None, "no record without sends"
    assert agent.values(rec[0], SENDS) == (0,)
    caplog.clear()
    with caplog.at_level("WARNING"):
        assert agent.feed(*rec) == []
    assert agent.wiring.counters["replayed_record_skipped"] == 1
    assert runner.REPLAYED_OUTPUTS_COUNTER not in agent.wiring.counters
    assert runner.REPLAYED_OUTPUTS_UNKNOWN_COUNTER not in agent.wiring.counters
    lines = [r.getMessage() for r in caplog.records]
    assert any("counter replayed_record_skipped=1" in m for m in lines)
    assert not any("replayed_outputs" in m for m in lines)


def test_an_old_record_without_the_send_count_counts_unknown():
    agent, rec, n = first_record_with_sends(thermal_records(), lambda: Agent(*make_thermal()))
    stored = agent.cls.loads(agent.table[rec[0]], serializer="json")
    old = {name: getattr(stored, name) for name in agent.names + list(runner.FENCE_FIELDS)}
    old[SENDS] = None
    agent.table[rec[0]] = agent.cls(**old).dumps()
    assert agent.feed(*rec) == []
    assert agent.wiring.counters["replayed_record_skipped"] == 1
    assert agent.wiring.counters[runner.REPLAYED_OUTPUTS_UNKNOWN_COUNTER] == 1
    assert runner.REPLAYED_OUTPUTS_COUNTER not in agent.wiring.counters


def _crash_window(records, k):
    """Crash after record k, restore, redeliver k-2..k. Returns (restored, table before)."""
    crashed = Agent(*make_thermal())
    for rec in records[:k + 1]:
        crashed.feed(*rec)
    restored = Agent(*make_thermal())
    restored.table = dict(crashed.table)
    before = dict(restored.table)
    for rec in records[k - 2:k + 1]:
        assert restored.feed(*rec) == []
        assert restored.table == before
    return restored


def _thermal_send_counts(records):
    straight = Agent(*make_thermal())
    return [len(straight.feed(*rec)) for rec in records]


def test_a_crash_window_of_one_asset_counts_only_the_fence_records_sends():
    records = thermal_records()
    counts = _thermal_send_counts(records)
    ks = [i for i in range(2, len(records)) if counts[i] > 0]
    assert ks, "no record from index 2 on sent an output"
    k = ks[0]
    restored = _crash_window(records, k)
    c = restored.wiring.counters
    # Three skips of one asset: the fence record's sends are counted once, not three times.
    assert c["replayed_record_skipped"] == 3
    assert c[runner.REPLAYED_OUTPUTS_COUNTER] == counts[k]
    assert c[runner.REPLAYED_OUTPUTS_UNKNOWN_COUNTER] == 2


def test_a_crash_window_below_the_fence_of_a_record_with_no_sends_adds_nothing_known():
    records = thermal_records()
    counts = _thermal_send_counts(records)
    ks = [i for i in range(2, len(records)) if counts[i] == 0]
    assert ks, "no record from index 2 on sent nothing"
    restored = _crash_window(records, ks[0])
    c = restored.wiring.counters
    assert c["replayed_record_skipped"] == 3
    assert runner.REPLAYED_OUTPUTS_COUNTER not in c
    assert c[runner.REPLAYED_OUTPUTS_UNKNOWN_COUNTER] == 2


def test_a_two_asset_crash_window_counts_each_assets_fence_record_once():
    records = wear_records()
    straight = Agent(*make_wear())
    counts = [len(straight.feed(*rec)) for rec in records]
    crashed = Agent(*make_wear())
    for rec in records[:10]:
        crashed.feed(*rec)
    restored = Agent(*make_wear())
    restored.table = dict(crashed.table)
    for rec in records[5:]:
        restored.feed(*rec)
    fence = {}
    for i, rec in enumerate(records[:10]):
        fence[rec[0]] = i
    expected_known = sum(counts[i] for i in fence.values())
    expected_unknown = sum(1 for i in range(5, 10) if i not in fence.values())
    c = restored.wiring.counters
    assert c["replayed_record_skipped"] == 5
    if expected_known:
        assert c[runner.REPLAYED_OUTPUTS_COUNTER] == expected_known
    else:
        assert runner.REPLAYED_OUTPUTS_COUNTER not in c
    assert c[runner.REPLAYED_OUTPUTS_UNKNOWN_COUNTER] == expected_unknown
    for asset in "ab":
        assert restored.values(asset, *WEAR_FIELDS) == straight.values(asset, *WEAR_FIELDS)


def test_the_reserved_fields_end_with_the_send_count():
    from algorithm_runtime import declaration
    assert declaration.RESERVED_STATE_FIELDS[2] == SENDS
    # The declaration's refusal of a state field with this name is in
    # test_algorithm_declaration.py.


def thermal_records():
    rng = random.Random(5)
    return [("t", thermal_event("t", 300.0 + rng.uniform(0, 80)), o) for o in range(1, 15)]
