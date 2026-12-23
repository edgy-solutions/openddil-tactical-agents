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


def test_an_offset_on_one_partition_does_not_fence_another_partition():
    unit, decl = make_wear()
    cls = runner.make_record_class(decl)
    wiring = runner.Wiring(unit, decl, lambda _a: None, {})
    raw = wear_event("a", [6_371_000.0, 0.0, 0.0], 1.0)
    state, _ = wiring.process(raw, 0, None, position=(0, 100))
    assert state is not None
    rec = cls(**state)
    names = [f.name for f in decl.state_fields if f.persistence != "memory"] + list(runner.FENCE_FIELDS)
    stored = {n: getattr(rec, n) for n in names}
    # Offset 7 on partition 1 is below the stored 100 but is not on partition 0.
    other, _ = wiring.process(raw, 0, stored, position=(1, 7))
    assert other is not None
    assert (other[runner.FENCE_FIELDS[0]], other[runner.FENCE_FIELDS[1]]) == (1, 7)
    assert wiring.counters.get("replayed_record_skipped", 0) == 0
    # The same partition and a lower offset is fenced.
    assert wiring.process(raw, 0, stored, position=(0, 100)) == (None, [])
    assert wiring.counters["replayed_record_skipped"] == 1


def test_old_code_reading_a_new_changelog_value():
    """The build before the fence has a record class without the two fields.
    Result pinned here: faust's Record takes the two unknown keys without
    error, so a rollback reads a new value and drops the fence on its next write."""
    _unit, decl = make_wear()
    new_cls = runner.make_record_class(decl)
    value = new_cls(cumulative_distance_m=12.5, runner_input_partition=3, runner_input_offset=9).dumps()
    saved = runner.FENCE_FIELDS
    try:
        runner.FENCE_FIELDS = ()
        old_cls = runner.make_record_class(decl)
    finally:
        runner.FENCE_FIELDS = saved
    assert "runner_input_offset" not in [f for f in old_cls._options.fields]
    old = old_cls.loads(value, serializer="json")
    assert old.cumulative_distance_m == 12.5
    assert b"runner_input_offset" not in old.dumps()
