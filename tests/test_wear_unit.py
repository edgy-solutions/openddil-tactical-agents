"""The wear unit's own tests: the 25 cases of the original engine's two
suites (accumulators, then models), ported to the declared unit with the same
assertions. Known input, known answer (ADR-0020): these check the mechanism
computes its authored formula, not that the coefficients are right."""
from __future__ import annotations

import math

from openddil.telemetry.v1 import telemetry_pb2 as pb

from algorithm_runtime import core, outputs
from unit_helpers import make_wear

SMALL = dict(track_life_total_km=1000.0, engine_life_total_hours=1000.0,
             barrel_life_total_rounds=100, terrain_total_deg_km=1000.0)


def fresh(**fields):
    unit, decl = make_wear(SMALL)
    state = core.default_state(decl)
    state.update(fields)
    return unit, state


def observe(unit, state, ecef, pitch=None, roll=None, t=0):
    sample = {"position_ecef_m": ecef, "sample_time_ns": t}
    if pitch is not None:
        sample["pitch_deg"] = pitch
    if roll is not None:
        sample["roll_deg"] = roll
    unit.step(sample, state)


def derive(unit, state) -> pb.SustainmentMetrics:
    return outputs.build_payload("sustainment", unit.derive(state))


def last_ecef(s):
    return (s["last_ecef_x"], s["last_ecef_y"], s["last_ecef_z"])


# --- accumulators: distance -------------------------------------------------
def test_first_observation_sets_state_no_distance_yet():
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), 0.0, 0.0, 1_000_000_000)
    assert s["cumulative_distance_m"] == 0.0
    assert last_ecef(s) == (0.0, 0.0, 0.0)
    assert s["observed_time_first_ns"] == 1_000_000_000
    assert s["observed_time_last_ns"] == 1_000_000_000


def test_two_observations_along_x_accumulate_segment_length():
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), 0.0, 0.0, 0)
    observe(u, s, (1000.0, 0.0, 0.0), 0.0, 0.0, 1_000_000_000)
    assert s["cumulative_distance_m"] == 1000.0


def test_distance_accumulates_across_segments():
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), 0.0, 0.0, 0)
    observe(u, s, (1000.0, 0.0, 0.0), 0.0, 0.0, 1_000_000_000)
    observe(u, s, (1000.0, 1000.0, 0.0), 0.0, 0.0, 2_000_000_000)
    assert math.isclose(s["cumulative_distance_m"], 2000.0)


def test_distance_is_euclidean_in_3d():
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), 0.0, 0.0, 0)
    observe(u, s, (3.0, 4.0, 12.0), 0.0, 0.0, 1)
    assert math.isclose(s["cumulative_distance_m"], 13.0)


# --- accumulators: observed-time window --------------------------------------
def observed_hours(s):
    return (s["observed_time_last_ns"] - s["observed_time_first_ns"]) / 3_600_000_000_000.0


def test_observed_hours_from_time_window():
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), t=0)
    observe(u, s, (0.0, 0.0, 0.0), t=3_600_000_000_000)  # +1 hour
    assert math.isclose(observed_hours(s), 1.0)


def test_observed_hours_zero_before_any_observation():
    _, s = fresh()
    assert observed_hours(s) == 0.0


def test_observed_time_takes_max_not_blind_overwrite():
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), t=1_000_000_000)
    observe(u, s, (1.0, 0.0, 0.0), t=10_000_000_000)
    observe(u, s, (2.0, 0.0, 0.0), t=5_000_000_000)
    # Window remains [1, 10] — 5 was older than 10 and must not overwrite.
    assert s["observed_time_first_ns"] == 1_000_000_000
    assert s["observed_time_last_ns"] == 10_000_000_000


# --- accumulators: terrain integral -------------------------------------------
def test_terrain_integral_zero_on_flat_segment():
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), 0.0, 0.0, 0)
    observe(u, s, (1000.0, 0.0, 0.0), 0.0, 0.0, 1)
    assert s["terrain_integral_deg_km"] == 0.0


def test_terrain_integral_trapezoidal_over_segment():
    """1 km segment with avg |pitch|+|roll| = 10 -> 10 deg.km."""
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), 10.0, 0.0, 0)
    observe(u, s, (1000.0, 0.0, 0.0), 10.0, 0.0, 1)
    assert math.isclose(s["terrain_integral_deg_km"], 10.0)


def test_terrain_integral_uses_absolute_values():
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), -15.0, 20.0, 0)
    observe(u, s, (2000.0, 0.0, 0.0), -15.0, 20.0, 1)
    assert math.isclose(s["terrain_integral_deg_km"], 70.0)


def test_terrain_integral_skipped_when_attitude_missing():
    """No pitch/roll on either endpoint skips that segment's integral;
    distance still accumulates."""
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), t=0)
    observe(u, s, (1000.0, 0.0, 0.0), 10.0, 10.0, 1)
    assert s["cumulative_distance_m"] == 1000.0
    assert s["terrain_integral_deg_km"] == 0.0


# --- rounds fired (shape only, ADR-0020) ----------------------------------------
def test_record_round_fired_increments_count():
    u, s = fresh()
    u.record_round_fired(s)
    u.record_round_fired(s)
    assert s["rounds_fired"] == 2


# --- models ---------------------------------------------------------------------
def test_empty_state_emits_no_components_but_carries_provenance():
    u, s = fresh()
    sm = derive(u, s)
    assert len(sm.wear.components) == 0
    assert "*" in sm.value_provenance
    assert sm.value_provenance["*"].origin == pb.ORIGIN_DERIVED


def test_track_wear_appears_after_any_distance():
    u, s = fresh(cumulative_distance_m=250_000.0)  # 250 km
    ws = derive(u, s).wear.components["track"]
    assert math.isclose(ws.hours_in_service.value, 250.0)
    assert ws.hours_in_service.unit == "km"
    assert math.isclose(ws.remaining_useful_life.value, 75.0)
    assert ws.remaining_useful_life.unit == "%"
    assert ws.status == pb.WEAR_NOMINAL


def test_track_wear_status_progresses_with_distance():
    for distance_km, expected_status in [
        (600, pb.WEAR_DEGRADED),
        (950, pb.WEAR_SERVICE_DUE),
        (1200, pb.WEAR_CRITICAL),
    ]:
        u, s = fresh(cumulative_distance_m=distance_km * 1000.0)
        assert derive(u, s).wear.components["track"].status == expected_status, distance_km


def test_track_wear_absent_at_zero_distance():
    u, s = fresh()
    assert "track" not in derive(u, s).wear.components


def test_engine_hours_from_observed_window():
    u, s = fresh(observed_time_first_ns=0, observed_time_last_ns=7_200_000_000_000)
    ws = derive(u, s).wear.components["engine"]
    assert math.isclose(ws.hours_in_service.value, 2.0)
    assert ws.hours_in_service.unit == "h"
    assert math.isclose(ws.remaining_useful_life.value, 99.8)
    assert ws.remaining_useful_life.unit == "%"


def test_engine_hours_absent_when_no_time_observed():
    u, s = fresh()
    assert "engine" not in derive(u, s).wear.components


def test_barrel_life_absent_when_no_rounds_fired():
    u, s = fresh(rounds_fired=0)
    assert "barrel" not in derive(u, s).wear.components


def test_barrel_life_emits_after_rounds_fired():
    u, s = fresh(rounds_fired=25)
    ws = derive(u, s).wear.components["barrel"]
    assert ws.cycles.value == 25.0
    assert ws.cycles.unit == "1"
    assert ws.remaining_useful_life.value == 75.0
    assert ws.remaining_useful_life.unit == "%"


def test_barrel_life_critical_past_total():
    u, s = fresh(rounds_fired=150)
    ws = derive(u, s).wear.components["barrel"]
    assert ws.remaining_useful_life.value == 0.0
    assert ws.remaining_useful_life.unit == "%"
    assert ws.status == pb.WEAR_CRITICAL


def test_suspension_absent_at_zero_terrain():
    u, s = fresh()
    assert "suspension" not in derive(u, s).wear.components


def test_suspension_consumes_proportionally():
    u, s = fresh(terrain_integral_deg_km=400.0)
    ws = derive(u, s).wear.components["suspension"]
    assert math.isclose(ws.hours_in_service.value, 400.0)
    assert ws.hours_in_service.unit == "deg.km"
    assert math.isclose(ws.remaining_useful_life.value, 60.0)
    assert ws.remaining_useful_life.unit == "%"
    assert ws.status == pb.WEAR_NOMINAL


def test_value_provenance_wildcard_always_set_when_state_has_anything():
    u, s = fresh(cumulative_distance_m=1000.0)
    vp = derive(u, s).value_provenance["*"]
    assert vp.origin == pb.ORIGIN_DERIVED
    assert vp.confidence == 0.0


def test_no_per_field_provenance_entries_in_phase_5():
    """Only the wildcard is populated; per-field keys arrive at the
    validation phase (ADR-0020)."""
    u, s = fresh(cumulative_distance_m=100_000.0,
                 observed_time_first_ns=0, observed_time_last_ns=3_600_000_000_000)
    assert set(derive(u, s).value_provenance.keys()) == {"*"}


# --- the unit's own output never carries provenance -------------------------------
def test_unit_payload_has_no_value_provenance():
    u, s = fresh(cumulative_distance_m=1000.0)
    assert "value_provenance" not in u.derive(s)


# --- resends, late samples and samples with no time of their own ---------------
S = 1_000_000_000  # one second, in ns
CLOCK = 1_900_000_000 * S  # a wall clock far ahead of the source's own


def step(unit, state, ecef, t, fallback=False):
    return unit.step({"position_ecef_m": ecef, "sample_time_ns": t, "sample_time_fallback": fallback}, state)


def test_resend_after_a_later_sample_adds_no_distance():
    """A sender's resend sits at a new offset, so only the unit can stop it.
    Without the check this reads 400 m: back to the old position and forward."""
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), t=1 * S)
    observe(u, s, (100.0, 0.0, 0.0), t=2 * S)
    observe(u, s, (0.0, 0.0, 0.0), t=1 * S)  # the first sample, sent again
    observe(u, s, (200.0, 0.0, 0.0), t=3 * S)
    assert math.isclose(s["cumulative_distance_m"], 200.0)
    assert last_ecef(s) == (200.0, 0.0, 0.0)


def test_stretch_delivered_again_equals_one_pass():
    track = [((100.0 * i, 10.0 * i, 0.0), 1.0 + i, -2.0 * i, (i + 1) * S) for i in range(7)]
    u, once = fresh()
    for ecef, pitch, roll, t in track:
        observe(u, once, ecef, pitch, roll, t)
    u, again = fresh()
    for ecef, pitch, roll, t in track[:6] + track[2:6] + track[6:]:
        observe(u, again, ecef, pitch, roll, t)
    assert again == once
    assert once["terrain_integral_deg_km"] > 0.0


def test_sample_at_a_counted_time_is_left_out_and_counted():
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), 1.0, 1.0, 1 * S)
    observe(u, s, (100.0, 0.0, 0.0), 1.0, 1.0, 2 * S)
    before = dict(s)
    out = u.step({"position_ecef_m": (150.0, 0.0, 0.0), "pitch_deg": 9.0, "roll_deg": 9.0,
                  "sample_time_ns": 2 * S}, s)
    assert s == before
    assert out["counts"] == {"sample_already_counted": 1}


def test_late_new_sample_is_folded_the_original_way():
    """Its time was never counted, so it is new: dropping it would read wear
    low. It is folded out of order, as the original engine folded it, and
    the window keeps its later end."""
    u, s = fresh()
    observe(u, s, (0.0, 0.0, 0.0), 1.0, 1.0, 5 * S)
    observe(u, s, (100.0, 0.0, 0.0), 2.0, 2.0, 6 * S)
    out = u.step({"position_ecef_m": (-500.0, 40.0, 0.0), "sample_time_ns": 3 * S}, s)
    assert math.isclose(s["cumulative_distance_m"], 100.0 + math.hypot(600.0, 40.0))
    assert last_ecef(s) == (-500.0, 40.0, 0.0)
    assert (s["observed_time_first_ns"], s["observed_time_last_ns"]) == (5 * S, 6 * S)
    assert "counts" not in out


def test_the_list_is_bounded_and_a_resend_further_back_is_folded_again():
    """Pinned as a limit: only the last `resend_memory_samples` times are kept."""
    u, decl = make_wear(dict(SMALL, resend_memory_samples=2))
    s = core.default_state(decl)
    for i in range(1, 5):
        observe(u, s, (100.0 * i, 0.0, 0.0), t=i * S)
    assert s["counted_times"] == f"{3 * S},{4 * S}"
    observe(u, s, (100.0, 0.0, 0.0), t=1 * S)  # resent, but no longer in the list
    assert math.isclose(s["cumulative_distance_m"], 600.0)


def test_first_sample_is_folded_at_any_time():
    u, s = fresh()
    observe(u, s, (5.0, 0.0, 0.0), t=0)
    assert last_ecef(s) == (5.0, 0.0, 0.0)
    assert s["observed_time_first_ns"] == 0 and s["observed_time_last_ns"] == 0


def test_a_sample_with_no_time_of_its_own_never_moves_the_window():
    """Its time is the wall clock. It is folded for distance, skips the check,
    and is counted; the source's own later samples still fold."""
    u, s = fresh()
    step(u, s, (0.0, 0.0, 0.0), 10 * S)
    out = step(u, s, (10.0, 0.0, 0.0), CLOCK, fallback=True)
    assert out["counts"] == {"sample_time_unverifiable": 1}
    assert s["counted_times"] == str(10 * S)
    step(u, s, (20.0, 0.0, 0.0), 11 * S)
    step(u, s, (30.0, 0.0, 0.0), 12 * S)
    assert math.isclose(s["cumulative_distance_m"], 30.0)
    assert (s["observed_time_first_ns"], s["observed_time_last_ns"]) == (10 * S, 12 * S)


def test_samples_with_no_time_first_leave_the_window_to_the_first_real_time():
    u, s = fresh()
    step(u, s, (0.0, 0.0, 0.0), CLOCK, fallback=True)
    step(u, s, (10.0, 0.0, 0.0), CLOCK + S, fallback=True)
    assert (s["observed_time_first_ns"], s["observed_time_last_ns"]) == (0, 0)
    step(u, s, (20.0, 0.0, 0.0), 7 * S)
    step(u, s, (30.0, 0.0, 0.0), 9 * S)
    assert math.isclose(s["cumulative_distance_m"], 30.0)
    assert (s["observed_time_first_ns"], s["observed_time_last_ns"]) == (7 * S, 9 * S)


def test_left_out_sample_still_sends_the_unchanged_sustainment():
    u, s = fresh()
    u.step({"position_ecef_m": (0.0, 0.0, 0.0), "sample_time_ns": 1 * S}, s)
    first = u.step({"position_ecef_m": (100.0, 0.0, 0.0), "sample_time_ns": 2 * S}, s)
    again = u.step({"position_ecef_m": (0.0, 0.0, 0.0), "sample_time_ns": 1 * S}, s)
    assert again["sustainment"] == first["sustainment"]
    assert "counts" not in first


def _event(asset, x, t_ns=None):
    evt = pb.EntityTelemetryEvent()
    evt.asset.asset_id = asset
    pos = evt.kinematics.position
    pos.ecef.x.value, pos.ecef.y.value, pos.ecef.z.value = x, 0.0, 0.0
    if t_ns is not None:
        pos.valid_at.FromNanoseconds(t_ns)
    return evt.SerializeToString()


def test_the_core_counts_what_the_unit_did_and_never_sends_the_counts(monkeypatch):
    monkeypatch.setenv("OPENDDIL_EDGE_ID", "edge-tst")
    u, decl = make_wear(SMALL)
    state, sends, c = core.process_one(u, decl, _event("a-1", 0.0, 1 * S), None)
    assert not c and len(sends) == 1
    state, sends, c = core.process_one(u, decl, _event("a-1", 0.0, 1 * S), state)
    assert c == {"unit.sample_already_counted": 1} and len(sends) == 1
    state, sends, c = core.process_one(u, decl, _event("a-1", 50.0), state)
    assert c == {"sample_time_fallback": 1, "unit.sample_time_unverifiable": 1} and len(sends) == 1
    assert state["observed_time_last_ns"] == 1 * S
    assert [topic for topic, _k, _m in sends] == ["derived-sustainment"]
