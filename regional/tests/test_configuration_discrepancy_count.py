"""ADR-0035 IH-2 (amended 2026-12-24): the fleet summary's
configuration_discrepancy_operationally_green count.

The configuration status's share of the bucket is capped at degraded, so
the degraded bucket alone cannot tell an asset degraded only by its
configuration records from one degraded in operation. The count sits
beside the buckets: each counted asset is still in its bucket, and
asset_count is unchanged. No waiver is claimed.

Offline: fake topics record sends; a dict stands in for the Table.

Run with: pytest regional/tests/test_configuration_discrepancy_count.py -v
"""
from __future__ import annotations

import asyncio

import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from openddil.logistics.v1 import logistics_status_pb2 as lpb
from openddil.regional.v1 import region_fleet_summary_pb2 as fs_pb
from openddil.regional.v1 import regional_aggregator_input_pb2 as inp_pb

import aggregator_app as agg
import severity

REGION = "region-east"

# as_maintained.proto values, as severity.py keeps them.
CM_MINOR, CM_MAJOR, CM_NMC = 2, 3, 4
LC_ACTIVE, LC_DECOMMISSIONED = 2, 4

NONE = lpb.CONFIGURATION_DISCREPANCY_STATE_NONE
GREEN = lpb.CONFIGURATION_DISCREPANCY_STATE_OPERATIONALLY_GREEN
WITH_OTHERS = lpb.CONFIGURATION_DISCREPANCY_STATE_WITH_OTHER_FACTORS
UNSET = lpb.CONFIGURATION_DISCREPANCY_STATE_UNSPECIFIED


class _Table(dict):
    def __missing__(self, key):
        return agg.AssetState()


class _Topic:
    def __init__(self):
        self.sent = []

    async def send(self, *, key, value):
        self.sent.append((key, value))


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _fleet(snapshot) -> fs_pb.RegionFleetSummary:
    fs, tf, wt = _Topic(), _Topic(), _Topic()
    _run(agg._emit_class(
        region_id=REGION, cls="", snapshot=list(snapshot), now_ts=Timestamp(),
        out_fleet_summary=fs, out_top_factors=tf, out_wear_trends=wt,
    ))
    assert len(fs.sent) == 1
    msg = fs_pb.RegionFleetSummary()
    msg.ParseFromString(fs.sent[0][1])
    return msg


def _logistics_envelope(asset_id: str, severity_value: int, state: int,
                        factors=()) -> inp_pb.RegionalAggregatorInput:
    upd = lpb.AssetLogisticsStatusUpdate()
    upd.status.asset_id = asset_id
    upd.status.overall_severity = severity_value
    upd.status.configuration_discrepancy = state
    for factor_id, sev in factors:
        upd.status.constraining_factors.add(factor_id=factor_id, severity=sev)
    env = inp_pb.RegionalAggregatorInput(
        source_edge_id="edge-01", region_id=REGION, asset_id=asset_id,
    )
    env.logistics_status.CopyFrom(upd)
    return env


# ---------------------------------------------------------------------------
# The pure rule, and the cap site it sits beside.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("state,lifecycle,want", [
    (GREEN, LC_ACTIVE, True),
    (GREEN, 0, True),
    (GREEN, LC_DECOMMISSIONED, False),
    (WITH_OTHERS, LC_ACTIVE, False),
    (NONE, LC_ACTIVE, False),
    (UNSET, LC_ACTIVE, False),
])
def test_counts_as_configuration_operationally_green(state, lifecycle, want):
    assert severity.counts_as_configuration_operationally_green(state, lifecycle) is want


def test_the_rule_reads_the_proto_value_it_names():
    # severity.py keeps enum values as ints so the rule does not import the
    # protos; this pins that int to the generated enum.
    assert severity._CDS_OPERATIONALLY_GREEN == GREEN


@pytest.mark.parametrize("cm_status", [CM_MAJOR, CM_NMC])
def test_the_cap_still_puts_a_configuration_discrepancy_in_degraded(cm_status):
    assert severity.bucket_from_cm_state(cm_status, LC_ACTIVE) == "degraded"


# ---------------------------------------------------------------------------
# The logistics update carries the state onto the asset.
# ---------------------------------------------------------------------------
def test_logistics_update_carries_the_state_and_the_latest_wins():
    table = _Table()
    _run(agg._dispatch_envelope(_logistics_envelope(
        "a1", lpb.LOGISTICS_SEVERITY_DEGRADED, GREEN,
        [("cm.overall_status", lpb.LOGISTICS_SEVERITY_DEGRADED)]), table))
    assert table["a1"].configuration_discrepancy == GREEN
    assert _fleet(table.items()).configuration_discrepancy_operationally_green == 1

    _run(agg._dispatch_envelope(_logistics_envelope(
        "a1", lpb.LOGISTICS_SEVERITY_CRITICAL, WITH_OTHERS,
        [("cm.overall_status", lpb.LOGISTICS_SEVERITY_DEGRADED),
         ("fuel", lpb.LOGISTICS_SEVERITY_CRITICAL)]), table))
    assert table["a1"].configuration_discrepancy == WITH_OTHERS
    assert _fleet(table.items()).configuration_discrepancy_operationally_green == 0


def test_a_status_from_a_fusion_without_the_field_is_not_counted():
    table = _Table()
    _run(agg._dispatch_envelope(_logistics_envelope(
        "a1", lpb.LOGISTICS_SEVERITY_DEGRADED, UNSET,
        [("cm.overall_status", lpb.LOGISTICS_SEVERITY_DEGRADED)]), table))
    msg = _fleet(table.items())
    assert msg.degraded == 1
    assert msg.configuration_discrepancy_operationally_green == 0


def test_a_later_status_without_the_field_overwrites_green_with_unset():
    # The latest status wins, the field included: a status that does not
    # carry the field sets the stored value back to 0, so a green read
    # from an earlier status is not kept past it.
    table = _Table()
    _run(agg._dispatch_envelope(_logistics_envelope(
        "a1", lpb.LOGISTICS_SEVERITY_DEGRADED, GREEN,
        [("cm.overall_status", lpb.LOGISTICS_SEVERITY_DEGRADED)]), table))
    assert _fleet(table.items()).configuration_discrepancy_operationally_green == 1

    _run(agg._dispatch_envelope(_logistics_envelope(
        "a1", lpb.LOGISTICS_SEVERITY_DEGRADED, UNSET,
        [("cm.overall_status", lpb.LOGISTICS_SEVERITY_DEGRADED)]), table))
    assert table["a1"].configuration_discrepancy == 0
    msg = _fleet(table.items())
    assert msg.degraded == 1
    assert msg.configuration_discrepancy_operationally_green == 0


@pytest.mark.parametrize("cm_status", [CM_MAJOR, CM_NMC])
def test_unspecified_with_a_configuration_factor_is_not_counted(cm_status):
    # Fusion sends UNSPECIFIED when it cannot judge every input, such as
    # an unknown configuration status or telemetry with no sample time,
    # even with the configuration factor at degraded. Regional does not
    # infer green from its own configuration view: the asset is degraded
    # and not counted.
    table = _Table()
    _run(agg._dispatch_envelope(_logistics_envelope(
        "a1", lpb.LOGISTICS_SEVERITY_DEGRADED, UNSET,
        [("cm.overall_status", lpb.LOGISTICS_SEVERITY_DEGRADED)]), table))
    _run(agg._apply_cm_state(
        {"asset_id": "a1", "overall_status": cm_status, "lifecycle": LC_ACTIVE},
        table))
    assert table["a1"].cm_overall_status == cm_status
    msg = _fleet(table.items())
    assert msg.degraded == 1
    assert msg.configuration_discrepancy_operationally_green == 0


def test_a_stored_state_from_before_the_field_reads_as_unset():
    stored = agg.AssetState.from_data({"logistics_severity": 2, "cm_overall_status": CM_NMC})
    assert stored.configuration_discrepancy == 0


# ---------------------------------------------------------------------------
# The count on the fleet summary: beside the buckets, not a fifth one.
# ---------------------------------------------------------------------------
def test_the_count_sits_beside_the_buckets():
    snapshot = [
        # Configuration only: degraded, and counted.
        ("green", agg.AssetState(
            logistics_severity=lpb.LOGISTICS_SEVERITY_DEGRADED,
            logistics_factors=[("cm.overall_status", "DEGRADED")],
            configuration_discrepancy=GREEN,
            cm_overall_status=CM_NMC, cm_lifecycle=LC_ACTIVE)),
        # Configuration and fuel: critical, not counted.
        ("others", agg.AssetState(
            logistics_severity=lpb.LOGISTICS_SEVERITY_CRITICAL,
            logistics_factors=[("cm.overall_status", "DEGRADED"), ("fuel", "CRITICAL")],
            configuration_discrepancy=WITH_OTHERS,
            cm_overall_status=CM_MAJOR, cm_lifecycle=LC_ACTIVE)),
        # A minor discrepancy is degraded and not counted.
        ("minor", agg.AssetState(
            logistics_severity=lpb.LOGISTICS_SEVERITY_OK,
            configuration_discrepancy=NONE,
            cm_overall_status=CM_MINOR, cm_lifecycle=LC_ACTIVE)),
        ("nominal", agg.AssetState(
            logistics_severity=lpb.LOGISTICS_SEVERITY_OK,
            configuration_discrepancy=NONE)),
        # Terminal: in its own column, never counted.
        ("destroyed", agg.AssetState(
            logistics_severity=lpb.LOGISTICS_SEVERITY_DEGRADED,
            configuration_discrepancy=GREEN,
            cm_overall_status=CM_NMC, cm_lifecycle=LC_ACTIVE,
            operational_status="destroyed")),
        # Decommissioned: non_operational, never counted.
        ("decommissioned", agg.AssetState(
            logistics_severity=lpb.LOGISTICS_SEVERITY_DEGRADED,
            configuration_discrepancy=GREEN,
            cm_overall_status=CM_NMC, cm_lifecycle=LC_DECOMMISSIONED)),
    ]
    msg = _fleet(snapshot)
    assert msg.HasField("configuration_discrepancy_operationally_green")
    assert msg.configuration_discrepancy_operationally_green == 1
    assert (msg.nominal, msg.degraded, msg.critical, msg.non_operational) == (1, 2, 1, 1)
    assert msg.destroyed == 1
    assert msg.asset_count == 6
    assert msg.asset_count == (msg.nominal + msg.degraded + msg.critical
                               + msg.non_operational + msg.destroyed
                               + msg.deactivated + msg.removed)


def test_the_count_is_set_when_it_is_zero():
    # Set, so a reader can tell "counted, none" from an aggregator that
    # predates the field.
    msg = _fleet([("nominal", agg.AssetState(logistics_severity=lpb.LOGISTICS_SEVERITY_OK))])
    assert msg.HasField("configuration_discrepancy_operationally_green")
    assert msg.configuration_discrepancy_operationally_green == 0


def test_a_region_whose_statuses_carry_no_state_reads_zero_like_none_green():
    # The limit of the green count: when fusion sends no state, the count
    # reads 0, the same as a region where no asset is green. The count
    # alone cannot tell the two apart; the unknown count does, and only a
    # field left unset (an aggregator that predates it) reads "not
    # counted".
    def _region(state):
        table = _Table()
        for asset_id, cm_status in (("a1", CM_NMC), ("a2", CM_MAJOR)):
            _run(agg._dispatch_envelope(_logistics_envelope(
                asset_id, lpb.LOGISTICS_SEVERITY_DEGRADED, state,
                [("cm.overall_status", lpb.LOGISTICS_SEVERITY_DEGRADED)]), table))
            _run(agg._apply_cm_state(
                {"asset_id": asset_id, "overall_status": cm_status,
                 "lifecycle": LC_ACTIVE}, table))
        _run(agg._dispatch_envelope(_logistics_envelope(
            "a3", lpb.LOGISTICS_SEVERITY_OK, state), table))
        return _fleet(table.items())

    no_state = _region(UNSET)
    none_green = _region(WITH_OTHERS)
    for msg in (no_state, none_green):
        assert msg.HasField("configuration_discrepancy_operationally_green")
        assert msg.configuration_discrepancy_operationally_green == 0
        assert (msg.nominal, msg.degraded, msg.asset_count) == (1, 2, 3)
    # With the unknown count cleared, the two summaries are equal whole:
    # the green count and every bucket read the same. The unknown count
    # alone tells them apart.
    assert no_state.configuration_discrepancy_state_unknown == 3
    assert none_green.configuration_discrepancy_state_unknown == 0
    for msg in (no_state, none_green):
        msg.ClearField("configuration_discrepancy_state_unknown")
    assert no_state == none_green


def test_a_retired_partial_sets_the_count_to_zero():
    fs, tf, wt = _Topic(), _Topic(), _Topic()
    _run(agg._send_retirement(
        region_id=REGION, stream="fleet", cls="", now_ts=Timestamp(),
        out_fleet_summary=fs, out_top_factors=tf, out_wear_trends=wt,
    ))
    msg = fs_pb.RegionFleetSummary()
    msg.ParseFromString(fs.sent[0][1])
    assert msg.HasField("configuration_discrepancy_operationally_green")
    assert msg.configuration_discrepancy_operationally_green == 0
    assert msg.asset_count == 0


# ---------------------------------------------------------------------------
# The second count: assets whose state is not known.
# ---------------------------------------------------------------------------
def _known_state_pair(msg):
    """Both counts, each checked for presence."""
    assert msg.HasField("configuration_discrepancy_operationally_green")
    assert msg.HasField("configuration_discrepancy_state_unknown")
    return (msg.configuration_discrepancy_operationally_green,
            msg.configuration_discrepancy_state_unknown)


@pytest.mark.parametrize("value,want", [
    (0, True), (1, False), (2, False), (3, False), (4, True), (7, True), (-1, True),
])
def test_counts_as_configuration_state_unknown(value, want):
    assert severity.counts_as_configuration_state_unknown(value) is want


def test_the_rule_reads_the_proto_values_it_names():
    assert severity._CDS_NONE == NONE
    assert severity._CDS_WITH_OTHER_FACTORS == WITH_OTHERS


def test_a_region_whose_statuses_carry_no_state_counts_every_bucketed_asset_unknown():
    table = _Table()
    for asset_id, sev in (("a1", lpb.LOGISTICS_SEVERITY_DEGRADED),
                          ("a2", lpb.LOGISTICS_SEVERITY_DEGRADED),
                          ("a3", lpb.LOGISTICS_SEVERITY_OK)):
        _run(agg._dispatch_envelope(_logistics_envelope(asset_id, sev, UNSET), table))
    msg = _fleet(table.items())
    assert (msg.nominal, msg.degraded, msg.asset_count) == (1, 2, 3)
    assert _known_state_pair(msg) == (0, 3)


def test_a_region_whose_states_are_all_known_and_none_green_reads_zero_unknown():
    # The pair of zeros: the green count is 0 here as in the region above,
    # and the unknown count is what tells the two regions apart.
    table = _Table()
    for asset_id, state in (("a1", NONE), ("a2", WITH_OTHERS), ("a3", NONE)):
        _run(agg._dispatch_envelope(_logistics_envelope(
            asset_id, lpb.LOGISTICS_SEVERITY_OK, state), table))
    msg = _fleet(table.items())
    assert (msg.nominal, msg.asset_count) == (3, 3)
    assert _known_state_pair(msg) == (0, 0)


def test_a_mix_of_states_counts_unknown_and_green_apart():
    table = _Table()
    # No status has arrived for this asset: it carries no state.
    table["unset"] = agg.AssetState(logistics_severity=lpb.LOGISTICS_SEVERITY_DEGRADED)
    for asset_id, sev, state in (
        ("unspecified", lpb.LOGISTICS_SEVERITY_OK, UNSET),
        ("none", lpb.LOGISTICS_SEVERITY_OK, NONE),
        ("green", lpb.LOGISTICS_SEVERITY_DEGRADED, GREEN),
        ("others", lpb.LOGISTICS_SEVERITY_CRITICAL, WITH_OTHERS),
    ):
        _run(agg._dispatch_envelope(_logistics_envelope(asset_id, sev, state), table))
    msg = _fleet(table.items())
    assert (msg.nominal, msg.degraded, msg.critical, msg.non_operational) == (2, 2, 1, 0)
    assert msg.asset_count == 5
    assert _known_state_pair(msg) == (1, 2)


def test_an_unrecognised_state_value_counts_unknown_and_not_green():
    # The envelope takes the value as sent: the enum is open, so the
    # message does not refuse 7 and it reaches the asset's state.
    table = _Table()
    _run(agg._dispatch_envelope(_logistics_envelope(
        "a1", lpb.LOGISTICS_SEVERITY_DEGRADED, 7,
        [("cm.overall_status", lpb.LOGISTICS_SEVERITY_DEGRADED)]), table))
    assert table["a1"].configuration_discrepancy == 7
    msg = _fleet(table.items())
    assert msg.degraded == 1
    assert _known_state_pair(msg) == (0, 1)


def test_a_decommissioned_asset_counts_unknown_only_when_its_state_is_not_known():
    snapshot = [
        ("no-state", agg.AssetState(
            logistics_severity=lpb.LOGISTICS_SEVERITY_OK,
            cm_lifecycle=LC_DECOMMISSIONED)),
        ("known", agg.AssetState(
            logistics_severity=lpb.LOGISTICS_SEVERITY_OK,
            configuration_discrepancy=GREEN, cm_lifecycle=LC_DECOMMISSIONED)),
    ]
    msg = _fleet(snapshot)
    assert (msg.non_operational, msg.asset_count) == (2, 2)
    assert _known_state_pair(msg) == (0, 1)


@pytest.mark.parametrize("terminal", ["destroyed", "deactivated", "removed"])
def test_a_terminal_asset_with_no_state_is_in_neither_count(terminal):
    snapshot = [
        ("terminal", agg.AssetState(operational_status=terminal)),
        ("nominal", agg.AssetState(
            logistics_severity=lpb.LOGISTICS_SEVERITY_OK,
            configuration_discrepancy=NONE)),
    ]
    msg = _fleet(snapshot)
    assert (msg.nominal, msg.asset_count) == (1, 2)
    assert getattr(msg, terminal) == 1
    assert _known_state_pair(msg) == (0, 0)


def test_an_asset_updated_from_no_state_to_a_known_state_leaves_the_count():
    table = _Table()
    _run(agg._dispatch_envelope(_logistics_envelope(
        "a1", lpb.LOGISTICS_SEVERITY_OK, UNSET), table))
    _run(agg._dispatch_envelope(_logistics_envelope(
        "a2", lpb.LOGISTICS_SEVERITY_OK, UNSET), table))
    assert _known_state_pair(_fleet(table.items())) == (0, 2)

    _run(agg._dispatch_envelope(_logistics_envelope(
        "a1", lpb.LOGISTICS_SEVERITY_OK, NONE), table))
    msg = _fleet(table.items())
    assert msg.asset_count == 2
    assert _known_state_pair(msg) == (0, 1)


def test_a_retired_partial_sets_the_unknown_count_to_zero():
    fs, tf, wt = _Topic(), _Topic(), _Topic()
    _run(agg._send_retirement(
        region_id=REGION, stream="fleet", cls="", now_ts=Timestamp(),
        out_fleet_summary=fs, out_top_factors=tf, out_wear_trends=wt,
    ))
    msg = fs_pb.RegionFleetSummary()
    msg.ParseFromString(fs.sent[0][1])
    assert msg.HasField("configuration_discrepancy_state_unknown")
    assert msg.configuration_discrepancy_state_unknown == 0
    assert msg.asset_count == 0
