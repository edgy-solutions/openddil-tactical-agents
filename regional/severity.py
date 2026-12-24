"""Pure-function severity-bucket assignment for the region-fleet-summary
aggregator. Kept separate from Faust glue so the rules are unit-testable
and can be reviewed against the §B recipe in isolation.

ADR-0023 Phase 6b §B. Bucket assignment is the WORST of an asset's
logistics severity and its cm-state derived severity. Sources:

  asset-logistics-status   — AssetLogisticsStatusUpdate.status.overall_severity
                              (openddil.logistics.v1.LogisticsSeverity)
  asset-cm-state           — JSON envelope, top-level overall_status
                              (openddil.configuration.v1.am.ConfigurationStatus)
                              + lifecycle (am.Lifecycle)

The integer values of each enum are stable and well-known; we keep the
mapping in this file rather than importing the proto modules to keep
the severity rule independent of proto regeneration timing (the rule
predates and outlasts any individual proto change).

2026-07-14: CM-status contribution capped at DEGRADED per ADR-0026 (CM
and operational state are orthogonal axes). Previously CM_NMC mapped to
non_operational and CM_MAJOR mapped to critical, which combined with
worse_bucket() to drag a functionally-green asset into the operational
non_operational / critical fleet-summary counts based purely on records
compliance. Same class of violation the fusion _eval_cm_state fix
addresses at the maintainer tier; this fix restores ADR-0026 consistency
at the regional tier so maintainer / regional / HQ agree about the
same asset. Lifecycle mappings unchanged: DECOMMISSIONED is genuinely
non-operational (asset retired from service, not a CM records claim);
STALE is genuinely degraded (observability gap).
"""
from __future__ import annotations

from typing import Literal

Bucket = Literal["nominal", "degraded", "critical", "non_operational"]

# LogisticsSeverity enum values (from logistics_status.proto)
_LOG_OK = 1
_LOG_DEGRADED = 2
_LOG_CRITICAL = 3
_LOG_NON_OPERATIONAL = 4

# ConfigurationStatus enum values (from as_maintained.proto)
_CM_IN_COMPLIANCE = 1
_CM_MINOR = 2
_CM_MAJOR = 3
_CM_NMC = 4

# Lifecycle enum values (from as_maintained.proto)
_LC_REGISTERED = 1
_LC_ACTIVE = 2
_LC_STALE = 3
_LC_DECOMMISSIONED = 4

# ConfigurationDiscrepancyState enum values (from logistics_status.proto)
_CDS_NONE = 1
_CDS_OPERATIONALLY_GREEN = 2
_CDS_WITH_OTHER_FACTORS = 3

# Rank order — higher index = worse bucket. Used to combine logistics and
# cm-state buckets via max-by-rank.
_BUCKET_RANK = {
    "nominal": 0,
    "degraded": 1,
    "critical": 2,
    "non_operational": 3,
}


def bucket_from_logistics_severity(severity: int) -> Bucket:
    if severity == _LOG_NON_OPERATIONAL:
        return "non_operational"
    if severity == _LOG_CRITICAL:
        return "critical"
    if severity == _LOG_DEGRADED:
        return "degraded"
    return "nominal"


def bucket_from_cm_state(overall_status: int, lifecycle: int) -> Bucket:
    # Lifecycle DECOMMISSIONED still dominates -- a decommissioned asset
    # is genuinely non-operational (retired from service, not a records
    # claim). Lifecycle STALE stays at degraded (observability gap).
    #
    # ADR-0026: CM overall_status contribution capped at DEGRADED. Both
    # CM_NMC and CM_MAJOR now emit degraded so a CM-only failure on a
    # functionally-green asset never lands in critical / non_operational
    # buckets via this path. The disagreement between CM and operational
    # posture stays visible via the ConstrainingFactor list on the
    # per-asset drill-in; the rollup counts reflect functional severity.
    # Because of the cap, the degraded bucket alone cannot tell an asset
    # degraded only by its configuration records from one degraded in
    # operation; the fleet summary counts the first kind beside the
    # buckets (see counts_as_configuration_operationally_green).
    if lifecycle == _LC_DECOMMISSIONED:
        return "non_operational"
    if overall_status == _CM_NMC:
        return "degraded"
    if overall_status == _CM_MAJOR:
        return "degraded"
    if overall_status == _CM_MINOR or lifecycle == _LC_STALE:
        return "degraded"
    return "nominal"


def counts_as_configuration_operationally_green(
        configuration_discrepancy: int, lifecycle: int) -> bool:
    """Whether an asset counts in the fleet summary's
    configuration_discrepancy_operationally_green (ADR-0035 IH-2, amended
    2026-12-24).

    The state comes from fusion, on the asset's latest logistics status:
    OPERATIONALLY_GREEN means the configuration factor is the only factor
    there that is not OK. The count sits beside the buckets, not in place
    of one. A decommissioned asset is not counted: its bucket is
    non_operational, so it is not green in operation. An unset state (a
    fusion that predates the field, or no logistics status yet) is not
    counted. So the count reads 0 both when no asset is green and when
    the statuses carry no state at all (a fusion that predates the state,
    or one that could not judge it); the count alone cannot tell the two
    apart. The second count, configuration_discrepancy_state_unknown (see
    counts_as_configuration_state_unknown), does.
    No waiver is claimed.
    """
    if lifecycle == _LC_DECOMMISSIONED:
        return False
    return configuration_discrepancy == _CDS_OPERATIONALLY_GREEN


def counts_as_configuration_state_unknown(configuration_discrepancy: int) -> bool:
    """Whether an asset counts in the fleet summary's
    configuration_discrepancy_state_unknown (ADR-0035 IH-2, amended
    2026-12-24).

    The count is of assets whose configuration-discrepancy state is not
    known. The state is known when it is one of NONE, OPERATIONALLY_GREEN
    or WITH_OTHER_FACTORS. Anything else is unknown: 0, which is an unset
    field, an UNSPECIFIED state, or no logistics status yet, and any
    value this aggregator does not recognise, because it cannot say what
    that value means. The rule takes no lifecycle: a decommissioned asset
    whose state is not known is counted, and one whose state is known is
    not. The count sits beside the buckets, not in place of one.
    """
    return configuration_discrepancy not in (
        _CDS_NONE, _CDS_OPERATIONALLY_GREEN, _CDS_WITH_OTHER_FACTORS)


def worse_bucket(a: Bucket, b: Bucket) -> Bucket:
    """Return whichever bucket is worse (higher rank). Used to combine
    per-asset buckets from logistics and cm-state into the asset's final
    bucket."""
    return a if _BUCKET_RANK[a] >= _BUCKET_RANK[b] else b
