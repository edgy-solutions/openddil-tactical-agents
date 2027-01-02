"""A unit's declared `measured.state_bytes_per_asset` is a ceiling: a fresh
measurement over a stand-in recording of the declared shape (the declared
records, assets and rate, seed 3) must not pass it. Only the size is asserted,
never a timing or a memory figure. The durable units are read from the
declarations, not listed here."""
from __future__ import annotations

import base64
import gzip
import random
from pathlib import Path

import pytest
from openddil.telemetry.v1 import telemetry_pb2 as pb

from algorithm_runtime import declaration, replay
from unit_helpers import ROOT

EDGE = {"OPENDDIL_EDGE_ID": "edge-tst", "OPENDDIL_REGION_ID": "region-tst"}
SYNTHETIC = "recorded-timing-synthetic-values"


def _durable_units() -> list[Path]:
    out = []
    for path in sorted((ROOT / "algorithms").glob("*/unit.yaml")):
        decl = declaration.load(path)
        if decl.state_persistence == "durable" and decl.measured is not None:
            out.append(path.parent)
    return out


def stand_in(tmp: Path, n: int, n_assets: int, rate_per_s: float) -> str:
    """n records round-robin over the assets at the declared rate, seed 3. The
    offsets have as many digits as the recorded run's, which the encoded size
    of a durable record depends on."""
    step = 1000 / rate_per_s
    rng = random.Random(3)
    d = tmp / "raw"
    d.mkdir()
    with gzip.open(d / f"raw-sensor-stream.0-{n - 1}.gz", "wb") as fh:
        for i in range(n):
            a = f"asset-{i % n_assets}"
            evt = pb.EntityTelemetryEvent()
            evt.asset.asset_id = a
            evt.kinematics.position.ecef.x.value = 6_371_000.0 + rng.uniform(-50, 50)
            evt.kinematics.position.ecef.y.value = rng.uniform(-50, 50)
            evt.kinematics.position.ecef.z.value = rng.uniform(-50, 50)
            evt.kinematics.position.ecef.x.unit = "m"
            evt.kinematics.position.valid_at.seconds = 1_800_000_000 + int(i * step / 1000)
            evt.provenance.sample_time.seconds = 1_800_000_000 + int(i * step / 1000)
            fh.write(b" ".join([str(i).encode(), str(1_000_000 + int(i * step)).encode(),
                                base64.b64encode(a.encode()), base64.b64encode(evt.SerializeToString())]) + b"\n")
    return str(d / "raw-sensor-stream.*.gz")


def test_the_durable_units_are_found():
    assert {p.name for p in _durable_units()} >= {"thermal", "posture", "wear"}


@pytest.mark.parametrize("unit_dir", _durable_units(), ids=lambda p: p.name)
def test_measured_state_size_does_not_pass_the_declared(unit_dir, tmp_path):
    decl = declaration.load(unit_dir / "unit.yaml")
    m = decl.measured
    glob = stand_in(tmp_path, m["records"], m["assets"], m["rate_per_s"])
    params = declaration.resolve_params(decl, None)
    synth = decl.unit if m["basis"] == SYNTHETIC else None
    res = replay.measure(unit_dir, decl, params, replay._expand(glob, "raw"), EDGE, synth=synth)
    measured, declared = res["state_bytes_per_asset"], m["state_bytes_per_asset"]
    assert measured <= declared, (
        f"{decl.unit}: measured state_bytes_per_asset {measured} is over the declared {declared}; "
        f"measure again and correct algorithms/{decl.unit}/unit.yaml")
