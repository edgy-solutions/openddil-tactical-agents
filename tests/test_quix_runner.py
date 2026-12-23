"""The Quix host beside the Faust host.

The per-record path (no broker) must send exactly what the Faust `Wiring` path
sends; the Quix host refuses units it cannot hold; the Faust `register` still
loads and logs as before. `test_quix_kafka_integration` runs the real Quix app
against a local Kafka and needs RUN_DOCKER_TESTS=1."""
from __future__ import annotations

import json
import logging
import os
import subprocess
import types
import time
import uuid

import faust
import pytest
from openddil.telemetry.v1 import telemetry_pb2 as pb  # noqa: F401  (bindings must import)
from quixstreams import Application

from algorithm_runtime import outputs, quix_runner, runner
from algorithm_runtime.units import StartupRefusal
from element_bands_v0 import Oracle
from algorithm_runtime import declaration as d
from test_element_bands_equivalence import ASSETS, EDGE, REGION, synth_stream
from unit_helpers import ROOT, make_element_bands

ALGORITHMS = ROOT / "algorithms"


def env(monkeypatch, enabled, algorithms_dir=ALGORITHMS):
    monkeypatch.setenv("ALGORITHMS_DIR", str(algorithms_dir))
    monkeypatch.setenv("ALGORITHMS_ENABLED", enabled)
    monkeypatch.setenv("OPENDDIL_EDGE_ID", EDGE)
    monkeypatch.setenv("OPENDDIL_REGION_ID", REGION)
    monkeypatch.setenv("ALGORITHMS_MEMORY_LIMIT_MI", "1024")
    monkeypatch.setenv("ALGORITHMS_CPU_LIMIT_M", "1000")
    monkeypatch.delenv("ALGORITHM_PARAMS_JSON", raising=False)


class FakeFrame:
    def __init__(self, app):
        self.app = app

    def apply(self, fn, **kw):
        self.app.applied.append((fn, kw))
        return self

    def to_topic(self, topic, **kw):
        self.app.sinks.append((topic, kw))
        return self


class FakeApp:
    """The two Application calls `build` makes, without a broker (the real
    Application asks the broker about each topic when it is declared)."""

    def __init__(self):
        self.topics, self.applied, self.sinks = {}, [], []

    def topic(self, name, **kw):
        self.topics[name] = kw
        return types.SimpleNamespace(name=name, **kw)

    def dataframe(self, topic):
        assert topic.value_deserializer == "bytes"
        return FakeFrame(self)


def quix_app():
    return FakeApp()


def as_bytes_key(sends):
    return [(t, k.encode() if isinstance(k, str) else k, outputs.encode(m)) for t, k, m in sends]


def test_quix_record_path_sends_what_the_faust_wiring_path_sends(monkeypatch):
    env(monkeypatch, "element_bands")
    quix = quix_runner.build(quix_app())
    records = quix.records["element_bands"]
    faust_run = runner.register(faust.App("quix-eq-faust", broker="kafka://localhost:9092", store="memory://"))
    wiring = faust_run.wirings["element_bands"]
    n = 0
    for i, data in enumerate(synth_stream(per_asset=600)):
        ts_ms = 1_700_000_000_000 + i
        _state, sends = wiring.process(data, runner.record_time_ns(type("M", (), {"timestamp": ts_ms / 1000})()))
        want = as_bytes_key(sends)
        got = records(data, b"key", ts_ms, None)
        assert got == want, f"record {i}"
        n += len(got)
    assert n > 50
    assert set(a for a in ASSETS) <= set(quix.wirings["element_bands"].memory)


def test_build_reads_the_input_as_bytes_and_writes_the_declared_topic(monkeypatch):
    env(monkeypatch, "element_bands")
    app = quix_app()
    quix_runner.build(app)
    assert set(app.topics) == {"asset-element-telemetry", "tactical-events"}
    assert app.topics["asset-element-telemetry"]["value_deserializer"] == "bytes"
    assert len(app.applied) == 1 and app.applied[0][1] == {"expand": True, "metadata": True}
    assert len(app.sinks) == 1


def test_quix_record_path_skips_what_the_unit_skips(monkeypatch):
    env(monkeypatch, "element_bands")
    records = quix_runner.build(quix_app()).records["element_bands"]
    assert records(b"[1, 2]", None, 1, None) == []
    assert records(None, None, 1, None) == []


@pytest.mark.parametrize("ts_ms", [0, 1, 1_700_000_000_123, 1_700_000_000_999])
def test_record_time_from_kafka_timestamp_matches_faust(ts_ms):
    message = type("M", (), {"timestamp": ts_ms / 1000})()
    assert quix_runner.record_time_ns_from_ms(ts_ms) == runner.record_time_ns(message) == ts_ms * 1_000_000
    assert quix_runner.record_time_ns_from_ms(None) is None
    assert runner.record_time_ns(type("M", (), {"timestamp": None})()) is None


def test_quix_host_refuses_a_durable_unit(monkeypatch):
    env(monkeypatch, "posture")
    with pytest.raises(StartupRefusal) as exc:
        quix_runner.build(quix_app())
    assert "'posture'" in str(exc.value) and "does not yet hold durable state" in str(exc.value)


def test_quix_host_refuses_a_unit_needing_window_coordination(monkeypatch):
    env(monkeypatch, "element_rollup")
    with pytest.raises(StartupRefusal) as exc:
        quix_runner.build(quix_app())
    assert "'element_rollup'" in str(exc.value) and "window_rollup" in str(exc.value)


def test_quix_host_keeps_the_shared_refusals(monkeypatch):
    env(monkeypatch, "element_bands")
    monkeypatch.setenv("ALGORITHM_PARAMS_JSON", '{"wear": {}}')
    with pytest.raises(StartupRefusal, match="not in ALGORITHMS_ENABLED"):
        quix_runner.build(quix_app())
    monkeypatch.delenv("ALGORITHMS_ENABLED")
    with pytest.raises(StartupRefusal, match="ALGORITHMS_ENABLED is unset"):
        quix_runner.build(quix_app())


def test_element_bands_needs_neither_durable_state_nor_windows(monkeypatch):
    env(monkeypatch, "element_bands")
    [(decl, _u, _p)] = runner.load_enabled()
    assert decl.state_persistence == "memory"
    assert not any(o.kind in ("window", "element_window") for o in decl.outputs)


def test_faust_register_loads_the_same_units_and_logs_the_same_line(monkeypatch, caplog):
    env(monkeypatch, "element_bands")
    with caplog.at_level(logging.INFO, logger="algorithm_runtime"):
        got = runner.register(faust.App("quix-log-faust", broker="kafka://localhost:9092", store="memory://"))
    assert list(got.wirings) == ["element_bands"]
    lines = [r.getMessage() for r in caplog.records if r.name == "algorithm_runtime"]
    assert len(lines) == 1
    assert lines[0].startswith("algorithm unit registered: unit=element_bands version=1.0.0 config_hash=")
    assert lines[0].endswith("persistence=memory")


# --- integration: a real Kafka, the real Quix app ---------------------------------------------

BROKER_PORT = 39292
CONTAINER = "quix-test-kafka"
IMAGE = "apache/kafka:4.1.1"


def _docker(*args, check=True):
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check, timeout=300)


def _broker_up(timeout=90):
    from confluent_kafka.admin import AdminClient
    admin = AdminClient({"bootstrap.servers": f"localhost:{BROKER_PORT}"})
    end = time.time() + timeout
    while time.time() < end:
        try:
            admin.list_topics(timeout=3)
            return admin
        except Exception:  # noqa: BLE001
            time.sleep(1)
    raise RuntimeError("the test broker did not come up")


@pytest.fixture
def kafka():
    _docker("rm", "-f", CONTAINER, check=False)
    _docker("run", "-d", "--name", CONTAINER, "-p", f"127.0.0.1:{BROKER_PORT}:9092",
            # Setting any KAFKA_* variable replaces the image's defaults, so the whole
            # single-node KRaft config is given.
            "-e", "KAFKA_NODE_ID=1", "-e", "KAFKA_PROCESS_ROLES=broker,controller",
            "-e", "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
            "-e", f"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:{BROKER_PORT}",
            "-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
            "-e", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
            "-e", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
            "-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
            "-e", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
            "-e", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
            "-e", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
            IMAGE)
    try:
        yield _broker_up()
    finally:
        _docker("rm", "-f", CONTAINER, check=False)


@pytest.mark.skipif(os.environ.get("RUN_DOCKER_TESTS") != "1", reason="set RUN_DOCKER_TESTS=1 (needs docker)")
def test_quix_kafka_integration(kafka, monkeypatch):
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import NewTopic

    for f in kafka.create_topics([NewTopic("asset-element-telemetry", 1, 1), NewTopic("tactical-events", 1, 1)]).values():
        f.result()
    records = synth_stream(per_asset=400)
    producer = Producer({"bootstrap.servers": f"localhost:{BROKER_PORT}"})
    for data in records:
        asset = json.loads(data)["asset_id"]
        producer.produce("asset-element-telemetry", key=asset.encode(), value=data)
    producer.flush(30)

    env(monkeypatch, "element_bands")
    app = Application(broker_address=f"localhost:{BROKER_PORT}", consumer_group=f"openddil-quix-{EDGE}-{uuid.uuid4().hex[:6]}",
                      auto_offset_reset="earliest")
    quix_runner.build(app)
    app.run(count=len(records), timeout=20)

    # The oracle, fed the same envelopes in the same order per asset.
    _unit, decl = make_element_bands()
    oracle = Oracle(d.resolve_params(decl, None), EDGE, REGION)
    want = []
    for data in records:
        want += oracle.sends(data)
    assert len(want) > 20

    consumer = Consumer({"bootstrap.servers": f"localhost:{BROKER_PORT}", "group.id": "quix-test-reader",
                         "auto.offset.reset": "earliest"})
    consumer.subscribe(["tactical-events"])
    got, idle = [], time.time() + 15
    while len(got) < len(want) and time.time() < idle:
        msg = consumer.poll(1.0)
        if msg is not None and not msg.error():
            got.append((msg.topic(), msg.key().decode(), msg.value()))
    consumer.close()
    # Per asset order is kept (one key, one partition); compare as multisets across assets.
    assert sorted(got) == sorted(want)


# --- packaging, restart warning, topic creation ------------------------------------------------

def test_quix_library_is_an_extra_not_a_shared_dependency():
    import tomllib
    proj = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    assert not any(dep.startswith("quixstreams") for dep in proj["dependencies"])
    assert any(dep.startswith("quixstreams") for dep in proj["optional-dependencies"]["quix"])


def test_only_the_quix_image_installs_the_quix_extra():
    quix = (ROOT / "edge" / "quix" / "Dockerfile").read_text()
    faust_df = (ROOT / "edge" / "faust" / "Dockerfile").read_text()
    assert "--extra quix" in quix
    assert "--extra quix" not in faust_df


def test_build_warns_once_per_unit_that_state_starts_empty(monkeypatch, caplog):
    env(monkeypatch, "element_bands")
    with caplog.at_level(logging.INFO, logger="algorithm_runtime"):
        quix_runner.build(quix_app())
    warns = [r for r in caplog.records
             if r.name == "algorithm_runtime" and r.levelno == logging.WARNING]
    assert len(warns) == 1
    msg = warns[0].getMessage()
    assert "unit=element_bands" in msg
    assert "starts empty" in msg and "committed offset" in msg


def test_make_app_turns_topic_creation_off(monkeypatch):
    import quix_edge
    seen = {}

    class SpyApplication:
        def __init__(self, **kw):
            seen.update(kw)

    monkeypatch.setenv("OPENDDIL_EDGE_ID", EDGE)
    monkeypatch.setattr(quix_edge, "Application", SpyApplication)
    quix_edge.make_app()
    assert seen["auto_create_topics"] is False
