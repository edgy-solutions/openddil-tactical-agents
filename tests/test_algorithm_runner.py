"""The runner's startup contract and the state record it generates.

Every deployment mistake the runner knows about must stop it at register()
with the fix named; a runner that came up on defaults after being handed a
setting it no longer reads would emit plausible wrong numbers. The apps here
use faust's unconnected kafka:// URL (register() never connects): nothing touches a network."""
from __future__ import annotations

import json
import shutil
import types

import faust
import pytest
import yaml

from algorithm_runtime import runner
from unit_helpers import ROOT, WEAR_DIR, thermal_decl, wear_decl

# A changelog value as the original engine wrote it (synthetic numbers).
CHANGELOG_VALUE = (
    b'{"cumulative_distance_m":12345.5,"observed_time_first_ns":1700000000000000000,'
    b'"observed_time_last_ns":1700000003600000000,"terrain_integral_deg_km":7.25,'
    b'"rounds_fired":3,"last_ecef_x":1.5,"last_ecef_y":-2.5,"last_ecef_z":3.0,'
    b'"last_pitch_deg":0.5,"last_roll_deg":null,'
    b'"__faust":{"ns":"prognostics.agent._AccumulatorRecord"}}'
)


@pytest.fixture
def algorithms_dir(tmp_path):
    shutil.copytree(WEAR_DIR, tmp_path / "wear", ignore=shutil.ignore_patterns("__pycache__"))
    return tmp_path


@pytest.fixture
def env(monkeypatch, algorithms_dir):
    """A valid startup environment; each refusal test breaks one thing."""
    for k in list(__import__("os").environ):
        if k.startswith("PROGNOSTICS_"):
            monkeypatch.delenv(k)
    monkeypatch.delenv("ALGORITHM_PARAMS_JSON", raising=False)
    monkeypatch.setenv("ALGORITHMS_DIR", str(algorithms_dir))
    monkeypatch.setenv("ALGORITHMS_ENABLED", "wear")
    monkeypatch.setenv("OPENDDIL_EDGE_ID", "edge-tst")
    monkeypatch.setenv("ALGORITHMS_MEMORY_LIMIT_MI", "1024")
    monkeypatch.setenv("ALGORITHMS_CPU_LIMIT_M", "1000")
    return monkeypatch


def new_app():
    return faust.App("algorithm-runner-test", broker="kafka://localhost:9092", store="memory://")


def test_register_builds_the_declared_table_agent_and_topic(env):
    app = new_app()
    runner.register(app)
    table = app.tables["prognostics_accumulators"]
    assert table.changelog_topic.get_topic_name().endswith("prognostics_accumulators-changelog")
    assert len(app.agents) == 1


def test_register_logs_unit_version_hash_and_params(env, caplog):
    env.setenv("ALGORITHM_PARAMS_JSON", json.dumps({"wear": {"track_life_total_km": 10}}))
    with caplog.at_level("INFO", logger="algorithm_runtime"):
        runner.register(new_app())
    line = next(r.getMessage() for r in caplog.records if "registered" in r.getMessage())
    assert "unit=wear" in line and "version=1.0.0" in line and "config_hash=" in line
    assert "'track_life_total_km': 10.0" in line


def refuse(match):
    return pytest.raises(runner.StartupRefusal, match=match)


def test_refuses_when_algorithms_enabled_is_unset(env):
    env.delenv("ALGORITHMS_ENABLED")
    with refuse("ALGORITHMS_ENABLED"):
        runner.register(new_app())


def test_refuses_when_algorithms_dir_is_unset(env):
    env.delenv("ALGORITHMS_DIR")
    with refuse("ALGORITHMS_DIR"):
        runner.register(new_app())


def test_refuses_when_algorithms_dir_is_missing(env, tmp_path):
    env.setenv("ALGORITHMS_DIR", str(tmp_path / "nowhere"))
    with refuse("ALGORITHMS_DIR"):
        runner.register(new_app())


def test_refuses_when_a_named_unit_dir_is_missing(env):
    env.setenv("ALGORITHMS_ENABLED", "wear,ghost")
    with refuse("ghost"):
        runner.register(new_app())


def test_refuses_legacy_prognostics_env_and_names_the_param(env):
    env.setenv("PROGNOSTICS_TRACK_LIFE_TOTAL_KM", "10")
    with refuse("track_life_total_km.*ALGORITHM_PARAMS_JSON|ALGORITHM_PARAMS_JSON.*track_life_total_km"):
        runner.register(new_app())


def test_refuses_params_json_naming_a_unit_that_is_not_enabled(env):
    env.setenv("ALGORITHM_PARAMS_JSON", json.dumps({"other": {"x": 1}}))
    with refuse("other"):
        runner.register(new_app())


def test_refuses_params_json_that_is_not_json_or_not_an_object(env):
    env.setenv("ALGORITHM_PARAMS_JSON", "{nope")
    with refuse("ALGORITHM_PARAMS_JSON"):
        runner.register(new_app())
    env.setenv("ALGORITHM_PARAMS_JSON", "[1]")
    with refuse("ALGORITHM_PARAMS_JSON"):
        runner.register(new_app())


def test_refuses_an_override_for_a_param_the_unit_does_not_declare(env):
    env.setenv("ALGORITHM_PARAMS_JSON", json.dumps({"wear": {"track_life": 10}}))
    with pytest.raises(ValueError, match="track_life"):
        runner.register(new_app())


def test_refuses_when_edge_id_is_unset(env):
    env.delenv("OPENDDIL_EDGE_ID")
    with refuse("OPENDDIL_EDGE_ID"):
        runner.register(new_app())


def test_refuses_bindings_without_producer_stamp(env):
    class Descriptor:
        fields_by_name = {"producer_id": object()}
    fake_pb = types.SimpleNamespace(Provenance=types.SimpleNamespace(DESCRIPTOR=Descriptor))
    env.setattr(runner, "pb", fake_pb)
    with refuse("producer_stamp"):
        runner.register(new_app())


def test_refuses_two_units_claiming_one_table(env, algorithms_dir):
    twin = algorithms_dir / "wear2"
    shutil.copytree(algorithms_dir / "wear", twin)
    text = (twin / "unit.yaml").read_text(encoding="utf-8").replace("unit: wear\n", "unit: wear2\n")
    (twin / "unit.yaml").write_text(text, encoding="utf-8")
    env.setenv("ALGORITHMS_ENABLED", "wear,wear2")
    with refuse("prognostics_accumulators"):
        runner.register(new_app())


def test_refuses_a_unit_whose_source_fails_the_guard(env, algorithms_dir):
    with open(algorithms_dir / "wear" / "wear.py", "a", encoding="utf-8") as fh:
        fh.write("\nimport socket\n")
    with pytest.raises(ValueError, match=r"wear\.py:\d+"):
        runner.register(new_app())


def test_refuses_a_directory_whose_declaration_names_another_unit(env, algorithms_dir):
    (algorithms_dir / "other").mkdir()
    shutil.copy(algorithms_dir / "wear" / "unit.yaml", algorithms_dir / "other" / "unit.yaml")
    env.setenv("ALGORITHMS_ENABLED", "other")
    with refuse("expected 'other'"):
        runner.register(new_app())


# --- two units side by side -----------------------------------------------------
def test_wear_and_thermal_register_as_two_agents_on_two_tables_with_equal_partitions(env):
    env.setenv("ALGORITHMS_DIR", str(ROOT / "algorithms"))
    env.setenv("ALGORITHMS_ENABLED", "wear,thermal")
    app = new_app()
    runner.register(app)
    assert len(app.agents) == 2
    assert sorted(app.tables) == ["prognostics_accumulators", "thermal_runaway_state"]
    assert {t.partitions for t in app.tables.values()} == {wear_decl().state_partitions}
    assert app.tables["thermal_runaway_state"].changelog_topic.get_topic_name().endswith(
        "thermal_runaway_state-changelog")


def test_thermal_params_arrive_through_the_params_json(env, caplog):
    env.setenv("ALGORITHMS_DIR", str(ROOT / "algorithms"))
    env.setenv("ALGORITHMS_ENABLED", "wear,thermal")
    env.setenv("ALGORITHM_PARAMS_JSON", json.dumps({"thermal": {"delta_threshold_k": 90}}))
    with caplog.at_level("INFO", logger="algorithm_runtime"):
        runner.register(new_app())
    line = next(r.getMessage() for r in caplog.records if "unit=thermal" in r.getMessage())
    assert "'delta_threshold_k': 90.0" in line
    env.setenv("ALGORITHM_PARAMS_JSON", json.dumps({"thermal": {"ewma_alpha": 1.5}}))
    with pytest.raises(ValueError, match="above maximum"):
        runner.register(new_app())


# --- the generated state record -----------------------------------------------
def test_changelog_value_loads_into_the_generated_class_and_dumps_byte_identical():
    cls = runner.make_record_class(wear_decl())
    rec = cls.loads(CHANGELOG_VALUE, serializer="json")
    assert isinstance(rec, cls)
    assert (rec.cumulative_distance_m, rec.rounds_fired, rec.last_ecef_y, rec.last_roll_deg) == (
        12345.5, 3, -2.5, None)
    # A value written before the fence existed loads with no fence.
    assert (rec.runner_input_partition, rec.runner_input_offset) == (None, None)
    # A value that carries the fence round-trips byte for byte.
    fenced = CHANGELOG_VALUE.replace(
        b'"__faust"', b'"runner_input_partition":2,"runner_input_offset":907,"__faust"')
    frec = cls.loads(fenced, serializer="json")
    assert (frec.runner_input_partition, frec.runner_input_offset) == (2, 907)
    assert frec.cumulative_distance_m == 12345.5
    assert frec.dumps() == fenced


def test_thermal_record_has_its_own_namespace_and_defaults():
    decl = thermal_decl()
    cls = runner.make_record_class(decl)
    assert cls().dumps() == (
        b'{"last_temp_k":0.0,"temp_ewma_k":0.0,"runner_input_partition":null,"runner_input_offset":null,"__faust":{"ns":"thermal.unit._ThermalRunawayRecord"}}')
    assert decl.state_record_namespace != wear_decl().state_record_namespace


def test_generated_class_fields_follow_the_declaration_in_order():
    decl = wear_decl()
    cls = runner.make_record_class(decl)
    declared = [f.name for f in decl.state_fields]
    assert list(json.loads(cls().dumps()))[:-1] == declared + ["runner_input_partition", "runner_input_offset"]
    assert cls().last_ecef_x is None and cls().cumulative_distance_m == 0.0
    assert cls().runner_input_partition is None and cls().runner_input_offset is None


# --- the runner refuses what it cannot honour ----------------------------------
def _repo_sums(units):
    from algorithm_runtime import declaration
    decls = [declaration.load(ROOT / "algorithms" / u / "unit.yaml") for u in units]
    return sum(d.memory_mi for d in decls), sum(d.cpu_m for d in decls)


def test_refuses_a_unit_with_no_measured_block_and_names_it(env, algorithms_dir):
    path = algorithms_dir / "wear" / "unit.yaml"
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert doc.pop("measured")
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    with refuse("'wear' has no measured block"):
        runner.register(new_app())


@pytest.mark.parametrize("var", ["ALGORITHMS_MEMORY_LIMIT_MI", "ALGORITHMS_CPU_LIMIT_M"])
@pytest.mark.parametrize("value", [None, "", "lots", "nan", "inf"])
def test_refuses_a_limit_that_is_unset_or_not_a_number_and_names_the_variable(env, var, value):
    if value is None:
        env.delenv(var)
    else:
        env.setenv(var, value)
    with refuse(var):
        runner.register(new_app())


def test_refuses_when_the_declared_memory_sums_above_the_limit(env):
    env.setenv("ALGORITHMS_DIR", str(ROOT / "algorithms"))
    env.setenv("ALGORITHMS_ENABLED", "wear,thermal")
    mem, _cpu = _repo_sums(["wear", "thermal"])
    env.setenv("ALGORITHMS_MEMORY_LIMIT_MI", str(mem - 1))
    with refuse(rf"memory_mi summing to {mem}.*wear.*thermal.*ALGORITHMS_MEMORY_LIMIT_MI={mem - 1}"):
        runner.register(new_app())


def test_refuses_when_the_declared_cpu_sums_above_the_limit(env):
    env.setenv("ALGORITHMS_DIR", str(ROOT / "algorithms"))
    env.setenv("ALGORITHMS_ENABLED", "wear,thermal")
    _mem, cpu = _repo_sums(["wear", "thermal"])
    env.setenv("ALGORITHMS_CPU_LIMIT_M", str(cpu - 1))
    with refuse(rf"cpu_m summing to {cpu}.*wear.*thermal.*ALGORITHMS_CPU_LIMIT_M={cpu - 1}"):
        runner.register(new_app())


def test_a_sum_exactly_at_both_limits_registers(env):
    env.setenv("ALGORITHMS_DIR", str(ROOT / "algorithms"))
    env.setenv("ALGORITHMS_ENABLED", "wear,thermal")
    mem, cpu = _repo_sums(["wear", "thermal"])
    env.setenv("ALGORITHMS_MEMORY_LIMIT_MI", str(mem))
    env.setenv("ALGORITHMS_CPU_LIMIT_M", str(cpu))
    app = new_app()
    runner.register(app)
    assert len(app.agents) == 2


def test_the_limit_refusals_are_raised_before_any_agent_is_wired(env):
    env.setenv("ALGORITHMS_MEMORY_LIMIT_MI", "0")
    app = new_app()
    with refuse("ALGORITHMS_MEMORY_LIMIT_MI"):
        runner.register(app)
    assert len(app.agents) == 0 and not app.tables


# --- the agent loop's wiring of the input position --------------------------------------
class FakeTable(dict):
    """The Table as the agent uses it: a missing key reads as the default record,
    as faust's does; writes stay in the dict (no changelog, no broker)."""

    def __init__(self, name, default=None, partitions=None):
        super().__init__()
        self.default = default

    def __missing__(self, key):
        return self.default()


def run_agent(env, monkeypatch, items):
    """Register wear on an unconnected app and push (message, raw) pairs through
    the real agent function. `message` is what the broker handed over (a
    namespace with partition and offset), or None for no current event."""
    app = new_app()
    tables = []

    def table(*args, **kw):
        tables.append(FakeTable(*args, **kw))
        return tables[-1]

    monkeypatch.setattr(app, "Table", table)
    sent = []

    async def send(self, key=None, value=None, **kw):
        sent.append((key, value))

    monkeypatch.setattr(faust.topics.Topic, "send", send)
    current = {}
    monkeypatch.setattr(faust, "current_event", lambda: current.get("event"))
    rt = runner.register(app)
    agent = next(iter(app.agents.values()))

    async def stream():
        for message, raw in items:
            current["event"] = None if message is None else types.SimpleNamespace(message=message)
            yield raw

    import asyncio
    asyncio.run(agent.fun(stream()))
    return rt.wirings["wear"], tables[0], sent


def message(partition, offset):
    return types.SimpleNamespace(partition=partition, offset=offset, timestamp=1700000000.0)


def test_agent_passes_the_message_partition_and_offset_to_the_fence(env, monkeypatch):
    from test_runner_replay_fence import wear_event
    raw = wear_event("a", [6_371_000.0, 0.0, 0.0], 1.0)
    wiring, table, _sent = run_agent(env, monkeypatch, [(message(3, 5), raw)])
    rec = table["a"]
    assert (rec.runner_input_partition, rec.runner_input_offset) == (3, 5)
    assert wiring.counters.get("replayed_record_skipped", 0) == 0


def test_agent_skips_a_redelivered_offset_and_counts_it(env, monkeypatch):
    from test_runner_replay_fence import wear_event
    first = wear_event("a", [6_371_000.0, 0.0, 0.0], 1.0)
    second = wear_event("a", [6_371_900.0, 0.0, 0.0], 1.0)
    wiring, table, _sent = run_agent(
        env, monkeypatch, [(message(3, 5), first), (message(3, 6), second), (message(3, 6), second),
                           (message(3, 5), first)])
    assert table["a"].runner_input_offset == 6
    assert wiring.counters["replayed_record_skipped"] == 2
    assert 800.0 < table["a"].cumulative_distance_m < 1000.0      # the second record folded once


def test_agent_with_no_current_event_processes_unfenced_and_stores_no_position(env, monkeypatch):
    # msg is None: no partition or offset to fence on, so every record folds.
    from test_runner_replay_fence import wear_event
    first = wear_event("a", [6_371_000.0, 0.0, 0.0], 1.0)
    second = wear_event("a", [6_371_900.0, 0.0, 0.0], 1.0)
    wiring, table, _sent = run_agent(env, monkeypatch, [(None, first), (None, second), (None, second)])
    rec = table["a"]
    assert (rec.runner_input_partition, rec.runner_input_offset) == (None, None)
    assert wiring.counters.get("replayed_record_skipped", 0) == 0
    assert rec.cumulative_distance_m > 0.0


def test_agent_does_not_let_an_offset_on_one_partition_fence_another(env, monkeypatch):
    from test_runner_replay_fence import wear_event
    first = wear_event("a", [6_371_000.0, 0.0, 0.0], 1.0)
    second = wear_event("a", [6_371_900.0, 0.0, 0.0], 1.0)
    wiring, table, _sent = run_agent(env, monkeypatch, [(message(0, 50), first), (message(1, 7), second)])
    assert wiring.counters.get("replayed_record_skipped", 0) == 0
    assert (table["a"].runner_input_partition, table["a"].runner_input_offset) == (1, 7)
