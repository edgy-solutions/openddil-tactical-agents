"""The code must produce exactly the topics produces.yaml lists.

Offline: the REAL faust-edge and faust-regional apps are built under a fixture
env (no broker). Producible = every Table's changelog topic + every topic object
the code .send()s to + every topic a raw producer sends to. Send sites come from
the AST of the modules the entrypoint loads; each receiver is resolved to the
app.topic(...) call that bound it, and that call's real topic name is read from
the built app. An unresolvable site fails with file:line unless its lines carry
`# produces: <manifest entry>`.

Run with: PYTHONPATH=<contracts>/gen/python py -3 -m pytest tests -q
"""
from __future__ import annotations

import ast
import importlib
import re
import sys
from pathlib import Path

import faust
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import produces_manifest as pm  # noqa: E402

MANIFEST = pm.load(ROOT / "produces.yaml")
SEND = {"send", "send_and_wait"}
ANNOTATION = re.compile(r"#\s*produces:\s*(.+?)\s*$")

EDGE_ENV = {"FAUST_APP_ID": "openddil-edge-tst", "OPENDDIL_EDGE_ID": "edge-tst",
            "OPENDDIL_REGION_ID": "region-tst",
            "ALGORITHMS_ENABLED": "wear,thermal,trends,posture,element_bands,element_rollup", "ALGORITHMS_DIR": str(ROOT / "algorithms"),
            "ALGORITHMS_MEMORY_LIMIT_MI": "1024", "ALGORITHMS_CPU_LIMIT_M": "1000"}
REGIONAL_ENV = {"OPENDDIL_REGION_ID": "region-tst",
                "REGIONAL_EDGES": "edge-tst=redpanda-edge-tst:9092"}
# Variables the manifests read that the fixture must leave unset so defaults apply.
UNSET = ("REGIONAL_FAN_IN_TOPIC", "REGIONAL_ASSET_REGISTRY_TOPIC", "ELEMENT_TOPIC")


class _Worker:
    """Stands in for faust.Worker only: records the apps main() composes."""
    last = None

    def __init__(self, *services, **_):
        type(self).last = services

    def execute_from_commandline(self):
        return None


def _load_entrypoint(image, monkeypatch):
    """Import the entrypoint under the fixture env.

    Returns (apps, module files, factory kwargs, {(file, line): topic names})."""
    pkg, env = (("edge", EDGE_ENV) if image == "faust-edge" else ("regional", REGIONAL_ENV))
    root = ROOT / pkg
    for k in UNSET:
        monkeypatch.delenv(k, raising=False)
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    monkeypatch.syspath_prepend(str(root))
    for n in [m for m in sys.modules if m == "algorithm_runtime" or m.startswith("algorithm_runtime.")]:
        # other tests import the runner first; a cached module is not "new" and
        # its send site would escape the scan below
        monkeypatch.delitem(sys.modules, n)
    # an edge or regional test's module-level import leaves the entrypoint, or a
    # module it loads (aggregator_app), cached; a cached module never runs
    # app.topic under the patch below and keeps the earlier app id
    for entry in ("faust_edge", "faust_regional"):
        monkeypatch.delitem(sys.modules, entry, raising=False)
    for n, m in list(sys.modules.items()):
        f = getattr(m, "__file__", None)
        if f and Path(f).resolve().is_relative_to(root.resolve()):
            monkeypatch.delitem(sys.modules, n)
    before = set(sys.modules)
    topic_names = {}
    orig_topic = faust.App.topic

    def topic(self, *a, **kw):
        t = orig_topic(self, *a, **kw)
        fr = sys._getframe(1)
        topic_names.setdefault((fr.f_code.co_filename, fr.f_lineno), set()).add(t.get_topic_name())
        return t

    monkeypatch.setattr(faust.App, "topic", topic)
    factory_kwargs = {}
    if image == "faust-edge":
        mod = importlib.import_module("faust_edge")
        apps = [mod.app]
    else:
        monkeypatch.setattr(faust, "Worker", _Worker)
        mod = importlib.import_module("faust_regional")

        def wrap(fn):
            def w(**kw):
                factory_kwargs.update(kw)
                return fn(**kw)
            return w

        for name in ("make_aggregator_app", "make_source_app", "make_hq_source_app"):
            monkeypatch.setattr(mod, name, wrap(getattr(mod, name)))
        assert mod.main() == 0
        apps = [s for s in _Worker.last if isinstance(s, faust.App)]
    new = set(sys.modules) - before
    files = {Path(sys.modules[n].__file__).resolve() for n in new
             if getattr(sys.modules[n], "__file__", None)
             and Path(sys.modules[n].__file__).resolve().is_relative_to(root)}
    for n in new:  # leave no entrypoint modules behind for other tests
        monkeypatch.delitem(sys.modules, n, raising=False)
    return apps, files, factory_kwargs, topic_names


def _parents(tree):
    for node in ast.walk(tree):
        for child in ast.iter_child_nodes(node):
            child.parent = node


def _enclosing_fn(node):
    while node is not None and not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        node = getattr(node, "parent", None)
    return node


def _scan(path, topic_names, factory_kwargs, env):
    """Return (resolved topic names, unresolved 'file:line' strings) for one module."""
    src = path.read_text(encoding="utf-8")
    lines = src.splitlines()
    tree = ast.parse(src)
    _parents(tree)
    ours = {fl: n for fl, n in topic_names.items() if Path(fl[0]).resolve() == path}
    # name -> topic names, from every `NAME = app.topic(...)` in this module.
    bound = {}
    for node in ast.walk(tree):
        if (isinstance(node, ast.Assign) and len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name) and isinstance(node.value, ast.Call)
                and isinstance(node.value.func, ast.Attribute) and node.value.func.attr == "topic"):
            for (_, ln), names in ours.items():
                if node.value.lineno <= ln <= node.value.end_lineno:
                    bound.setdefault(node.targets[0].id, set()).update(names)

    def resolve(name, fn, seen=()):
        found, aliased = set(), False
        for node in ast.walk(fn) if fn else ():
            if (isinstance(node, ast.Assign) and len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name) and node.targets[0].id == name
                    and isinstance(node.value, ast.Name) and node.value.id not in seen):
                aliased = True
                got = resolve(node.value.id, fn, seen + (name,))
                if got is None:
                    return None
                found |= got
        return found if aliased else bound.get(name)

    names, bad = set(), []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr in SEND):
            continue
        span = lines[node.lineno - 1:node.end_lineno]
        notes = [m.group(1).strip("\"'") for m in map(ANNOTATION.search, span) if m]
        if notes:  # a dynamic site names every topic it can write, one note per line
            names |= {pm.expand(n, env) for n in notes}
            continue
        kw = {k.arg: k.value for k in node.keywords}
        got = None
        if node.args or "topic" in kw:  # raw producer: the topic is an argument
            arg = node.args[0] if node.args else kw["topic"]
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                got = {arg.value}
            elif isinstance(arg, ast.Name) and isinstance(factory_kwargs.get(arg.id), str):
                got = {factory_kwargs[arg.id]}
        elif isinstance(node.func.value, ast.Name):  # topic object: resolve its binding
            got = resolve(node.func.value.id, _enclosing_fn(node))
        if got:
            names |= got
        else:
            bad.append(f"{path.relative_to(ROOT)}:{node.lineno}")
    return names, bad


def producible(image, monkeypatch):
    apps, files, factory_kwargs, topic_names = _load_entrypoint(image, monkeypatch)
    env = EDGE_ENV if image == "faust-edge" else REGIONAL_ENV
    names = {t.changelog_topic.get_topic_name() for app in apps for t in app.tables.values()}
    unresolved = []
    for path in sorted(files):
        got, bad = _scan(path, topic_names, factory_kwargs, env)
        names |= got
        unresolved += bad
    return names, unresolved


@pytest.mark.parametrize("image", ["faust-edge", "faust-regional"])
def test_code_produces_exactly_the_manifest(image, monkeypatch):
    env = EDGE_ENV if image == "faust-edge" else REGIONAL_ENV
    declared = {pm.expand(t, env) for t in MANIFEST[image]["topics"]}
    got, unresolved = producible(image, monkeypatch)
    assert not unresolved, ("unresolvable send sites (annotate with '# produces: <entry>'): "
                            + ", ".join(unresolved))
    msg = [f"manifest lists a topic the code does not produce: {t}" for t in sorted(declared - got)]
    msg += [f"code produces a topic the manifest does not list: {t}" for t in sorted(got - declared)]
    assert not msg, f"{image}\n" + "\n".join(msg)


def test_declared_unit_outputs_and_changelogs_are_in_the_manifest(monkeypatch):
    """The runner's send site is dynamic (annotated); this ties what each
    declaration says the unit writes to the manifest, so a declaration edit
    cannot add an output the manifest does not list."""
    from algorithm_runtime import declaration
    env = EDGE_ENV
    declared = {pm.expand(t, env) for t in MANIFEST["faust-edge"]["topics"]}
    for unit_dir in sorted((ROOT / "algorithms").iterdir()):
        if not (unit_dir / "unit.yaml").is_file():
            continue
        decl = declaration.load(unit_dir / "unit.yaml")
        for out in decl.outputs:
            assert out.topic in declared, f"{decl.unit}: output {out.topic} not in produces.yaml"
        if decl.state_persistence == "durable":      # a memory unit has no table, so no changelog
            assert pm.expand("${FAUST_APP_ID:-openddil-edge}-" + decl.state_table + "-changelog", env) in declared


def test_manifest_covers_exactly_both_images():
    assert {w["image"] for w in MANIFEST.values()} == {"openddil/faust-edge", "openddil/faust-regional"}
    assert set(MANIFEST) == {"faust-edge", "faust-regional"}


# The regional aggregator's rollup rows all go out through one helper,
# `_send_row(out, ...)`, whose send call cannot be resolved (the topic is an
# argument) and so carries hand-written `# produces:` notes. This ties the
# notes to the callers: every topic a caller can hand in must be noted, and
# every note must be a topic some caller hands in.
_HELPER = "_send_row"


def _helper_caller_topics(src):
    """({topic string}, {note}) for the shared send helper in `src`: the
    topics its callers can pass, followed back through parameters to the
    `<name> = app.topic(...)` that bound them, and the notes on its send.

    What it cannot see:
    - a caller in another file (only `src` is read);
    - a call through an attribute, `x._send_row(...)`;
    - a table of functions built any other way than a tuple or list assigned
      to one name and walked by a plain `for` (a dict, a comprehension,
      appended rows, `enumerate(...)` or a slice, a function under an
      attribute, a table in another function or at module level);
    - the loop's topic name reassigned inside the loop before the call.
    A missed table is loud (the check raises) when the function has no other
    caller, and silent only when another caller of the same function is
    found. The reassigned name is always silent: the table's element is used.
    A missed attribute call of the helper itself is loud only while no plain
    call of it exists."""
    tree = ast.parse(src)
    _parents(tree)
    lines = src.splitlines()
    consts = {n.targets[0].id: n.value.value for n in tree.body
              if isinstance(n, ast.Assign) and len(n.targets) == 1
              and isinstance(n.targets[0], ast.Name)
              and isinstance(n.value, ast.Constant) and isinstance(n.value.value, str)}
    fns = {n.name: n for n in ast.walk(tree)
           if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}

    def params(fn):
        a = fn.args
        return [p.arg for p in a.posonlyargs + a.args], [p.arg for p in a.kwonlyargs]

    def bound_in(fn, name):
        """The topic string of `name = app.topic(...)` directly in `fn`, or None."""
        for node in ast.walk(fn):
            if (isinstance(node, ast.Assign) and len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name) and node.targets[0].id == name
                    and isinstance(node.value, ast.Call)
                    and isinstance(node.value.func, ast.Attribute)
                    and node.value.func.attr == "topic" and node.value.args
                    and _enclosing_fn(node) is fn):
                arg = node.value.args[0]
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    return arg.value
                if isinstance(arg, ast.Name) and arg.id in consts:
                    return consts[arg.id]
                raise AssertionError(f"line {node.lineno}: topic name is not a constant")
        return None

    def table_calls(fn):
        """Calls of `fn` made through a table: `ROWS = ((..., fn, ...), ...)`
        and `for a, b, c in ROWS: ... b(..., x=c)`. Yields (call, {loop
        name: that name's element in fn's row})."""
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Assign) and len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)
                    and isinstance(node.value, (ast.Tuple, ast.List))):
                continue
            rows = [r for r in node.value.elts if isinstance(r, ast.Tuple)
                    and any(isinstance(e, ast.Name) and e.id == fn.name for e in r.elts)]
            for row in rows:
                at = next(i for i, e in enumerate(row.elts)
                          if isinstance(e, ast.Name) and e.id == fn.name)
                for loop in ast.walk(tree):
                    if not (isinstance(loop, ast.For) and isinstance(loop.iter, ast.Name)
                            and loop.iter.id == node.targets[0].id
                            and isinstance(loop.target, ast.Tuple)
                            and len(loop.target.elts) == len(row.elts)
                            and all(isinstance(t, ast.Name) for t in loop.target.elts)):
                        continue
                    alias = loop.target.elts[at].id
                    row_of = {t.id: e for t, e in zip(loop.target.elts, row.elts)}
                    for call in ast.walk(loop):
                        if (isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
                                and call.func.id == alias):
                            yield call, row_of

    def topics(name, fn, where, seen=()):
        if fn is None:
            raise AssertionError(f"line {where}: {name!r} is not bound to an app.topic(...)")
        got = bound_in(fn, name)
        if got is not None:
            return {got}
        pos, kwonly = params(fn)
        if name not in pos and name not in kwonly:  # a closure: look one function out
            return topics(name, _enclosing_fn(getattr(fn, "parent", None)), where, seen)
        if (fn.name, name) in seen:
            return set()
        found, calls = set(), 0
        direct = [(n, {}) for n in ast.walk(tree)
                  if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
                  and n.func.id == fn.name]
        for node, row_of in direct + list(table_calls(fn)):
            calls += 1
            kw = {k.arg: k.value for k in node.keywords}
            if name in kw:
                value = kw[name]
            elif name in pos and pos.index(name) < len(node.args):
                value = node.args[pos.index(name)]
            else:
                raise AssertionError(f"line {node.lineno}: {fn.name}() is called without {name!r}")
            if isinstance(value, ast.Name) and value.id in row_of:
                value = row_of[value.id]  # the loop's name stands for this row's element
            if not isinstance(value, ast.Name):
                raise AssertionError(f"line {node.lineno}: {name!r} of {fn.name}() is not a plain name")
            found |= topics(value.id, _enclosing_fn(node), node.lineno, seen + ((fn.name, name),))
        if not calls:
            raise AssertionError(f"line {where}: nothing calls {fn.name}(), so {name!r} has no topic")
        return found

    passed = set()
    for node in ast.walk(tree):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == _HELPER):
            assert node.args and isinstance(node.args[0], ast.Name), (
                f"line {node.lineno}: the first argument of {_HELPER}() must be a plain name")
            passed |= topics(node.args[0].id, _enclosing_fn(node), node.lineno)
    notes = set()
    for node in ast.walk(fns[_HELPER]):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr in SEND):
            span = lines[node.lineno - 1:node.end_lineno]
            notes |= {m.group(1).strip("\"'") for m in map(ANNOTATION.search, span) if m}
    return passed, notes


def test_the_shared_rollup_send_names_exactly_the_topics_its_callers_pass():
    src = (ROOT / "regional" / "aggregator_app.py").read_text(encoding="utf-8")
    passed, notes = _helper_caller_topics(src)
    assert passed, f"no caller of {_HELPER}() found"
    msg = [f"a caller passes a topic the send call does not note: {t}" for t in sorted(passed - notes)]
    msg += [f"the send call notes a topic no caller passes: {t}" for t in sorted(notes - passed)]
    assert not msg, "\n".join(msg)


def test_the_caller_check_sees_a_missing_note_and_an_unbound_topic():
    src = (ROOT / "regional" / "aggregator_app.py").read_text(encoding="utf-8")
    note = "# produces: region-wear-trends"
    assert src.count(note) == 1
    passed, notes = _helper_caller_topics(src.replace(note, ""))
    assert passed - notes == {"region-wear-trends"}
    row = '("wear", _emit_wear, out_wear_trends),'
    assert src.count(row) == 1
    with pytest.raises(AssertionError, match="not bound to an app.topic"):
        _helper_caller_topics(src.replace(row, '("wear", _emit_wear, some_other_topic),'))
    # a row of the table that hands the wear function the fleet topic
    passed, notes = _helper_caller_topics(
        src.replace(row, '("wear", _emit_wear, out_fleet_summary),'))
    assert notes - passed == {"region-wear-trends"}


def test_a_direct_caller_that_passes_an_unbound_name_is_refused():
    src = (ROOT / "regional" / "aggregator_app.py").read_text(encoding="utf-8")
    call = 'await _send_row(out, region_id=region_id, stream="wear",'
    assert src.count(call) == 1
    with pytest.raises(AssertionError, match="not bound to an app.topic"):
        _helper_caller_topics(src.replace(
            call, 'await _send_row(some_other_topic, region_id=region_id, stream="wear",'))
