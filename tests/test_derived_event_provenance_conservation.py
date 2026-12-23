"""Conservation of provenance at the derived sustainment event's hop.

`outputs.build_event` builds a fresh EntityTelemetryEvent field by field in
its default branch (kind `sustainment`). A provenance field it does not assign
is dropped with no error and no log line, and a consumer cannot tell "the
source had none" from "this hop lost it". This module judges the hop
generically, from the message descriptor: every field of `Provenance` is
filled on the input, the hop is run, and each field must be carried, owned by
the hop, or listed as a known drop. A field added to the proto later that the
hop does not carry shows up as a new failing case with no edit here.

Scope: only the default (kind `sustainment`) branch is judged. The other
kinds build other envelopes and are not covered.

Limits: the input is fully filled, so `sample_time`, `edge_id` and `region_id`
(copied when the source has them, filled from elsewhere when it does not) are
carried here; nothing below says anything about the empty-input case.
"""
from __future__ import annotations

import zlib

import pytest
from google.protobuf.descriptor import FieldDescriptor as FD
from openddil.telemetry.v1 import telemetry_pb2 as pb

from algorithm_runtime import outputs
from algorithm_runtime.declaration import OutputDecl

OUT = OutputDecl(kind="sustainment", topic="t", direction="out", producer_id="p",
                 source_protocol="derived-test")
ARGS = dict(unit="u", version="1", config_hash="h", tier="edge-test")

# Fields the hop writes for itself, each with what it writes. A name is owned
# only by having an entry here, and test_owned_field_is_the_hops_own also
# requires the output to differ from the filled source, so a field the hop
# merely carries (or drops) cannot be moved in here to hide a drop.
OWNED_CHECKS = {
    # the unit's declared producer, not the source's
    "producer_id": lambda p: p.producer_id == OUT.producer_id,
    # the output declaration's protocol
    "source_protocol": lambda p: p.source_protocol == OUT.source_protocol,
    # a unit is not a sequenced source: always 0
    "source_sequence": lambda p: p.source_sequence == 0,
    # when the derivation ran
    "ingest_time": lambda p: p.HasField("ingest_time"),
    # the hop sets "U"
    "classification": lambda p: p.classification == "U",
    # which unit/version/config/tier made the value
    "producer_stamp": lambda p: (
        p.producer_stamp.unit, p.producer_stamp.version,
        p.producer_stamp.config_hash, p.producer_stamp.tier) == (
        ARGS["unit"], ARGS["version"], ARGS["config_hash"], ARGS["tier"]),
}
OWNED = set(OWNED_CHECKS)
# Owned fields the hop leaves at the default on purpose (the code says why).
RESET_ON_PURPOSE = {"source_sequence"}

# Fields the hop drops today and does not own (found by running this file).
KNOWN_DROPPED: set[str] = set()

# Fields the hop does not carry because a derived event is a new message.
NOT_CARRIED_BY_DESIGN = {
    # openddil-contracts proto/openddil/telemetry/v1/telemetry.proto,
    # Provenance.relay_chain: the chain is the message's own path, stamped by
    # each relay; a derived event is a new message built at its producer.
    "relay_chain",
}

FIELDS = list(pb.Provenance.DESCRIPTOR.fields)
NAMES = [f.name for f in FIELDS]

_INTS = {FD.TYPE_INT32, FD.TYPE_INT64, FD.TYPE_UINT32, FD.TYPE_UINT64,
         FD.TYPE_SINT32, FD.TYPE_SINT64, FD.TYPE_FIXED32, FD.TYPE_FIXED64,
         FD.TYPE_SFIXED32, FD.TYPE_SFIXED64}
_FLOATS = {FD.TYPE_FLOAT, FD.TYPE_DOUBLE}


def _scalar(f, i):
    t = f.type
    if t == FD.TYPE_STRING:
        return f"{f.name}-value-{i}"
    if t in _INTS:
        # a number of its own per field, so one field read from another's
        # place does not compare equal
        return 1 + zlib.crc32(f.full_name.encode()) % 100_000 + i
    if t == FD.TYPE_BOOL:
        return True
    if t in _FLOATS:
        return 1.5 + i
    if t == FD.TYPE_BYTES:
        return f"{f.name}-bytes-{i}".encode()
    if t == FD.TYPE_ENUM:
        nz = [v.number for v in f.enum_type.values if v.number != 0]
        if not nz:
            pytest.fail(f"field {f.full_name}: enum has no non-zero value")
        return nz[0]
    pytest.fail(f"filler does not know field type {t} of {f.full_name}")


def _is_map(f):
    return (f.type == FD.TYPE_MESSAGE and f.message_type.GetOptions().map_entry)


def fill(msg):
    """Give every field of `msg` a non-default value, by type."""
    for f in msg.DESCRIPTOR.fields:
        if _is_map(f):
            key_f, val_f = f.message_type.fields_by_name["key"], f.message_type.fields_by_name["value"]
            m = getattr(msg, f.name)
            key = _scalar(key_f, 0)
            if val_f.type == FD.TYPE_MESSAGE:
                fill(m[key])
            else:
                m[key] = _scalar(val_f, 0)
        elif f.label == FD.LABEL_REPEATED:
            rep = getattr(msg, f.name)
            for i in range(2):
                if f.type == FD.TYPE_MESSAGE:
                    fill(rep.add())
                else:
                    rep.append(_scalar(f, i))
        elif f.type == FD.TYPE_MESSAGE:
            fill(getattr(msg, f.name))
        elif f.type == FD.TYPE_GROUP:
            pytest.fail(f"filler does not know field type group of {f.full_name}")
        else:
            setattr(msg, f.name, _scalar(f, 0))
    return msg


def _is_set(msg, f):
    if f.label == FD.LABEL_REPEATED:
        return len(getattr(msg, f.name)) > 0
    if f.type == FD.TYPE_MESSAGE:
        return msg.HasField(f.name)
    return getattr(msg, f.name) != f.default_value


def _value(msg, f):
    v = getattr(msg, f.name)
    return list(v) if f.label == FD.LABEL_REPEATED else v


@pytest.fixture(scope="module")
def src():
    e = pb.EntityTelemetryEvent()
    e.asset.asset_id = "a-1"
    fill(e.provenance)
    return e


@pytest.fixture(scope="module")
def out(src):
    return outputs.build_event(src, pb.SustainmentMetrics(), OUT, **ARGS)


def test_filler_sets_every_provenance_field(src):
    unset = [f.name for f in FIELDS if not _is_set(src.provenance, f)]
    assert unset == []
    assert 0 <= src.provenance.sample_time.nanos < 1_000_000_000
    assert [len(getattr(src.provenance, f.name)) for f in FIELDS
            if f.label == FD.LABEL_REPEATED] == [2] * sum(
                f.label == FD.LABEL_REPEATED for f in FIELDS)


def test_filler_refuses_an_unknown_field_type():
    with pytest.raises(pytest.fail.Exception):
        class Fake:
            name = "x"
            full_name = "T.x"
            type = FD.TYPE_GROUP
        _scalar(Fake, 0)


def test_owned_and_dropped_sets_are_disjoint_and_real():
    assert not (OWNED & KNOWN_DROPPED)
    assert not (OWNED & NOT_CARRIED_BY_DESIGN)
    assert not (KNOWN_DROPPED & NOT_CARRIED_BY_DESIGN)
    assert RESET_ON_PURPOSE <= OWNED
    assert sorted((OWNED | KNOWN_DROPPED | NOT_CARRIED_BY_DESIGN) - set(NAMES)) == []


@pytest.mark.parametrize("name", NAMES, ids=NAMES)
def test_provenance_field_is_conserved(name, src, out):
    if name in OWNED or name in KNOWN_DROPPED or name in NOT_CARRIED_BY_DESIGN:
        return
    f = pb.Provenance.DESCRIPTOR.fields_by_name[name]
    assert _value(out.provenance, f) == _value(src.provenance, f), (
        f"the hop does not carry provenance.{name}")


@pytest.mark.parametrize("name", sorted(OWNED_CHECKS))
def test_owned_field_is_the_hops_own(name, src, out):
    f = pb.Provenance.DESCRIPTOR.fields_by_name[name]
    assert OWNED_CHECKS[name](out.provenance), (
        f"the hop does not write provenance.{name} as stated")
    # Every source field is filled with a value the hop would not write
    # itself, so an "owned" field that leaves the hop equal to the source is
    # carried, not owned.
    assert _value(out.provenance, f) != _value(src.provenance, f), (
        f"provenance.{name} equals the source: carried, not owned")
    # Owned and left unset is allowed for the one field the hop resets on
    # purpose; any other unset field is a drop, and belongs in KNOWN_DROPPED.
    if name not in RESET_ON_PURPOSE:
        assert _is_set(out.provenance, f), (
            f"provenance.{name} is unset: dropped, not owned")


def test_not_carried_by_design_fields_are_empty_on_the_output(src, out):
    for name in sorted(NOT_CARRIED_BY_DESIGN):
        f = pb.Provenance.DESCRIPTOR.fields_by_name[name]
        assert _is_set(src.provenance, f), name
        assert not _is_set(out.provenance, f), name


LABEL_FIELDS = ("label", "label_source", "label_declaration_id",
                "label_declared_under")


def test_label_without_a_nation_is_not_carried_and_no_nation_is_invented(src):
    """The nation gates the label (outputs.build_event, the `if
    src.provenance.originator_nation` before `_copy_label`). A source with a
    label and its three label fields but no originator_nation gives a derived
    event with no label and none of the three fields (all or nothing), and
    originator_nation stays empty. This case pins that gate."""
    e = pb.EntityTelemetryEvent()
    e.asset.asset_id = "a-1"
    fill(e.provenance)
    e.provenance.ClearField("originator_nation")
    for n in LABEL_FIELDS:
        assert _is_set(e.provenance, pb.Provenance.DESCRIPTOR.fields_by_name[n]), n
    o = outputs.build_event(e, pb.SustainmentMetrics(), OUT, **ARGS)
    assert o.provenance.originator_nation == ""
    for n in LABEL_FIELDS:
        assert not _is_set(o.provenance, pb.Provenance.DESCRIPTOR.fields_by_name[n]), n


def _stripped_pb():
    """Message classes built from the real generated descriptors with
    `Provenance.label` removed, in a fresh pool: a proto generated before the
    label field existed. Every other field is left as it is."""
    from types import SimpleNamespace

    from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

    protos: dict[str, descriptor_pb2.FileDescriptorProto] = {}
    order: list[str] = []

    def visit(fd):
        if fd.name in protos:
            return
        for dep in fd.dependencies:
            visit(dep)
        p = descriptor_pb2.FileDescriptorProto()
        fd.CopyToProto(p)
        protos[fd.name] = p
        order.append(fd.name)

    visit(pb.DESCRIPTOR)
    prov = next(m for m in protos[pb.DESCRIPTOR.name].message_type
                if m.name == "Provenance")
    kept = [f for f in prov.field if f.name != "label"]
    assert len(kept) == len(prov.field) - 1
    del prov.field[:]
    prov.field.extend(kept)

    pool = descriptor_pool.DescriptorPool()
    for name in order:
        pool.Add(protos[name])
    ns = SimpleNamespace()
    for name in ("EntityTelemetryEvent", "Provenance", "SustainmentMetrics"):
        desc = pool.FindMessageTypeByName(f"{pb.DESCRIPTOR.package}.{name}")
        setattr(ns, name, message_factory.GetMessageClass(desc))
    assert "label" not in ns.Provenance.DESCRIPTOR.fields_by_name
    # Enum values the hop names as `pb.<NAME>` come from the real module.
    for k, v in vars(pb).items():
        if k.isupper() and isinstance(v, int):
            setattr(ns, k, v)
    return ns


def test_label_fields_stay_off_when_the_proto_has_no_label(monkeypatch):
    """The `_HAS_LABEL and` part of the label gate in build_event: with a
    proto that has no `Provenance.label`, `HasField("label")` raises
    ValueError, so the flag has to short-circuit it. The flag-off tests that
    only patch `_HAS_LABEL` cannot see this, since the real message still has
    the field."""
    spb = _stripped_pb()
    monkeypatch.setattr(outputs, "pb", spb)
    monkeypatch.setattr(outputs, "_HAS_LABEL", False)
    e = spb.EntityTelemetryEvent()
    e.asset.asset_id = "a-1"
    e.provenance.originator_nation = "NATION-A"
    e.provenance.releasable_to.append("NATION-B")
    e.provenance.label_source = "src"
    e.provenance.label_declaration_id = "decl-1"
    e.provenance.label_declared_under = "policy-1"
    o = outputs.build_event(e, spb.SustainmentMetrics(), OUT, **ARGS)
    assert o.provenance.originator_nation == "NATION-A"
    assert list(o.provenance.releasable_to) == ["NATION-B"]
    assert o.provenance.label_source == ""
    assert o.provenance.label_declaration_id == ""
    assert o.provenance.label_declared_under == ""
