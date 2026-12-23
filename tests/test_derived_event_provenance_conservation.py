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

import pytest
from google.protobuf.descriptor import FieldDescriptor as FD
from openddil.telemetry.v1 import telemetry_pb2 as pb

from algorithm_runtime import outputs
from algorithm_runtime.declaration import OutputDecl

OUT = OutputDecl(kind="sustainment", topic="t", direction="out", producer_id="p")
ARGS = dict(unit="u", version="1", config_hash="h", tier="edge-test")

# Fields the hop writes for itself; asserted in test_owned_fields_are_written.
OWNED = {
    "producer_id",      # the unit's declared producer, not the source's
    "source_protocol",  # the output declaration's protocol
    "source_sequence",  # a unit is not a sequenced source: always 0
    "ingest_time",      # when the derivation ran
    "classification",   # the hop sets "U"
    "producer_stamp",   # which unit/version/config/tier made the value
}

# Fields the hop drops today and does not own (found by running this file).
KNOWN_DROPPED = {
    "label_source",
    "label_declaration_id",
    "label_declared_under",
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
        return 7 + i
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
    assert sorted((OWNED | KNOWN_DROPPED) - set(NAMES)) == []


@pytest.mark.parametrize("name", NAMES, ids=NAMES)
def test_provenance_field_is_conserved(name, src, out):
    if name in OWNED or name in KNOWN_DROPPED:
        return
    f = pb.Provenance.DESCRIPTOR.fields_by_name[name]
    assert _value(out.provenance, f) == _value(src.provenance, f), (
        f"the hop does not carry provenance.{name}")


def test_owned_fields_are_written(src, out):
    p, s = out.provenance, src.provenance
    assert p.producer_id == OUT.producer_id
    assert p.source_protocol == OUT.source_protocol
    assert p.source_sequence == 0
    assert p.classification == "U"
    assert p.HasField("ingest_time") and p.ingest_time != s.ingest_time
    assert p.producer_stamp != s.producer_stamp
    assert (p.producer_stamp.unit, p.producer_stamp.version,
            p.producer_stamp.config_hash, p.producer_stamp.tier) == (
        ARGS["unit"], ARGS["version"], ARGS["config_hash"], ARGS["tier"])


def test_known_gap_derived_event_drops_unowned_provenance(src, out):
    # KNOWN GAP: the hop drops these fields today and does not own them.
    # Whether a derived event should carry each is a judgement for this site
    # that is still open; this test pins today's behaviour so a change either
    # way is seen.
    for name in sorted(KNOWN_DROPPED):
        f = pb.Provenance.DESCRIPTOR.fields_by_name[name]
        assert _is_set(src.provenance, f), name
        assert not _is_set(out.provenance, f), name
