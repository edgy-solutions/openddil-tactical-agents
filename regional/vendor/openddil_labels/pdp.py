"""Admitted label keys per viewer (ADR-0055 section 2)."""

from .admission import admits
from .lk2 import verify_label


def label_from_body(body):
    """The admission label form for a body, or None when not admissible in this slice."""
    try:
        if not isinstance(body, dict) or not isinstance(body.get("policy"), str) or "v" not in body:
            return None
        dims = body.get("dims")
        if not isinstance(dims, dict):
            return None
        nation = dims.get("nation")
        if not isinstance(nation, dict) or set(nation.keys()) != {"author", "release"}:
            return None
        a = nation["author"]
        if isinstance(a, list) and len(a) == 1:
            a = a[0]
        if not isinstance(a, str):
            return None
        out = {k: v for k, v in dims.items() if k != "nation"}
        out["nation"] = {"author": a, "release": nation["release"]}
        return out
    except Exception:
        return None


def admitted_keys(viewer, registry, policies):
    """Sorted distinct keys of the registry rows the viewer is admitted to. Never raises."""
    out = set()
    try:
        rows = iter(registry)
    except Exception:
        return []
    while True:
        try:
            row = next(rows)
        except StopIteration:
            break
        except Exception:
            break
        try:
            key, body = row
            pol = policies.get(body["policy"])
            if pol is None:
                continue
            decl = pol.declaration
            if not verify_label(key, body, declaration=decl):
                continue
            label = label_from_body(body)
            if label is None:
                continue
            if admits(viewer, label, decl, single_authorship=True):
                out.add(key)
        except Exception:
            continue
    return sorted(out)
