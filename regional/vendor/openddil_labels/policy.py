"""Load and validate a policy file at start (ADR-0055 section 1).

Every problem is collected and reported by member path and reason. No vocabulary
value or nation value is ever echoed in a message.

Usage: python -m openddil_labels.policy check <path>
"""

import datetime
import re
import sys
from dataclasses import dataclass, field

from .lk1 import NATION_RE
from .lk2 import (
    DECLARATION_NOT_LK2,
    POLICY_ID_NOT_URN_OID,
    VALUE_RE,
    check_lk2_declaration,
    check_policy_id,
    declaration_from_data,
)
from .model import EXCLUSIONARY, HIERARCHICAL, PERMISSIVE, RESTRICTIVE, TYPES, Declaration, normalise_name

FILE_MALFORMED = "file_malformed"
MEMBER_MISSING = "member_missing"
MEMBER_UNKNOWN = "member_unknown"
MEMBER_MALFORMED = "member_malformed"
POLICY_IDENTIFIER_MISSING = "policy_identifier_missing"
REVIEW_PERIOD_MISSING = "review_period_missing"
REVIEW_PERIOD_UNEXPORTED = "review_period_unexported"
EXPORT_DIMENSIONS_REFUSED = "export_dimensions_refused"
DECLARATION_UNOWNED = "declaration_unowned"
DIMENSION_NAME_INVALID = "dimension_name_invalid"
DIMENSION_TYPE_INVALID = "dimension_type_invalid"

_POLICY_MEMBERS = (
    "id",
    "policy_identifier",
    "exports_4774",
    "review_period",
    "supersedes",
    "declared_by",
    "declared_at",
    "reason",
    "dimensions",
)
_DIM_MEMBERS = ("name", "type", "author", "vocabulary", "owner", "widen_roles")
_DIM_OPTIONAL = ("holder_widen_roles",)
_ROLE_RE = re.compile(r"[a-z][a-z0-9_-]{0,62}")
_REVIEW_RE = re.compile(r"P[1-9][0-9]*D")
_AT_RE = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?Z")


@dataclass(frozen=True)
class Problem:
    member: str
    reason: str
    message: str


def problem_line(p):
    return "%s: %s (%s)" % (p.member, p.reason, p.message)


class PolicyError(ValueError):
    def __init__(self, problems):
        self.problems = list(problems)
        super().__init__("\n".join(problem_line(p) for p in self.problems))


@dataclass(frozen=True)
class Policy:
    declaration: Declaration
    policy_identifier: str
    exports_4774: bool
    review_period: "str | None"
    supersedes: "str | None"
    declared_by: str
    declared_at: str
    reason: str
    widen_roles: dict = field(default_factory=dict)
    holder_widen_roles: dict = field(default_factory=dict)

    @property
    def policy_id(self):
        return self.declaration.policy_id


def _nonempty_str(x):
    return isinstance(x, str) and bool(x.strip())


def _id_ok(x):
    if not isinstance(x, str):
        return False
    try:
        check_policy_id(x)
    except ValueError:
        return False
    return True


def _at_ok(x):
    if not isinstance(x, str):
        return False
    m = _AT_RE.fullmatch(x)
    if m is None:
        return False
    try:
        datetime.datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S")
    except ValueError:
        return False
    return True


def _member_path(base, k):
    return "%s.%s" % (base, k) if isinstance(k, str) else base + "[?]"


def _check_dimension(i, d, probs):
    base = "policy.dimensions[%d]" % i
    for k in d:
        if k not in _DIM_MEMBERS and k not in _DIM_OPTIONAL:
            probs.append(Problem(_member_path(base, k), MEMBER_UNKNOWN, "unknown dimension member"))
    for k in _DIM_MEMBERS:
        if k not in d:
            probs.append(Problem("%s.%s" % (base, k), MEMBER_MISSING, "member is absent"))
    name = None
    if "name" in d:
        try:
            name = normalise_name(d["name"])
        except ValueError:
            probs.append(Problem(base + ".name", DIMENSION_NAME_INVALID, "name is not a valid snake_case dimension name"))
    if "type" in d and d["type"] not in TYPES:
        probs.append(Problem(base + ".type", DIMENSION_TYPE_INVALID, "type is not one of the four dimension types"))
    if "author" in d and type(d["author"]) is not bool:
        probs.append(Problem(base + ".author", MEMBER_MALFORMED, "author must be true or false"))
    if "owner" in d and not _nonempty_str(d["owner"]):
        probs.append(Problem(base + ".owner", DECLARATION_UNOWNED, "owner must be a non-empty string"))
    if "widen_roles" in d:
        r = d["widen_roles"]
        if not isinstance(r, list):
            probs.append(Problem(base + ".widen_roles", MEMBER_MALFORMED, "widen_roles must be a list"))
        elif len(set(x for x in r if isinstance(x, str))) != len(r) or not all(
            isinstance(x, str) and _ROLE_RE.fullmatch(x) for x in r
        ):
            probs.append(
                Problem(base + ".widen_roles", MEMBER_MALFORMED, "widen_roles must be distinct roles in the role format")
            )
        elif name == "nation" and r:
            probs.append(Problem(base + ".widen_roles", MEMBER_MALFORMED, "nation must name no widening role"))
    if "holder_widen_roles" in d:
        h = d["holder_widen_roles"]
        hp = base + ".holder_widen_roles"
        if not isinstance(h, list):
            probs.append(Problem(hp, MEMBER_MALFORMED, "holder_widen_roles must be a list"))
        elif len(set(x for x in h if isinstance(x, str))) != len(h) or not all(
            isinstance(x, str) and _ROLE_RE.fullmatch(x) for x in h
        ):
            probs.append(Problem(hp, MEMBER_MALFORMED, "holder_widen_roles must be distinct roles in the role format"))
        elif d.get("type") not in (RESTRICTIVE, EXCLUSIONARY):
            probs.append(
                Problem(hp, MEMBER_MALFORMED, "holder_widen_roles is allowed only on restrictive and exclusionary dimensions")
            )
        elif isinstance(d.get("widen_roles"), list) and set(h) & set(x for x in d["widen_roles"] if isinstance(x, str)):
            probs.append(Problem(hp, MEMBER_MALFORMED, "a role may not be in both widen_roles and holder_widen_roles"))
    if "vocabulary" in d:
        v = d["vocabulary"]
        if not isinstance(v, list) or not v:
            probs.append(Problem(base + ".vocabulary", DECLARATION_NOT_LK2, "vocabulary must be a non-empty list"))
        else:
            seen = set()
            pattern = NATION_RE if name == "nation" else VALUE_RE
            for j, x in enumerate(v):
                m = "%s.vocabulary[%d]" % (base, j)
                if not isinstance(x, str):
                    probs.append(
                        Problem(m, DECLARATION_NOT_LK2, "vocabulary element is not a string; quote the value in the file")
                    )
                    continue
                if x in seen:
                    probs.append(Problem(m, DECLARATION_NOT_LK2, "vocabulary element is a duplicate"))
                seen.add(x)
                if re.fullmatch(pattern, x) is None:
                    probs.append(Problem(m, DECLARATION_NOT_LK2, "vocabulary element fails its format"))
    return name


def policy_from_data(data):
    """Validate the parsed document and return a Policy, or raise PolicyError."""
    try:
        return _policy_from_data(data)
    except PolicyError:
        raise
    except Exception:
        raise PolicyError([Problem("(file)", FILE_MALFORMED, "policy data could not be read")])


def _policy_from_data(data):
    if not isinstance(data, dict) or set(data.keys()) != {"policy"} or not isinstance(data["policy"], dict):
        raise PolicyError([Problem("(file)", FILE_MALFORMED, "expected a mapping with exactly one member, policy")])
    p = data["policy"]
    probs = []
    for k in p:
        if k not in _POLICY_MEMBERS:
            probs.append(Problem(_member_path("policy", k), MEMBER_UNKNOWN, "unknown policy member"))
    for k in _POLICY_MEMBERS:
        if k not in p:
            probs.append(Problem("policy." + k, MEMBER_MISSING, "member is absent"))
    pid = p.get("id")
    if "id" in p and not _id_ok(pid):
        probs.append(Problem("policy.id", POLICY_ID_NOT_URN_OID, "id is not a urn:oid: policy id"))
    if "policy_identifier" in p and not _nonempty_str(p["policy_identifier"]):
        probs.append(
            Problem("policy.policy_identifier", POLICY_IDENTIFIER_MISSING, "policy_identifier must be a non-empty string")
        )
    exports = p.get("exports_4774")
    exports_ok = "exports_4774" in p and type(exports) is bool
    if "exports_4774" in p and not exports_ok:
        probs.append(Problem("policy.exports_4774", MEMBER_MALFORMED, "exports_4774 must be true or false"))
    if exports_ok and "review_period" in p:
        rp = p["review_period"]
        if exports and not (isinstance(rp, str) and _REVIEW_RE.fullmatch(rp)):
            probs.append(
                Problem("policy.review_period", REVIEW_PERIOD_MISSING, "an exporting policy needs a review period such as P90D")
            )
        if not exports and rp is not None:
            probs.append(
                Problem("policy.review_period", REVIEW_PERIOD_UNEXPORTED, "review_period must be null when exports_4774 is false")
            )
    if "supersedes" in p and p["supersedes"] is not None:
        if not _id_ok(p["supersedes"]):
            probs.append(Problem("policy.supersedes", POLICY_ID_NOT_URN_OID, "supersedes is not a urn:oid: policy id"))
        elif "id" in p and p["supersedes"] == pid:
            probs.append(Problem("policy.supersedes", MEMBER_MALFORMED, "supersedes must differ from id"))
    if "declared_by" in p and not _nonempty_str(p["declared_by"]):
        probs.append(Problem("policy.declared_by", DECLARATION_UNOWNED, "declared_by must be a non-empty string"))
    if "reason" in p:
        r = p["reason"]
        if not _nonempty_str(r) or len(r.encode("utf-8")) > 512:
            probs.append(
                Problem("policy.reason", DECLARATION_UNOWNED, "reason must be a non-empty string of at most 512 bytes")
            )
    if "declared_at" in p and not _at_ok(p["declared_at"]):
        probs.append(Problem("policy.declared_at", DECLARATION_UNOWNED, "declared_at must be a UTC date-time string"))

    if "dimensions" in p:
        dims = p["dimensions"]
        if not isinstance(dims, list) or not dims:
            probs.append(Problem("policy.dimensions", MEMBER_MALFORMED, "dimensions must be a non-empty list"))
        else:
            names = []
            hier = 0
            excl = False
            for i, d in enumerate(dims):
                if not isinstance(d, dict):
                    probs.append(Problem("policy.dimensions[%d]" % i, MEMBER_MALFORMED, "dimension must be a mapping"))
                    names.append(None)
                    continue
                names.append(_check_dimension(i, d, probs))
                if d.get("type") == HIERARCHICAL:
                    hier += 1
                if d.get("type") == EXCLUSIONARY:
                    excl = True
            seen = set()
            for i, n in enumerate(names):
                if n is None:
                    continue
                if n in seen:
                    probs.append(
                        Problem("policy.dimensions[%d].name" % i, DIMENSION_NAME_INVALID, "name repeats an earlier dimension")
                    )
                seen.add(n)
            if exports is True and (hier > 1 or excl):
                probs.append(
                    Problem(
                        "policy.dimensions",
                        EXPORT_DIMENSIONS_REFUSED,
                        "an exporting policy allows at most one hierarchical dimension and no exclusionary one",
                    )
                )
            first = dims[0]
            if isinstance(first, dict) and names[0] is not None:
                if names[0] != "nation" or first.get("type") != PERMISSIVE or first.get("author") is not True:
                    probs.append(
                        Problem(
                            "policy.dimensions[0]",
                            DECLARATION_NOT_LK2,
                            "the first dimension must be nation, permissive, with author true",
                        )
                    )
            for i, d in enumerate(dims):
                if i > 0 and isinstance(d, dict) and d.get("author") is True:
                    probs.append(
                        Problem("policy.dimensions[%d].author" % i, DECLARATION_NOT_LK2, "only nation may have an author")
                    )
    if probs:
        raise PolicyError(probs)

    decl = declaration_from_data(
        {
            "policy_id": p["id"],
            "dimensions": [
                {
                    "name": d["name"],
                    "type": d["type"],
                    "vocabulary": d["vocabulary"],
                    "owner": d["owner"],
                    "has_author": d["author"],
                }
                for d in p["dimensions"]
            ],
        }
    )
    try:
        check_lk2_declaration(decl)
    except ValueError:
        raise PolicyError([Problem("policy.dimensions", DECLARATION_NOT_LK2, "declaration cannot be keyed as lk2")])
    return Policy(
        declaration=decl,
        policy_identifier=p["policy_identifier"],
        exports_4774=p["exports_4774"],
        review_period=p["review_period"],
        supersedes=p["supersedes"],
        declared_by=p["declared_by"],
        declared_at=p["declared_at"],
        reason=p["reason"],
        widen_roles={normalise_name(d["name"]): tuple(d["widen_roles"]) for d in p["dimensions"]},
        holder_widen_roles={
            normalise_name(d["name"]): tuple(d.get("holder_widen_roles", ())) for d in p["dimensions"]
        },
    )


_YAML = None


def _yaml_loader():
    """(yaml, Loader), built on first use. Importing this module, and
    policy_from_data, needs only the standard library, so a stdlib-only
    consumer can validate a policy it parsed itself (for example as JSON,
    which is also YAML)."""
    global _YAML
    if _YAML is None:
        import yaml

        class _Loader(yaml.SafeLoader):
            pass

        _Loader.yaml_implicit_resolvers = {
            ch: [(tag, rx) for tag, rx in rs if tag != "tag:yaml.org,2002:timestamp"]
            for ch, rs in yaml.SafeLoader.yaml_implicit_resolvers.items()
        }

        def _construct_mapping(loader, node, deep=False):
            seen = set()
            for key_node, _ in node.value:
                k = loader.construct_object(key_node, deep=True)
                if k in seen:
                    raise yaml.constructor.ConstructorError(None, None, "duplicate mapping key", key_node.start_mark)
                seen.add(k)
            return yaml.SafeLoader.construct_mapping(loader, node, deep)

        _Loader.construct_mapping = _construct_mapping
        _YAML = (yaml, _Loader)
    return _YAML


def load_policy(path):
    """Read, parse and validate a policy file, or raise PolicyError."""
    try:
        with open(path, "rb") as f:
            raw = f.read()
        text = raw.decode("utf-8")
    except (OSError, UnicodeDecodeError):
        raise PolicyError([Problem("(file)", FILE_MALFORMED, "file could not be read as UTF-8")])
    yaml, loader = _yaml_loader()
    try:
        data = yaml.load(text, Loader=loader)
    except Exception:
        raise PolicyError([Problem("(file)", FILE_MALFORMED, "file is not valid YAML or repeats a mapping key")])
    return policy_from_data(data)


def main(argv):
    if len(argv) != 2 or argv[0] != "check":
        print("usage: python -m openddil_labels.policy check <path>", file=sys.stderr)
        return 2
    try:
        pol = load_policy(argv[1])
    except PolicyError as e:
        for p in e.problems:
            print(problem_line(p), file=sys.stderr)
        return 1
    print("ok %s dimensions=%d" % (pol.policy_id, len(pol.declaration.dimensions)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
