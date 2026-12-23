"""The first-dimension policy file the second lab adopted on 19 December, read by this repo's loader.

testdata/policy-first-dimension.second-lab-holder-scoped.json is a byte copy of that file,
pinned by sha256. It carries `widen_roles` and `holder_widen_roles`; the vendored labels
library accepts `holder_widen_roles` from contracts ee5bd3b, and a vendored library older
than ee5bd3b fails this file.

Run with: pytest regional/tests/test_adopted_second_lab_policy.py -v
"""
from __future__ import annotations

import hashlib
from pathlib import Path

import aggregator_app as agg

PATH = Path(__file__).parent / "testdata" / "policy-first-dimension.second-lab-holder-scoped.json"
SHA256 = "d021844ac3a40513dda1a7e586f4a240374ea61c3b0b93d4fb80b7b50f5f98d6"
POLICY_ID = "urn:oid:2.25.202596141409218652962742680103443204499"


def test_the_copy_is_pinned():
    assert hashlib.sha256(PATH.read_bytes()).hexdigest() == SHA256


def test_the_adopted_file_loads_with_both_role_sets():
    pol = agg._load_policy_file(str(PATH))
    assert pol.policy_id == POLICY_ID
    assert dict(pol.widen_roles).get("data_rights_holder") == ("rights-steward",)
    assert not dict(pol.widen_roles).get("nation")
    assert dict(pol.holder_widen_roles).get("data_rights_holder") == ("holder-steward",)
    assert not dict(pol.holder_widen_roles).get("nation")
