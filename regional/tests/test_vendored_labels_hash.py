"""The vendored label library must match the hashes SOURCE.md records.

SOURCE.md lists `- <file> <sha256>` for each copied file. This test hashes the
files on disk and compares, in both directions: a changed file, a listed file
that is missing, and a file in the directory that SOURCE.md does not list all
fail.
"""
import hashlib
import re
from pathlib import Path

VENDOR = Path(__file__).resolve().parent.parent / "vendor"
SOURCE = VENDOR / "SOURCE.md"
LIB = VENDOR / "openddil_labels"
LINE = re.compile(r"^- (\S+\.py) ([0-9a-f]{64})\s*$", re.MULTILINE)


def _recorded():
    return dict(LINE.findall(SOURCE.read_text(encoding="utf-8")))


def _actual():
    return {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in LIB.glob("*.py")
    }


def test_source_md_records_hashes():
    assert _recorded(), "SOURCE.md lists no per-file sha256"


def test_vendored_files_match_recorded_hashes():
    recorded = _recorded()
    actual = _actual()
    assert sorted(actual) == sorted(recorded), (
        "files on disk and files in SOURCE.md differ: "
        f"only on disk {sorted(set(actual) - set(recorded))}, "
        f"only in SOURCE.md {sorted(set(recorded) - set(actual))}"
    )
    drifted = sorted(n for n in recorded if actual[n] != recorded[n])
    assert not drifted, f"vendored files differ from SOURCE.md: {drifted}"
