"""The vendored label library must match the hashes SOURCE.md records.

SOURCE.md lists `- <file> <sha256>` for each copied file. This test hashes the
files on disk and compares, in both directions: a changed file, a listed file
that is missing, and a file in the directory that SOURCE.md does not list all
fail. The last holds for an entry of any kind, not only a Python file.
"""
import hashlib
import re
from pathlib import Path

import pytest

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


def _unlisted(folder: Path, listed) -> list:
    """Every entry under `folder` that SOURCE.md does not list, whatever its
    kind: a file of any type, a folder, a link. A listed name passes only as
    a file that is not a link. One exception, because an ordinary test run
    makes it: the interpreter's cache folder, holding nothing but compiled
    files of listed modules."""
    out = []
    for p in sorted(folder.rglob("*")):
        rel = p.relative_to(folder).as_posix()
        parts = rel.split("/")
        if (len(parts) == 1 and rel in listed and p.is_file()
                and not p.is_symlink()):
            continue
        if parts[0] == "__pycache__" and not p.is_symlink():
            if len(parts) == 1 and p.is_dir():
                continue
            if (len(parts) == 2 and p.is_file() and parts[1].endswith(".pyc")
                    and parts[1].split(".", 1)[0] + ".py" in listed):
                continue
        out.append(rel)
    return out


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
    unlisted = _unlisted(LIB, recorded)
    assert not unlisted, f"entries SOURCE.md does not list: {unlisted}"
    drifted = sorted(n for n in recorded if actual[n] != recorded[n])
    assert not drifted, f"vendored files differ from SOURCE.md: {drifted}"


def _file(rel):
    def make(d):
        (d / rel).parent.mkdir(parents=True, exist_ok=True)
        (d / rel).write_bytes(b"")
    return make


def _folder(rel):
    return lambda d: (d / rel).mkdir(parents=True)


def _folder_in_place_of(rel):
    def make(d):
        (d / rel).unlink()
        (d / rel).mkdir()
    return make


def _link(rel, target):
    return lambda d: (d / rel).symlink_to(d / target)


def _link_in_place_of(rel):
    def make(d):
        elsewhere = d.parent / "same-bytes"
        elsewhere.write_bytes((d / rel).read_bytes())
        (d / rel).unlink()
        (d / rel).symlink_to(elsewhere)
    return make


def _cache_link(d):
    elsewhere = d.parent / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "policy.cpython-311.pyc").write_bytes(b"")
    (d / "__pycache__").symlink_to(elsewhere)


UNLISTED_CASES = {
    "nothing added": (lambda d: None, []),
    "a text file": (_file("notes.txt"), ["notes.txt"]),
    "a module the note does not list": (_file("extra.py"), ["extra.py"]),
    "a compiled file beside the sources": (_file("policy.pyc"), ["policy.pyc"]),
    "a compiled file of no listed module, beside the sources": (_file("extra.pyc"), ["extra.pyc"]),
    "a shared object": (_file("fast.so"), ["fast.so"]),
    "a hidden file": (_file(".hidden"), [".hidden"]),
    "a data folder": (_file("vectors/chain.json"), ["vectors", "vectors/chain.json"]),
    "a package in a subfolder": (_file("sub/__init__.py"), ["sub", "sub/__init__.py"]),
    "a listed name in a subfolder": (_file("sub/policy.py"), ["sub", "sub/policy.py"]),
    "an empty folder": (_folder("empty"), ["empty"]),
    "a folder in place of a listed file": (_folder_in_place_of("policy.py"), ["policy.py"]),
    "a link to a listed file": (_link("link.py", "policy.py"), ["link.py"]),
    "a listed name as a link to the same bytes": (
        _link_in_place_of("policy.py"), ["policy.py"]),
    "the cache of a listed module": (_file("__pycache__/policy.cpython-311.pyc"), []),
    "the optimised cache of a listed module": (_file("__pycache__/__init__.cpython-312.opt-1.pyc"), []),
    "an empty cache folder": (_folder("__pycache__"), []),
    "the cache of a module the note does not list": (
        _file("__pycache__/extra.cpython-311.pyc"), ["__pycache__/extra.cpython-311.pyc"]),
    "a text file in the cache folder": (_file("__pycache__/notes.txt"), ["__pycache__/notes.txt"]),
    "a source file in the cache folder": (_file("__pycache__/policy.py"), ["__pycache__/policy.py"]),
    "a folder in the cache folder": (
        _file("__pycache__/sub/policy.cpython-311.pyc"),
        ["__pycache__/sub", "__pycache__/sub/policy.cpython-311.pyc"]),
    "a folder named as the cache file of a listed module": (
        _file("__pycache__/policy.cpython-311.pyc/inner"),
        ["__pycache__/policy.cpython-311.pyc", "__pycache__/policy.cpython-311.pyc/inner"]),
    "a file named as the cache folder": (_file("__pycache__"), ["__pycache__"]),
    "a link named as the cache folder": (_cache_link, ["__pycache__"]),
}


@pytest.mark.parametrize("case", sorted(UNLISTED_CASES))
def test_any_entry_the_note_does_not_list_is_found_whatever_its_kind(tmp_path, case):
    make, expected = UNLISTED_CASES[case]
    listed = {"__init__.py": "", "policy.py": ""}
    folder = tmp_path / "openddil_labels"
    folder.mkdir()
    for name in listed:
        (folder / name).write_bytes(b"")
    make(folder)
    assert _unlisted(folder, listed) == expected
