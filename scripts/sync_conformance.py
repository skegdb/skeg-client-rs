#!/usr/bin/env python3
"""Copies the server's conformance case files from one commit, and records
where they came from.

    sync_conformance.py --server-repo PATH --commit SHA

Reads `conformance/<file>` at SHA with `git show` (never a working tree, never
a branch name standing for "latest"), writes them to tests/conformance/, and
writes tests/conformance/PROVENANCE.json with the full commit and each file's
sha256. The runner refuses a case file whose hash differs from it.
"""

import argparse
import hashlib
import json
import subprocess
from pathlib import Path

FILES = ("native-cases.jsonl",)
HERE = Path(__file__).resolve().parent.parent / "tests" / "conformance"


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--server-repo", required=True)
    ap.add_argument("--commit", required=True)
    a = ap.parse_args()

    def git(*x: str) -> bytes:
        return subprocess.run(["git", "-C", a.server_repo, *x], capture_output=True, check=True).stdout

    commit = git("rev-parse", "--verify", f"{a.commit}^{{commit}}").decode().strip()
    files = {}
    for name in FILES:
        body = git("show", f"{commit}:conformance/{name}")
        (HERE / name).write_bytes(body)
        files[name] = hashlib.sha256(body).hexdigest()
    (HERE / "PROVENANCE.json").write_text(json.dumps({"server_commit": commit, "files": files}, indent=1) + "\n")
    print(commit, files)


if __name__ == "__main__":
    main()
