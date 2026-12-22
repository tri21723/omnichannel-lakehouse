"""Emit a hash-locked CPython 3.11 Linux wheel set from pip's resolution report."""

import json
import sys

for package in sorted(json.load(sys.stdin)["install"], key=lambda p: p["metadata"]["name"].lower()):
    meta = package["metadata"]
    sha = package["download_info"]["archive_info"]["hashes"]["sha256"]
    print(f'{meta["name"]}=={meta["version"]} --hash=sha256:{sha}')
