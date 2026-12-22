"""Send the credential through stdin, never through the command line."""

import re
import subprocess
import sys
from pathlib import Path

password = dict(
    line.split("=", 1)
    for line in Path(".env").read_text().splitlines()
    if line.startswith("APP_RO_DB_PASSWORD=")
)["APP_RO_DB_PASSWORD"]
if not re.fullmatch("[a-zA-Z0-9_-]{24,128}", password):
    raise ValueError("Expected a generated app password")
script = r"\set password " + password + "\n" + Path("docker/app/grants.psql").read_text()
subprocess.run(sys.argv[1:], input=script, text=True, check=True)
