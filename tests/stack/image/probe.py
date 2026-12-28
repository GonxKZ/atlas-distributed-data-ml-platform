"""Runs inside a container of the image and writes down who it is and what it can do."""

import json
import os
import socket
import sys
from pathlib import Path


def writable(folder: str) -> bool:
    try:
        (Path(folder) / "probe").touch()
    except OSError:
        return False
    return True


status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text(encoding="utf-8").splitlines())
found = {
    "uid": os.getuid(),
    "capabilities": int(status["CapEff"], 16),
    "networks": [name for _, name in socket.if_nameindex()],
    "writable": [folder for folder in ("/", "/opt/atlas", "/etc", "/data", "/tmp") if writable(folder)],
    "commit": os.environ["ATLAS_MODELS_GIT_COMMIT"],
}
Path(sys.argv[1]).write_text(json.dumps(found), encoding="utf-8")
