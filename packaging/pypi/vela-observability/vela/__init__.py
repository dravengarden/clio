"""Launcher for the native vela executable bundled in this wheel."""

import os
import sys
from importlib.resources import files
from pathlib import Path


def native_path() -> Path:
    """Return the absolute path of the bundled vela executable."""
    return Path(str(files("vela").joinpath("native", "vela")))


def main() -> None:
    binary = native_path()
    if os.environ.get("VELA_PYPI_PRINT_NATIVE_PATH") == "1":
        print(binary)
        return
    try:
        os.execv(binary, [str(binary), *sys.argv[1:]])
    except OSError as error:
        print(f"vela: failed to start {binary}: {error}", file=sys.stderr)
        raise SystemExit(1) from error
