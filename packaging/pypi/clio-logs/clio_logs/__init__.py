"""Launcher for the native clio executable bundled in this wheel."""

import os
import sys
from importlib.resources import files
from pathlib import Path


def native_path() -> Path:
    """Return the absolute path of the bundled clio executable."""
    return Path(str(files("clio_logs").joinpath("native", "clio")))


def main() -> None:
    binary = native_path()
    if os.environ.get("CLIO_PYPI_PRINT_NATIVE_PATH") == "1":
        print(binary)
        return
    try:
        os.execv(binary, [str(binary), *sys.argv[1:]])
    except OSError as error:
        print(f"clio: failed to start {binary}: {error}", file=sys.stderr)
        raise SystemExit(1) from error
