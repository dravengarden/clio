#!/usr/bin/env python3
"""Reject private hostnames, personal paths, and build paths.

Usage:
  scan-private-strings.py --tree [REPOSITORY_ROOT]
  scan-private-strings.py ARTIFACT...

Tree mode scans every Git-tracked and untracked-but-not-ignored file. Artifact
mode opens release archives (.tar.gz, .tgz, .crate, .whl, .zip) member by
member and scans other files as raw bytes, so native executables are checked
through their printable strings.

Generic patterns are listed in plain text. Owner-specific names (internal
hostnames, fleet and control-plane names) are listed only as SHA-256 digests
of lower-case alphanumeric tokens so that this public file does not itself
publish them. Set CLIO_PRIVATE_STRINGS_FILE to a file outside the repository
with one extra regular expression per line to add local-only patterns.
"""

from __future__ import annotations

import hashlib
import io
import os
import pathlib
import re
import subprocess
import sys
import tarfile
import zipfile

# Patterns rejected everywhere.
COMMON_PATTERNS = [
    re.compile(rb"/home/[A-Za-z0-9_.-]+"),
    re.compile(rb"/Users/[A-Za-z0-9_.-]+"),
    re.compile(rb"/srv/[s]torage\b"),
    re.compile(rb"\.ts\.net\b"),
    # Carrier-grade NAT range used by overlay networks.
    re.compile(rb"\b100\.(?:6[4-9]|[7-9][0-9]|1[01][0-9]|12[0-7])\.[0-9]{1,3}\.[0-9]{1,3}\b"),
]

# Text sources: any "<label>.internal" name.
TREE_PATTERNS = [
    re.compile(rb"\b[A-Za-z0-9-]+\.internal\b"),
]

# Patterns rejected only in built artifacts: sandbox and store paths, and
# ".internal" only in URL or host form (compiled code contains unrelated
# symbol names that end in that suffix).
ARTIFACT_PATTERNS = [
    re.compile(rb"(?:[a-z]+://|@)[A-Za-z0-9.-]*\.internal\b"),
    re.compile(rb"/nix/store/[0-9a-z]{32}-"),
    re.compile(rb"/build/(?:source|cargo-vendor-dir)\b"),
]

# sha256(lower-case token) of private names. Tokens are maximal runs of
# [A-Za-z0-9]; add a name with:
#   printf %s NAME | sha256sum
PRIVATE_TOKEN_DIGESTS = {
    "7a4ab4e238e58d7c377ca24cc4a86084682591d172773463c7d0804fc357d0da",
    "6985640856c5af76417c4bdac46ae0b512f070c7b4241c87ec5ba84cf6b55c18",
    "0139bc5debaaa4b84e9341efb6ffa3e470f45a084742310e8f0b63ea83380168",
    "a84571394b5e99fe70aae39ece25f844acbaf83479e27f39a30732e092b19677",
    "0454d527a7fa92d74a43d6470a274c87b0383fce739c0d1ac17c973c57f1c60c",
    "98cb60970d325ce2c00a24a1d5c1a73f31d47b2f7fc54ef434ff702057d3fcec",
    "b16b7c1ad35ee765c910d755e8f118ce8c93851b66cc56ae1449cdcc96b8b9da",
    "cfa64ec0f2f473fc09e2184ef9d9a5ece8ac49da1d7c877aa37d09622c7d2e23",
    "6d1173c424c75d203bbcac1f480ecee0f4db7d4a457c008961fde94f61117d63",
}

PRINTABLE_RUN = re.compile(rb"[\x20-\x7e\t]{4,}")
TOKEN = re.compile(rb"[A-Za-z0-9]+")
TREE_EXCLUDED_PREFIXES = ("rust/target/", "target/", "ts/node_modules/", "ts/dist/")
MAX_MEMBER_BYTES = 256 * 1024 * 1024


def extra_patterns() -> list[re.Pattern[bytes]]:
    path = os.environ.get("CLIO_PRIVATE_STRINGS_FILE")
    if not path:
        return []
    patterns = []
    for line in pathlib.Path(path).read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            patterns.append(re.compile(line.encode()))
    return patterns


class Scanner:
    def __init__(self, artifact_mode: bool) -> None:
        self.patterns = COMMON_PATTERNS + extra_patterns()
        self.patterns += ARTIFACT_PATTERNS if artifact_mode else TREE_PATTERNS
        self.findings: list[str] = []
        self._digest_cache: dict[bytes, bool] = {}

    def _private_token(self, token: bytes) -> bool:
        token = token.lower()
        cached = self._digest_cache.get(token)
        if cached is None:
            cached = hashlib.sha256(token).hexdigest() in PRIVATE_TOKEN_DIGESTS
            if len(self._digest_cache) < 1_000_000:
                self._digest_cache[token] = cached
        return cached

    def scan_bytes(self, label: str, data: bytes) -> None:
        for run in PRINTABLE_RUN.findall(data):
            for pattern in self.patterns:
                match = pattern.search(run)
                if match:
                    self.findings.append(
                        f"{label}: matches {pattern.pattern.decode()!r}: "
                        f"{match.group(0).decode(errors='replace')}"
                    )
            for token in TOKEN.findall(run):
                if self._private_token(token):
                    # Do not echo the private token itself.
                    self.findings.append(f"{label}: contains a private name token")
                    break

    def scan_artifact(self, path: pathlib.Path) -> None:
        name = path.name
        if name.endswith((".tar.gz", ".tgz", ".crate")):
            with tarfile.open(path, "r:gz") as archive:
                for member in archive.getmembers():
                    if member.issym() or member.islnk():
                        self.findings.append(f"{path}!{member.name}: archive contains a link")
                        continue
                    if not member.isfile():
                        continue
                    if member.size > MAX_MEMBER_BYTES:
                        raise SystemExit(f"{path}!{member.name}: member too large")
                    stream = archive.extractfile(member)
                    assert stream is not None
                    self.scan_bytes(f"{path.name}!{member.name}", stream.read())
                    self.scan_bytes(f"{path.name}!<name>", member.name.encode())
        elif name.endswith((".whl", ".zip")):
            with zipfile.ZipFile(path) as archive:
                for info in archive.infolist():
                    if info.is_dir():
                        continue
                    if info.file_size > MAX_MEMBER_BYTES:
                        raise SystemExit(f"{path}!{info.filename}: member too large")
                    self.scan_bytes(f"{path.name}!{info.filename}", archive.read(info))
                    self.scan_bytes(f"{path.name}!<name>", info.filename.encode())
        else:
            self.scan_bytes(str(path), path.read_bytes())


def tree_files(root: pathlib.Path) -> list[pathlib.Path]:
    output = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        check=True,
        capture_output=True,
    ).stdout
    files = []
    for raw in output.split(b"\0"):
        if not raw:
            continue
        relative = raw.decode()
        if relative.startswith(TREE_EXCLUDED_PREFIXES):
            continue
        path = root / relative
        if path.is_file() and not path.is_symlink():
            files.append(path)
    return files


def main(argv: list[str]) -> int:
    if not argv or argv[0] in {"-h", "--help"}:
        print(__doc__.strip())
        return 0 if argv else 2
    if argv[0] == "--tree":
        root = pathlib.Path(argv[1] if len(argv) > 1 else ".").resolve()
        scanner = Scanner(artifact_mode=False)
        files = tree_files(root)
        for path in files:
            scanner.scan_bytes(str(path.relative_to(root)), path.read_bytes())
            scanner.scan_bytes(f"{path.relative_to(root)}!<name>", str(path.relative_to(root)).encode())
        scanned = f"{len(files)} tree files"
    else:
        scanner = Scanner(artifact_mode=True)
        for argument in argv:
            scanner.scan_artifact(pathlib.Path(argument))
        scanned = f"{len(argv)} artifacts"
    if scanner.findings:
        for finding in sorted(set(scanner.findings)):
            print(finding, file=sys.stderr)
        print(f"private-string scan FAILED ({scanned})", file=sys.stderr)
        return 1
    print(f"private-string scan OK ({scanned})")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
