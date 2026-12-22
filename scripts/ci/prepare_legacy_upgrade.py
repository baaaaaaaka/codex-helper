#!/usr/bin/env python3
"""Compile a pinned historical caller, changing only its test HTTP transport.

No production contract code is copied from HEAD or patched in the old source.
The published-artifact release gate additionally runs the unmodified old binary.
"""
import argparse
import hashlib
import io
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import urllib.request

COMMIT = "27a1c281395d7fdf86217fa5423ee4ece1a73a60"  # v0.1.22-rc.96
NATIVE_COMMIT = "b1cd1dd5b82fc333f555dc0544b7a5bb75e2f56e"  # v0.1.22-rc.104
SAFE_NATIVE_COMMIT = "4fe7a9863e1aacf5ca4c0b9ffa6efce7699cc839"  # v0.1.23-rc.44

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scratch", required=True)
    parser.add_argument("--baseline", choices=("legacy", "native", "safe-native", "pre-protocol"), default="legacy")
    parser.add_argument("--archive", default="")
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[2]
    scratch = Path(args.scratch).resolve()
    if args.baseline == "pre-protocol":
        if os.name != "nt":
            raise RuntimeError("pre-protocol binary fixture requires Windows")
        binary = scratch / "rc83.exe"
        expected = "5ab3b226f1891ca619d63de8c9344b8d692eb7cde31c500806d22742725d2897"
        url = "https://github.com/baaaaaaaka/codex-helper/releases/download/v0.1.22-rc.83/codex-proxy_0.1.22-rc.83_windows_amd64.exe"
        digest = hashlib.sha256()
        with urllib.request.urlopen(url, timeout=120) as response, binary.open("wb") as output:
            while chunk := response.read(1 << 20):
                digest.update(chunk)
                output.write(chunk)
        if digest.hexdigest() != expected:
            raise RuntimeError("pre-protocol release fixture checksum mismatch")
        print(binary, flush=True)
        return
    commit, label, version, archive_env = {
        "legacy": (COMMIT, "rc96", "v0.1.22-rc.96", "CXP_LEGACY_ARCHIVE"),
        "native": (NATIVE_COMMIT, "rc104", "v0.1.22-rc.104", "CXP_NATIVE_ARCHIVE"),
        "safe-native": (SAFE_NATIVE_COMMIT, "safe-native", "v0.1.23-rc.44", "CXP_SAFE_NATIVE_ARCHIVE"),
    }[args.baseline]
    archive_path = args.archive or os.environ.get(archive_env, "")
    source = scratch / (label + "-source")
    source.mkdir(parents=True)
    # Prefer the exact local object (offline development), otherwise GitHub's
    # immutable commit archive. Release tags can never silently change it.
    archived = subprocess.run(["git", "archive", commit], cwd=repo, capture_output=True) if not archive_path else None
    if archive_path:
        data, strip = Path(archive_path).read_bytes(), False
        identified = subprocess.run(["git", "get-tar-commit-id"], input=data, capture_output=True, check=True)
        if identified.stdout.decode().strip() != commit:
            raise RuntimeError("legacy archive does not identify the pinned commit")
    elif archived.returncode == 0:
        data, strip = archived.stdout, False
    else:
        with urllib.request.urlopen(f"https://api.github.com/repos/baaaaaaaka/codex-helper/tarball/{commit}", timeout=120) as response:
            data, strip = response.read(), True
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        for item in archive:
            if strip:
                item.name = "/".join(item.name.split("/")[1:])
            if item.name:
                # The pinned tree contains regular files and directories only.
                # Keep this usable in the Docker harness's Python 3.11 too.
                destination = (source / item.name).resolve()
                if not destination.is_relative_to(source) or not (item.isfile() or item.isdir()):
                    raise RuntimeError("unsafe historical archive member")
                archive.extract(item, source)
    shutil.copyfile(repo / "internal/candidateupdate/testdata/legacy_release_transport.go", source / "cmd/codex-proxy/upgrade_fixture.go")
    binary = scratch / (label + (".exe" if os.name == "nt" else ""))
    subprocess.run(["go", "build", "-trimpath", "-ldflags", "-X github.com/baaaaaaaka/codex-helper/internal/cli.version=" + version, "-o", str(binary), "./cmd/codex-proxy"], cwd=source, check=True)
    print(binary, flush=True)

if __name__ == "__main__":
    main()
