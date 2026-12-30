"""Collect Go dependency notices for the release and check each finished binary."""

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


BUNDLE = Path("THIRD_PARTY_LICENSES.txt")
COMMANDS = ("./cmd/ptah", "./cmd/ptah-compat", "./cmd/ptah-ls")
LICENSE = re.compile(r"(?:licen[cs]e|copying)(?:[.-].+)?", re.I)
NOTICE = re.compile(r"(?:notice|copyright)(?:[.-].+)?", re.I)


def collect(directory):
    files = []
    licensed = False
    for path in sorted(directory.iterdir()):
        if not (LICENSE.fullmatch(path.name) or NOTICE.fullmatch(path.name)):
            continue
        if not path.is_file() or path.is_symlink() or path.suffix == ".go":
            continue
        data = path.read_bytes()
        if not data.strip():
            raise ValueError(f"empty notice {path.name}")
        licensed |= bool(LICENSE.fullmatch(path.name))
        files.append(f"--- {path.name} ---\n".encode() + data + b"\n")
    if not licensed:
        raise ValueError("no license text")
    return b"\n".join(files)


def modules():
    found = {}
    template = "{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}"
    for system in ("darwin", "linux", "windows"):
        for arch in ("amd64", "arm64"):
            env = dict(os.environ, GOOS=system, GOARCH=arch, CGO_ENABLED="0")
            output = subprocess.check_output(
                ["go", "list", "-mod=readonly", "-deps", "-f", template, *COMMANDS],
                env=env, text=True,
            )
            for line in output.splitlines():
                if not line:
                    continue
                name, version, directory = line.split(" ", 2)
                if not version or not directory:
                    raise ValueError(f"unversioned dependency {name}")
                found[f"{name}@{version}"] = Path(directory)
    if not found:
        raise ValueError("go list returned no dependencies")
    return found


def generate():
    parts = [
        b"Third-party software distributed with Ptah\n\n"
        b"This bundle covers all release targets. For the source of each Go module,\n"
        b"run go mod download -json MODULE@VERSION and open the reported Dir.\n"
        b"The Go distribution is available from https://go.dev/dl/.\n"
    ]
    go_root = Path(subprocess.check_output(["go", "env", "GOROOT"], text=True).strip())
    parts.append(b"Go standard library\n" + collect(go_root))
    dependencies = modules()
    for module, directory in sorted(dependencies.items()):
        try:
            texts = collect(directory)
        except (ValueError, OSError) as exc:
            raise ValueError(f"{module}: {exc}") from exc
        parts.append(f"Module: {module}\n".encode() + texts)
    BUNDLE.write_bytes(b"\n".join(parts))
    print(f"Collected licenses for {len(dependencies)} modules")


def verify(binary):
    output = subprocess.check_output(["go", "version", "-m", binary], text=True)
    linked = set()
    for line in output.splitlines():
        fields = line.split()
        if not fields:
            continue
        if fields[0] == "=>":
            raise ValueError(f"{binary} links a replacement module")
        if fields[0] == "dep":
            linked.add(f"{fields[1]}@{fields[2]}")
    if not linked:
        raise ValueError(f"{binary} has no readable module list")
    covered = {line[8:].decode() for line in BUNDLE.read_bytes().splitlines()
               if line.startswith(b"Module: ")}
    missing = sorted(linked - covered)
    if missing:
        raise ValueError(f"{binary} lacks license coverage for {missing}")
    print(f"Verified {len(linked)} linked modules in {binary}")


def selftest():
    with tempfile.TemporaryDirectory() as root:
        path = Path(root)
        (path / "NOTICE").write_bytes(b"Example notice")
        try:
            collect(path)
        except ValueError as exc:
            if str(exc) != "no license text":
                raise
        else:
            raise ValueError("a notice alone passed as a license")
        (path / "COPYING").write_bytes(b"Example text")
        (path / "LICENSE.BSD").write_bytes(b"Second text")
        data = collect(path)
        for text in (b"Example text", b"Second text", b"Example notice"):
            if text not in data:
                raise ValueError(f"lost {text}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", metavar="BINARY")
    args = parser.parse_args()
    if args.verify:
        verify(args.verify)
    else:
        selftest()
        generate()


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
