"""Install Hadoop's Windows helper files (winutils.exe and hadoop.dll).

On Windows, Spark cannot copy a jar, write Parquet, or load the Iceberg and S3
runtimes without them: Hadoop's local file system calls winutils.exe for file
permissions and hadoop.dll for native I/O, and looks for both under
``%HADOOP_HOME%\\bin``. Apache does not publish Windows builds of them. This
script downloads the community builds from github.com/cdarlint/winutils at one
pinned commit, checks the SHA-256 of each file against the values below, and
only then writes them. A file that does not match is never installed.

The pinned build is Hadoop 3.3.5, the nearest published build to the Hadoop
3.3.4 that PySpark 3.5 bundles. It is the only build tested by this project's
Windows CI job. PySpark 4.1 bundles Hadoop 3.4.2 and is not tested on Windows.

Both files import MSVCR100.dll, the Microsoft Visual C++ 2010 (x64) runtime. Install it
first (``winget install --id Microsoft.VCRedist.2010.x64 -e``); without it every call exits
with 0xC0000135 (-1073741515) and Spark fails to write files.

Usage (PowerShell)::

    python scripts\\install_winutils.py                 # installs under %USERPROFILE%\\hadoop
    python scripts\\install_winutils.py --dest C:\\hadoop
    python scripts\\install_winutils.py --check          # verify an existing install

It prints the two settings to make; ``--github-env`` writes them for a GitHub
Actions job instead. Exit 0 on success, 1 when a download or checksum fails.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import sys
import urllib.request
from pathlib import Path

COMMIT = "7386986d5d8a079b5cd4464f4599766dd27e7d13"
HADOOP = "3.3.5"
BASE = f"https://raw.githubusercontent.com/cdarlint/winutils/{COMMIT}/hadoop-{HADOOP}/bin/"
FILES = {
    "winutils.exe": "a0ca6e358357c41ef56ebdb02c38e4a4d55da7ca7a13001678bb2ef7d644adea",
    "hadoop.dll": "d3dd64afdc85f2a7eb5345abf2ecaa744b0a157de40859313337d47f81ee1c7b",
}
MAX_BYTES = 1_000_000


class InstallError(Exception):
    pass


def sha256_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def download(name: str, opener=None) -> bytes:
    url = BASE + name
    opener = opener or urllib.request.urlopen
    try:
        with opener(url, timeout=60) as response:
            data = response.read(MAX_BYTES + 1)
    except OSError as exc:
        raise InstallError(f"could not download {url}: {exc}") from None
    if len(data) > MAX_BYTES:
        raise InstallError(f"{url} is larger than {MAX_BYTES} bytes")
    return data


def install(dest: Path, opener=None) -> Path:
    """Download, verify, and write both files. Returns the bin directory."""
    fetched = {}
    for name, expected in FILES.items():
        data = download(name, opener)
        got = sha256_of(data)
        if got != expected:
            raise InstallError(f"{name} failed verification: sha256 {got}, expected {expected}")
        fetched[name] = data
    bin_dir = dest / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    for name, data in fetched.items():
        (bin_dir / name).write_bytes(data)
    return bin_dir


def runtime_missing() -> bool:
    """True on Windows when MSVCR100.dll, which both files import, cannot be loaded."""
    if os.name != "nt":
        return False
    import ctypes

    try:
        ctypes.WinDLL("msvcr100")
    except OSError:
        return True
    return False


def check(dest: Path) -> list[str]:
    """Return what is wrong with an existing install; empty when it is good."""
    problems = []
    for name, expected in FILES.items():
        path = dest / "bin" / name
        if not path.is_file():
            problems.append(f"{path} is missing")
        elif sha256_of(path.read_bytes()) != expected:
            problems.append(f"{path} does not match the pinned sha256")
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--dest",
        type=Path,
        default=Path(os.environ.get("USERPROFILE", str(Path.home()))) / "hadoop",
        help="HADOOP_HOME to create (files go in <dest>\\bin)",
    )
    parser.add_argument("--check", action="store_true", help="verify an existing install")
    parser.add_argument(
        "--github-env",
        action="store_true",
        help="append HADOOP_HOME to $GITHUB_ENV and the bin folder to $GITHUB_PATH",
    )
    args = parser.parse_args(argv)
    dest = args.dest.resolve()
    if args.check:
        problems = check(dest)
        for problem in problems:
            print(f"winutils: {problem}", file=sys.stderr)
        if not problems:
            print(f"winutils: {dest} matches the pinned Hadoop {HADOOP} files")
        return 1 if problems else 0
    try:
        bin_dir = install(dest)
    except InstallError as exc:
        print(f"winutils: {exc}", file=sys.stderr)
        return 1
    print(f"winutils: installed Hadoop {HADOOP} winutils.exe and hadoop.dll in {bin_dir}")
    if runtime_missing():
        print(
            "winutils: MSVCR100.dll was not found. Both files need the Microsoft Visual C++ "
            "2010 Redistributable (x64): winget install --id Microsoft.VCRedist.2010.x64 -e",
            file=sys.stderr,
        )
    if args.github_env:
        with open(os.environ["GITHUB_ENV"], "a", encoding="utf-8") as handle:
            handle.write(f"HADOOP_HOME={dest}\n")
        with open(os.environ["GITHUB_PATH"], "a", encoding="utf-8") as handle:
            handle.write(f"{bin_dir}\n")
    else:
        print("Now set these, then open a new PowerShell window:")
        print(f'  setx HADOOP_HOME "{dest}"')
        print(f'  setx PATH "{bin_dir};%PATH%"')
        print("To use them in this window too:")
        print(f'  $env:HADOOP_HOME = "{dest}"; $env:Path = "{bin_dir};$env:Path"')
    return 0


if __name__ == "__main__":
    sys.exit(main())
