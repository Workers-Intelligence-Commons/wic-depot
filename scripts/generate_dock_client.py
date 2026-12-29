"""Make the client of the dock again (depot_app.dock_client, and the version
it is made for, depot_app.dock_client_version) from the copy of the dock's
OpenAPI description the package keeps (src/depot_app/dock.openapi.yaml).
From the repository's folder:

    uv run --no-project scripts/generate_dock_client.py [--check]

To follow a newer dock, copy its openapi.yaml over that copy, then run
this. The generated files are never edited by hand: --check writes nothing,
and fails when they are not what the copy gives."""

import filecmp
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

GENERATOR = "openapi-python-client==0.30.0"
FORMATTER = "ruff==0.17.8"  # what the generator formats with, which reads the Python version from pyproject.toml
APP = Path(__file__).resolve().parents[1] / "src" / "depot_app"
COPY = APP / "dock.openapi.yaml"
IGNORED = {".ruff_cache", "__pycache__"}


def make(folder: Path):
    """Write the client and its version into folder."""
    subprocess.run(["uvx", "--from", GENERATOR, "--with", FORMATTER, "openapi-python-client", "generate", "--path", COPY,
                    "--meta", "none", "--output-path", folder / "dock_client", "--overwrite"], check=True)
    shutil.rmtree(folder / "dock_client" / ".ruff_cache", ignore_errors=True)  # what the generator leaves
    version = re.search(r"^  version: \"?([^\"\n]+)", COPY.read_text(encoding="utf-8"), re.MULTILINE)[1]
    (folder / "dock_client_version.py").write_text(
        f'"""The version of the dock the client is made for. Written by scripts/generate_dock_client.py."""\n\n'
        f'MADE_FOR = "{version}"\n', encoding="utf-8", newline="\n")


def files(folder: Path) -> dict[str, Path]:
    found = [folder / "dock_client_version.py", *(folder / "dock_client").rglob("*")]
    return {one.relative_to(folder).as_posix(): one for one in found
            if one.is_file() and not IGNORED & set(one.relative_to(folder).parts)}


def apart(made: Path) -> list[str]:
    """The files of the package that are not those made, one missing or added among them."""
    ours, theirs = files(APP), files(made)
    return sorted(name for name in ours.keys() | theirs.keys() if name not in ours or name not in theirs
                  or not filecmp.cmp(ours[name], theirs[name], shallow=False))


if __name__ == "__main__":
    if "--check" not in sys.argv[1:]:
        make(APP)
    else:
        with tempfile.TemporaryDirectory() as folder:
            shutil.copy(APP.parents[1] / "pyproject.toml", folder)
            make(Path(folder))
            if found := apart(Path(folder)):
                sys.exit(f"not what {COPY.name} gives: {', '.join(found)}; run scripts/generate_dock_client.py")
        print("the client is what the description gives")
