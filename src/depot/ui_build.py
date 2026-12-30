"""Build the web interface bundle with Bun when sources are newer than the last build."""

import shutil
import subprocess
from pathlib import Path

from depot.domain.lines import say

UI = Path(__file__).resolve().parents[2] / "ui"
BUILT = Path(__file__).resolve().parent / "interface"
STAMP = ".built"  # written last in BUILT so a failed build stays stale
DESIGN_SYSTEM = Path("vendor") / "wic-design-system"
SKIPPED = {"node_modules", "dist", ".git"}


class UiBuildFailed(Exception):
    """The interface bundle is missing and could not be built with Bun."""


def _newest_source(folders: list[Path], files: list[Path]) -> float:
    found = [p.stat().st_mtime for p in files if p.is_file()]
    for folder in folders:
        found += [
            p.stat().st_mtime
            for p in folder.rglob("*")
            if p.is_file() and not SKIPPED & set(p.relative_to(folder).parts)
        ]
    return max(found)


def built(ui: Path = UI, dist: Path = BUILT, log=say) -> Path:
    """Return BUILT, running bun install and bun run build if sources are newer."""
    stamp = dist / STAMP
    if not ui.is_dir():
        if not stamp.is_file() and not (dist / "index.html").is_file():
            raise UiBuildFailed(
                "this package was installed without its interface: build it in a checkout first "
                "(`depot serve` there does), then install it from there"
            )
        return dist
    root = ui.parent
    packages = root / DESIGN_SYSTEM / "packages"
    if not packages.is_dir() or not any(packages.iterdir()):
        raise UiBuildFailed(f"{root / DESIGN_SYSTEM} is empty: run `git submodule update --init` in {root}")
    if stamp.is_file() and stamp.stat().st_mtime >= _newest_source(
        [ui, packages], [root / "package.json", root / "bun.lock"]
    ):
        return dist
    bun = shutil.which("bun")
    if bun is None:
        raise UiBuildFailed("bun is not installed, or not on the search path")
    log("building the interface (bun install, bun run build)")
    for command, where in (([bun, "install", "--frozen-lockfile"], root), ([bun, "run", "build"], ui)):
        if subprocess.run(command, cwd=where).returncode != 0:
            raise UiBuildFailed(f"`{' '.join(command[1:])}` failed in {where}")
    stamp.write_text("", encoding="utf-8")
    return dist
