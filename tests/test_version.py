"""The version of the service, written once, in pyproject.toml, and the
version of the dock its client is made for."""

import io
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
import yaml

from depot_app.dock import Dock, DockError, DockOfAnotherVersion, served_by
from depot_app.dock_client_version import MADE_FOR
from depot_app.version import VERSION
from running import running
from stand_in_dock import TOKEN

ROOT = Path(__file__).parents[1]


def test_the_version_is_the_same_wherever_it_is_said():
    written = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    said = yaml.safe_load((ROOT / "openapi.yaml").read_text())["info"]["version"]
    assert VERSION == written == said
    copied = yaml.safe_load((ROOT / "src" / "depot_app" / "dock.openapi.yaml").read_text())["info"]["version"]
    assert MADE_FOR == copied


def test_the_service_says_its_version_when_asked_for_its_health(make_depot, tmp_path):
    with running(tmp_path, make_depot().address) as service:
        status, headers, body = service.ask("GET", "/v1/health")
        assert (status, headers["Service-Version"], body) == (204, VERSION, b"")


@pytest.mark.parametrize("made_for, version, served", [
    ("0.1.0", "0.1.0", True), ("0.1.0", "0.1.9", True), ("0.1.4", "0.1.0", True), ("0.1.0", "0.2.0", False),
    ("0.1.0", "1.1.0", False), ("0.10.0", "0.1.0", False), ("1.2.0", "1.9.3", True), ("1.2.0", "2.2.0", False),
    ("1.2.0", "0.2.0", False), ("0.1.0", "", False), ("0.1.0", "1", False), ("0.1.0", "0.1", False),
    ("0.1.0", "0.1.0.0", False), ("0.1.0", "0.1.x", False), ("0.1.0", "v0.1.0", False)])
def test_a_client_is_served_by_the_versions_that_follow_its_description(monkeypatch, made_for, version, served):
    monkeypatch.setattr("depot_app.dock.MADE_FOR", made_for)
    assert served_by(version) is served


@pytest.mark.parametrize("version, update", [("0.2.0", "this depot"), ("0.0.9", "the dock"), (None, "the dock"),
                                             ("garbage", "the dock")])
def test_a_dock_of_another_version_is_asked_nothing_and_named_with_both_versions(dock_service, version, update):
    dock_service.version = version
    dock = Dock(dock_service.url, TOKEN)
    for ask in (lambda: dock.folders("backups/"), lambda: dock.get_json("a.json"), lambda: dock.put_json("a.json", {}),
                lambda: dock.has_content("0" * 64), lambda: dock.put_content("0" * 64, io.BytesIO(b"1")),
                lambda: dock.read_content("0" * 64, io.BytesIO())):
        with pytest.raises(DockOfAnotherVersion) as told:
            ask()
        assert isinstance(told.value, DockError)
        assert dock_service.url in str(told.value) and MADE_FOR in str(told.value)
        assert (version or "tells no version") in str(told.value) and f"update {update}" in str(told.value)
    assert set(dock_service.asked) == {"getHealth"}


def test_a_dock_is_asked_its_version_once_then_again_after_a_while(dock_service, monkeypatch):
    dock = Dock(dock_service.url, TOKEN)
    dock.folders("backups/")
    dock.folders("backups/")
    assert dock_service.asked.count("getHealth") == 1
    monkeypatch.setattr("depot_app.dock.CHECKED", 0)
    dock_service.version = "0.2.0"  # updated under the depot
    with pytest.raises(DockOfAnotherVersion):
        dock.folders("backups/")


@pytest.mark.long
def test_the_client_is_what_the_description_gives_and_the_check_sees_a_change(tmp_path):
    """The generator comes from the network, once."""
    copy = tmp_path / "copy"
    shutil.copytree(ROOT / "src", copy / "src", ignore=shutil.ignore_patterns("interface", "__pycache__"))
    shutil.copytree(ROOT / "scripts", copy / "scripts")
    shutil.copy(ROOT / "pyproject.toml", copy)

    def checked() -> subprocess.CompletedProcess:
        return subprocess.run([sys.executable, str(copy / "scripts" / "generate_dock_client.py"), "--check"],
                              capture_output=True, text=True, timeout=300)
    assert checked().returncode == 0
    app = copy / "src" / "depot_app"
    one = app / "dock_client" / "client.py"
    one.write_text(one.read_text() + "\n# by hand\n")
    assert checked().returncode == 1 and "client.py" in checked().stderr
    one.write_text(one.read_text().removesuffix("\n# by hand\n"))
    described = (app / "dock.openapi.yaml").read_text()
    changed, times = re.subn(r'^  version: "?\d+\.\d+\.\d+"?$', '  version: "99.0.0"', described, flags=re.M)
    assert times == 1
    (app / "dock.openapi.yaml").write_text(changed)
    assert checked().returncode == 1 and "dock_client_version.py" in checked().stderr
    (app / "dock.openapi.yaml").write_text(described)
    next((app / "dock_client" / "api" / "runs").glob("list_runs.py")).unlink()
    assert checked().returncode == 1 and "list_runs.py" in checked().stderr
