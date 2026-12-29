"""The README's commands and settings, held to the program."""

import itertools
import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

import pytest
from running import running

from depot import About, Declaration, Depot, NewText, backup
from depot_app import parser
from depot_app.limits import Limits
from depot_app.web.hosts import SETTING

ROOT = Path(__file__).parents[1]
README = (ROOT / "README.md").read_text(encoding="utf-8")
BLOCKS = re.findall(r"^```sh\n(.*?)^```", README, re.M | re.S)


def commands() -> list[list[str]]:
    """The words after `depot` of each of its commands the README gives."""
    found = []
    for block in BLOCKS:
        for line in re.sub(r"'[^']*\n[^']*'", "''", block).splitlines():  # without the bodies of several lines
            words = shlex.split(line)
            for before in (["uv", "run", "depot"], ["-T", "depot", "depot"], ["exec", "depot", "depot"],
                           ["--rm", "depot", "depot"]):
                for at in range(len(words) - len(before) + 1):
                    if words[at:at + len(before)] == before:
                        found.append(list(itertools.takewhile(lambda one: one != "&&", words[at + len(before):])))
    return found


def test_each_depot_command_of_the_readme_is_one_the_program_takes():
    given = commands()
    assert {words[0] for words in given} >= {"new", "serve", "license", "backup", "restore"}
    for words in given:
        parser().parse_args(words)


def test_the_first_text_of_the_readme_is_taken_as_written(tmp_path):
    depot = Depot.new(str(tmp_path / "my-depot.sqlite"), About("my-depot", "Your name", "you@example.org"))
    depot.add_license("CC0-1.0", "Creative Commons Zero v1.0 Universal", "the text")
    [block] = [block for block in BLOCKS if "/api/texts" in block]
    words = shlex.split(block.replace("\\\n", " "))
    at = words.index("http://localhost:8000/api/texts")
    header, body = words[words.index("-H", at) + 1], words[words.index("-d", at) + 1]
    with running(tmp_path, depot.address) as service:
        name, value = header.split(": ")
        status, _, answer = service.ask("POST", "/api/texts", body.encode(), {name: value})
        assert (status, json.loads(answer)) == (200, {"id": "my-depot-1"})


@pytest.mark.skipif(sys.platform == "win32", reason="it runs the commands in a POSIX shell")
@pytest.mark.parametrize("what", ["the depot is lost", "the depot is there"])
def test_the_restore_of_the_readme_run_as_written_gives_the_depot_back(tmp_path, dock, what):
    depot = Depot.new(str(tmp_path / "my-depot.sqlite"), About("my-depot", "Your name", "you@example.org"))
    depot.add_license("CC0-1.0", "Creative Commons Zero v1.0 Universal", "the text")
    text = NewText(text="sent", licenses=("CC0-1.0",))
    depot.add([text], Declaration("Your name", "you@example.org", True))
    backup(depot, dock)
    depot.add([text], Declaration("Your name", "you@example.org", True))
    depot.db.close()
    if what == "the depot is lost":
        for suffix in ("", "-wal", "-shm"):
            (tmp_path / f"my-depot.sqlite{suffix}").unlink(missing_ok=True)
    [block] = [one for one in BLOCKS if "uv run depot restore" in one]
    uv = tmp_path / "bin" / "uv"  # `uv run depot`, as this test's own Python runs it, but `serve`, which does not end
    uv.parent.mkdir()
    uv.write_text(f'#!/bin/sh\nshift 2\n[ "$1" = serve ] || exec "{sys.executable}" -c "import sys; from depot_app import main; sys.exit(main())" "$@"\n')
    uv.chmod(0o755)
    subprocess.run(["sh", "-e", "-c", block], cwd=tmp_path, check=True, timeout=120, env={
        **os.environ, "PATH": f"{uv.parent}{os.pathsep}{os.environ['PATH']}", "DEPOT": "my-depot.sqlite"})
    again = Depot.open(str(tmp_path / "my-depot.sqlite"))
    assert again.sql("SELECT text FROM texts") == [{"text": "sent"}]
    assert len(list((tmp_path / "before" / "my-depot.sqlite.waiting").glob("*.changeset"))) == 1  # kept, never sent
    assert backup(again, dock)["full"] is not None


def test_the_readme_names_every_setting_and_no_other():
    table = README.split("## Settings")[1].split("## Documents")[0]
    named = set(re.findall(r"`([A-Z_]{4,})`", table))
    assert named == {"DEPOT", "DEPOT_URL", SETTING, "DOCK", "DOCK_TOKEN",
                     *(f"DEPOT_{name.upper()}" for name in Limits._fields)}


def test_the_readme_says_the_monograms_are_not_free_to_reuse():
    [said] = [one for one in README.split("\n\n") if "monograms" in one]
    assert "all rights on them are reserved" in " ".join(said.split())


def test_the_pages_and_the_commands_name_no_other_program():
    """Besides the keys under which a browser keeps a person's choices, whose names would lose them if changed."""
    kept = re.compile(r'const \w+ = "wpt[.-][\w.-]+";')
    for file in [*(ROOT / "ui" / "src").rglob("*.ts*"), ROOT / "ui" / "index.html",
                 ROOT / "src" / "depot_app" / "__init__.py", ROOT / "openapi.yaml"]:
        text = kept.sub("", file.read_text(encoding="utf-8"))
        assert not re.search(r"\bwpt\b|\bfreight\b", text, re.I), file


@pytest.mark.parametrize("document", ["README.md", "CONTRIBUTING.md", *(f"docs/{one.name}" for one in
                                                                       (ROOT / "docs").glob("*.md"))])
def test_a_document_points_only_to_files_that_exist(document):
    path = ROOT / document
    for link in re.findall(r"\]\(([^)#:]+)(?:#[^)]*)?\)", path.read_text(encoding="utf-8")):
        assert (path.parent / link).exists(), link
