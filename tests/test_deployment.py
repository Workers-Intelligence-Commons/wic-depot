"""The files that run the depot in containers: compose.yaml at the root, for
anyone's own depot, and deploy/, for the public one. What they say is read in
the usual run; what they do is tried with a Docker that runs, under the
marker docker, on free ports of this machine alone."""

import json
import os
import re
import shutil
import socket
import ssl
import subprocess
from http.client import HTTPConnection, HTTPSConnection
from pathlib import Path

import pytest
import yaml

from running import until

ROOT = Path(__file__).parents[1]
DOMAIN = "depot.workers-intelligence-commons.org"
NAMED = {"DEPOT_NAME": "essai", "DEPOT_MAINTAINER": "Ada Lovelace", "DEPOT_TAKEDOWN_CONTACT": "ada@example.org"}
PERSON = {"name": "Ada Lovelace", "email": "ada@example.org", "accepted": True}


def test_every_image_is_pinned_by_its_digest():
    for file in ("Dockerfile", "deploy/Dockerfile", "deploy/nginx/Dockerfile"):
        for line in (ROOT / file).read_text().splitlines():
            if line.startswith("FROM "):
                assert re.search(r"@sha256:[0-9a-f]{64}( AS \w+)?$", line), (file, line)
    for file in ("compose.yaml", "deploy/compose.yaml"):
        for name, service in yaml.safe_load((ROOT / file).read_text())["services"].items():
            assert "build" in service or re.search(r"@sha256:[0-9a-f]{64}$", service["image"]), (file, name)


def test_the_compose_file_opens_the_depot_to_this_machine_alone_and_as_an_ordinary_user():
    services = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]
    depot, caddy = services["depot"], services["caddy"]
    assert all(port.startswith("127.0.0.1:") for port in depot["ports"]) and caddy["profiles"] == ["https"]
    assert depot["user"].endswith(":-1000:1000}") and depot["cap_drop"] == ["ALL"] and depot["restart"]
    assert re.search(r"^USER 1000", (ROOT / "Dockerfile").read_text(), re.M)


def test_every_setting_the_service_reads_is_in_the_example_and_reaches_the_container():
    from depot_app.limits import Limits
    from depot_app.web.hosts import SETTING
    settings = {f"DEPOT_{name.upper()}" for name in Limits._fields} | {SETTING, "DEPOT_URL", "DOCK", "DOCK_TOKEN", *NAMED}
    given = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]["depot"]["environment"]
    told = set(re.findall(r"^#?([A-Z_]+)=", (ROOT / ".env.example").read_text(), re.M))
    assert settings <= set(given) and settings <= told
    used = set(re.findall(r"\$\{([A-Z_]+)", (ROOT / "compose.yaml").read_text()))
    assert used == told
    for name, value in re.findall(r"^#(DEPOT_[A-Z_]+)=(\d+)$", (ROOT / ".env.example").read_text(), re.M):
        if name != "DEPOT_PORT":
            assert getattr(Limits(), name.removeprefix("DEPOT_").lower()) == int(value), name


def test_the_public_site_keeps_its_names_its_folder_and_its_settings():
    compose = yaml.safe_load((ROOT / "deploy" / "compose.yaml").read_text())
    app = compose["services"]["app"]
    assert compose["name"] == "wpt-depot-web" and set(compose["services"]) == {"app", "nginx", "certbot"}
    assert set(compose["volumes"]) == {"letsencrypt", "acme-challenge"}
    assert app["environment"]["DEPOT"] == "/depot/wpt-depot.sqlite"
    assert app["environment"]["DEPOT_URL"] == f"https://{DOMAIN}"
    needed = set(re.findall(r"\$\{([A-Z_]+):\?", (ROOT / "deploy" / "compose.yaml").read_text()))
    assert needed == {"DEPOT_FOLDER", "CERTBOT_EMAIL"}  # an update asks for no new setting


def test_nginx_holds_each_visitor_to_the_limits_the_document_says():
    shared, https = ((ROOT / "deploy" / "nginx" / name).read_text() for name in ("nginx.conf", "https.conf"))
    rates = dict(re.findall(r"^    limit_req_zone \$\w+ zone=(\w+):\w+ rate=(\d+)r/s;$", shared, re.M))
    applied = {zone: (int(rates[zone]), int(burst), not at_once) for zone, burst, at_once in
               re.findall(r"^    limit_req zone=(\w+) burst=(\d+)( nodelay)?;$", https, re.M)}
    said = re.findall(r"^\| .* \| (\d+) a second \| (\d+), (at once|delayed) \|$",
                      (ROOT / "docs" / "web.md").read_text(), re.M)
    assert applied.keys() == rates.keys()  # none is counted and never applied
    assert sorted(applied.values()) == sorted((int(rate), int(burst), how == "delayed") for rate, burst, how in said)
    assert re.search(r"^    limit_conn_zone \$binary_remote_addr zone=depot_conn:", shared, re.M)
    assert re.search(r"^    limit_conn depot_conn \d+;$", https, re.M)
    assert https.index("limit_conn depot_conn") < https.index("location") > https.index("zone=depot_service")


def test_no_container_keeps_its_log_without_end():
    for file in ("compose.yaml", "deploy/compose.yaml"):
        for name, service in yaml.safe_load((ROOT / file).read_text())["services"].items():
            assert set(service["logging"]["options"]) == {"max-size", "max-file"}, (file, name)


# With a Docker that runs

needs_docker = pytest.mark.skipif(shutil.which("docker") is None, reason="it needs Docker")


def run(*command, **given) -> str:
    done = subprocess.run(command, capture_output=True, text=True, timeout=900, **given)
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    return done.stdout


def free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as one:
        return one.getsockname()[1]


def asked(port: int, method: str, target: str, body=None):
    try:
        one = HTTPConnection("127.0.0.1", port, timeout=20)
        one.request(method, target, None if body is None else json.dumps(body),
                    {} if body is None else {"Content-Type": "application/json"})
        answer = one.getresponse()
        return answer.status, answer.read()
    except OSError:
        return None, b""


@pytest.fixture
def composed(tmp_path):
    """compose(*command) over the root's file, in a project of its own; everything it made is removed."""
    port, project = free_port(), "essai-depot-test"
    settings = tmp_path / "settings"
    settings.write_text("".join(f"{name}={value}\n" for name, value in {
        **NAMED, "DEPOT_PORT": port, "DEPOT_NETWORK": project}.items()))
    environ = {name: value for name, value in os.environ.items() if not name.startswith(("DEPOT", "DOCK"))}

    def compose(*command):
        return run("docker", "compose", "-p", project, "--env-file", str(settings), *command, cwd=ROOT, env=environ)
    compose.port = port
    yield compose
    compose("--profile", "https", "down", "-v", "--rmi", "local")


@pytest.mark.docker
@needs_docker
def test_a_depot_in_a_container_is_made_kept_and_stopped(composed):
    composed("up", "-d", "--build")

    def answers():
        return asked(composed.port, "GET", "/v1/health")[0] == 204
    until(answers, 60)

    def state(what: str) -> str:
        container = composed("ps", "-a", "-q", "depot").strip()  # another one once Compose made it again
        return run("docker", "inspect", container, "--format", f"{{{{{what}}}}}").strip()
    until(lambda: state(".State.Health.Status") == "healthy", 60)
    assert composed("exec", "depot", "id", "-u").strip() == "1000"
    assert b"<title>Depot</title>" in asked(composed.port, "GET", "/")[1]  # its pages are in the image

    composed("exec", "depot", "sh", "-c", "echo text > /tmp/l && depot license add CC0-1.0 Zero /tmp/l")
    adding = {"text": "kept", "licenses": ["CC0-1.0"], "declaration": PERSON}
    [status, answer] = asked(composed.port, "POST", "/api/texts", adding)
    assert status == 200
    text = f"/api/texts/{json.loads(answer)['id']}"

    run("docker", "kill", "-s", "KILL", composed("ps", "-q", "depot").strip())
    composed("up", "-d")
    until(answers, 60)
    assert b"kept" in asked(composed.port, "GET", text)[1]

    composed("stop")
    assert state(".State.ExitCode") == "0"
    composed("down")
    composed("up", "-d", "--build")
    until(answers, 60)
    assert b"kept" in asked(composed.port, "GET", text)[1]
    image = composed("images", "-q", "depot").split()[0]
    history = run("docker", "history", "--no-trunc", image) + run("docker", "inspect", image)
    assert "Ada Lovelace" not in history and "DOCK_TOKEN" not in history


@pytest.mark.docker
@needs_docker
def test_the_public_site_answers_through_its_proxy(tmp_path):
    """The app and nginx as deploy/ builds them, on one network of their own in place of the host's, with a
    certificate made here."""
    name, port = "essai-depot-site", free_port()
    data, cert, real_ip = tmp_path / "depot", tmp_path / "live" / DOMAIN, tmp_path / "cloudflare"
    for one in (data, cert, real_ip):
        one.mkdir(parents=True)
    (real_ip / "cloudflare-real-ip.conf").write_text("")
    run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", f"/CN={DOMAIN}", "-addext",
        f"subjectAltName=DNS:{DOMAIN}", "-keyout", str(cert / "privkey.pem"), "-out", str(cert / "fullchain.pem"))
    app, proxy = f"{name}-app", f"{name}-nginx"
    try:
        run("docker", "build", "-q", "-t", app, "-f", "deploy/Dockerfile", ".", cwd=ROOT)
        run("docker", "build", "-q", "-t", proxy, "deploy/nginx", cwd=ROOT)
        depot = ["-v", f"{data}:/depot", "-e", "DEPOT=/depot/wpt-depot.sqlite", "-e", f"DEPOT_URL=https://{DOMAIN}", app]
        run("docker", "run", "--rm", *depot, "depot", "new", "/depot/wpt-depot.sqlite", "--name", "essai",
            "--maintainer", "Ada", "--takedown-contact", "ada@example.org")
        run("docker", "run", "-d", "--init", "--name", app, "-p", f"127.0.0.1:{port}:443", *depot)
        run("docker", "run", "-d", "--init", "--name", proxy, "--network", f"container:{app}", "-v",
            f"{real_ip}:/etc/nginx/cloudflare:ro", "-v", f"{tmp_path / 'live'}:/etc/letsencrypt/live:ro", proxy)
        trusted = ssl.create_default_context(cafile=str(cert / "fullchain.pem"))

        def site(method, target, body=None, kind="application/json"):
            one = HTTPSConnection(DOMAIN, port, timeout=20, context=trusted)
            one._create_connection = lambda address, *rest: socket.create_connection(("127.0.0.1", port), *rest)
            one.request(method, target, body, {} if body is None else {"Content-Type": kind})
            answer = one.getresponse()
            return answer.status, answer.headers, answer.read()

        def up():
            try:
                return site("GET", "/v1/health")[0] == 204
            except OSError:
                return False
        until(up, 60)
        assert site("GET", "/v1/health")[1]["Service-Version"]
        assert b"<title>Depot</title>" in site("GET", "/")[2]
        assert json.loads(site("GET", "/api/about")[2])["address"] == f"https://{DOMAIN}"
        run("docker", "exec", app, "sh", "-c", "echo text > /tmp/l && depot license add CC0-1.0 Zero /tmp/l")
        adding = json.dumps({"text": "a text", "licenses": ["CC0-1.0"], "declaration": PERSON})
        assert site("POST", "/api/texts", adding)[0] == 200  # with no account, from a program or its own pages
        assert site("POST", "/api/texts", adding, "text/plain")[0] == 415  # as a page of another site sends it
        run("docker", "stop", "-t", "30", app)
        assert run("docker", "inspect", app, "--format", "{{.State.ExitCode}}").strip() == "0"
    finally:
        subprocess.run(["docker", "rm", "-f", proxy, app], capture_output=True, timeout=120)
        subprocess.run(["docker", "rmi", "-f", proxy, app], capture_output=True, timeout=120)
