"""The pages in a real browser, headless, on the real program with its built
interface: what a person does with them, and what a page of another site
cannot do to the depot. It needs the dependency group browser and its
Chromium (CONTRIBUTING.md)."""

import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from depot import Declaration, NewText
from running import running, until

pytestmark = pytest.mark.browser
ME = Declaration("Ada Lovelace", "ada@example.org", True)
PAGES = ["", "texts", "texts?view=blob", "sizes?status=admitted", "snapshots", "snapshots?new=1", "jobs", "erasures",
         "licenses", "depot", "settings", "help", "add", "tags/en"]


@pytest.fixture(scope="module")
def chromium():
    api = pytest.importorskip("playwright.sync_api", reason="the dependency group browser is not installed")
    with api.sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        yield browser
        browser.close()


@pytest.fixture
def service(make_depot, tmp_path):
    depot = make_depot("pages")
    ids = depot.add([NewText(text=f"a fox ran {n} times", licenses=("CC0-1.0",), tags=("en",), title=f"Fox {n}")
                     for n in range(3)], ME)
    depot.decide("admitted", [ids[0]], ME)
    depot.create_snapshot()
    with running(tmp_path, depot.address, interface=True) as found:
        found.depot, found.ids = depot, ids
        yield found


@pytest.fixture
def page(chromium, service):
    """A page of a new browser profile, whose errors fail the test."""
    context = chromium.new_context(base_url=f"http://localhost:{service.port}")
    context.set_default_timeout(15_000)
    found = context.new_page()
    wrong = []
    found.on("pageerror", lambda error: wrong.append(str(error)))
    found.on("console", lambda said: wrong.append(said.text) if said.type == "error" else None)
    yield found
    context.close()
    assert wrong == []


def shown(page) -> str:
    page.wait_for_load_state("networkidle")
    return page.locator("body").inner_text()


def test_every_page_opens_without_an_error_and_names_no_other_program(page):
    for one in PAGES:
        page.goto(f"/#/{one}")
        text = shown(page)
        assert page.locator("main h1").count() >= 1, one
        assert not re.search(r"\bWPT\b|\bwpt\b|[Ff]reight|\b[Dd]ock\b", f"{page.title()} {text}"), one


def test_a_person_adds_a_text_admits_it_and_makes_a_snapshot(page, service):
    page.goto("/#/settings")
    page.get_by_role("textbox", name="Legal name").fill("Grace Hopper")
    page.get_by_role("textbox", name="Email").fill("grace@example.org")
    page.get_by_role("button", name="Save them").click()

    page.goto("/#/add")
    page.get_by_role("textbox", name="Text", exact=True).fill("the text of a person")
    page.get_by_role("main").get_by_text("CC0-1.0").first.click()
    page.get_by_role("main").get_by_role("button", name=re.compile("^(Confirm and add|Add)")).last.click()
    added = until(lambda: service.depot.rows("SELECT id, text FROM texts WHERE text = 'the text of a person'"))[0]["id"]

    page.goto(f"/#/texts/{added}")
    page.get_by_text("the text of a person").first.wait_for()
    page.get_by_role("button", name=re.compile("^Admit")).first.click()
    until(lambda: service.depot.rows(f"SELECT status FROM texts WHERE id = '{added}'")[0]["status"] == "admitted")
    decision = service.depot.rows("SELECT name, email, accepted FROM decisions ORDER BY change DESC LIMIT 1")[0]
    assert (decision["name"], decision["email"], bool(decision["accepted"])) == ("Grace Hopper", "grace@example.org", True)

    page.goto("/#/snapshots?new=1")
    page.get_by_role("dialog").get_by_role("button", name=re.compile("[Mm]ake")).last.click()
    until(lambda: service.depot.rows("SELECT count(*) AS n FROM snapshots")[0]["n"] == 2, 60)
    page.wait_for_url(re.compile("#/snapshots/"))
    page.get_by_text("2 texts").first.wait_for()


def test_a_condition_typed_in_the_filter_that_never_ends_leaves_the_pages_usable(page, service):
    page.goto("/#/texts?where=" + "(WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i%2B1 FROM n) "
              "SELECT count(*) FROM n) > 0".replace(" ", "+"))
    page.goto("/#/snapshots")
    page.get_by_role("heading", name="Snapshots", exact=True).wait_for()
    page.goto(f"/#/texts/{service.ids[0]}")
    page.get_by_text("a fox ran 0 times").first.wait_for()


@pytest.fixture
def elsewhere():
    """Another site, on a name of its own, that serves one empty page and notes what it is told."""
    class Site(BaseHTTPRequestHandler):
        told = []

        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            self.wfile.write(b"<!doctype html><title>elsewhere</title>")

        def log_message(self, *args):
            pass
    site = ThreadingHTTPServer(("127.0.0.1", 0), Site)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    yield f"http://evil.localhost:{site.server_address[1]}"  # a name a browser leads to this machine, as a rebound one
    site.shutdown()
    site.server_close()


ATTACK = """async ([target, body]) => {
  const tried = {};
  const attempt = async (name, options, path) => {
    try { const a = await fetch(target + path, options); tried[name] = [a.type, a.status, await a.text()]; }
    catch (e) { tried[name] = "blocked"; }
  };
  await attempt("read", {}, "/api/about");
  await attempt("read v1", {}, "/v1/about");
  await attempt("json", {method: "POST", headers: {"Content-Type": "application/json"}, body}, "/api/texts");
  await attempt("text", {method: "POST", headers: {"Content-Type": "text/plain"}, body}, "/api/texts");
  await attempt("no-cors text", {method: "POST", mode: "no-cors", headers: {"Content-Type": "text/plain"}, body}, "/api/texts");
  await attempt("no-cors json", {method: "POST", mode: "no-cors", headers: {"Content-Type": "application/json"}, body}, "/api/texts");
  await attempt("blob", {method: "POST", mode: "no-cors", body: new Blob([body])}, "/api/texts");
  await attempt("no-cors read", {mode: "no-cors"}, "/api/about");
  tried.beacon = navigator.sendBeacon(target + "/api/texts", new Blob([body], {type: "text/plain"}));
  const form = document.createElement("form");
  Object.assign(form, {method: "POST", enctype: "text/plain", action: target + "/api/texts", target: "hidden"});
  const field = document.createElement("input");
  field.name = body.slice(0, -1) + ', "x": "'; field.value = '"}';
  const frame = document.createElement("iframe"); frame.name = "hidden";
  document.body.append(frame); form.append(field); document.body.append(form);
  await new Promise((done) => { frame.onload = done; form.submit(); setTimeout(done, 5000); });
  return tried;
}"""


def test_a_page_of_another_site_can_neither_write_to_the_depot_nor_read_it(chromium, service, elsewhere):
    before = service.depot.change()
    body = json.dumps({"text": "from elsewhere", "licenses": ["CC0-1.0"],
                       "declaration": {"name": "Eve", "email": "eve@example.org", "accepted": True}})
    context = chromium.new_context()
    page = context.new_page()
    page.goto(elsewhere)
    for host in ("127.0.0.1", "localhost"):
        tried = page.evaluate(ATTACK, [f"http://{host}:{service.port}", body])
        for name, answer in tried.items():
            assert name == "beacon" or answer == "blocked" or answer[0] == "opaque" and answer[2] == "", (name, answer)
    context.close()
    assert service.depot.change() == before


def test_a_name_that_leads_here_without_being_the_depot_s_gets_nothing(chromium, service, elsewhere):
    """DNS rebinding: the page and the depot have one origin, so nothing but the name tells them apart."""
    before = service.depot.change()
    context = chromium.new_context()
    page = context.new_page()
    answer = page.goto(f"http://evil.localhost:{service.port}/")
    assert answer.status == 421
    tried = page.evaluate("""async () => {
      const found = [];
      for (const path of ["/api/about", "/v1/about", "/v1/snapshots"]) found.push((await fetch(path)).status);
      found.push((await fetch("/api/texts", {method: "POST", headers: {"Content-Type": "application/json"}, body: "{}"})).status);
      return found;
    }""")
    context.close()
    assert tried == [421] * 4 and service.depot.change() == before


def test_no_page_of_another_site_shows_the_depot_in_a_frame(chromium, service, elsewhere):
    context = chromium.new_context()
    page = context.new_page()
    page.goto(elsewhere)
    refused = []
    page.on("console", lambda said: refused.append(said.text))
    page.evaluate("(target) => new Promise((done) => { const f = document.createElement('iframe'); f.src = target; "
                  "f.onload = done; document.body.append(f); setTimeout(done, 5000); })", f"http://127.0.0.1:{service.port}/")
    until(lambda: any("frame-ancestors" in one or "frame" in one.lower() for one in refused), 5)
    assert all(frame.locator("h1").count() == 0 for frame in page.frames[1:])
    context.close()
