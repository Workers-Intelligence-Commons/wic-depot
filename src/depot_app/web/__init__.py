"""depot serve [--host H] [--port N]: build the interface if needed, then
serve the depot DEPOT names on http://H:N/ until Ctrl+C or SIGTERM: its web app, and the
routes other services ask (depot_app.v1).

The web server is the second controller of `depot`, beside its
subcommands:

    server.py   serves the built interface, the routes and their OpenAPI
                description (/api/openapi.json)
    ui.py       builds the interface (ui/ of the package) with Bun when its
                sources are newer than the last build
    asking.py   one request of the pages answered: its body, its route
    pages.py    the processes that do so
    routes.py   the routes, one per operation of the subcommands it serves
    hosts.py    the names the service answers to
    queue.py    the routes over the jobs' queue
    snapshots.py  the routes over snapshots, and the job operations they
                queue
    translations.py  the language pairs and model files behind the
                Texts page's translation, fetched from Mozilla

A person's SQL is read as depot_app.readers says, which the jobs use too.

A page is one TypeScript file in ui/src/pages/, over the routes.
"""

import signal
import threading

from depot.errors import DepotError
from depot.lines import ERROR, WARNING, say

from .. import limits
from ..jobs import Jobs
from ..shared import env_file, opened, public_url
from ..v1.workers import Workers
from . import hosts, ui
from .pages import Pages
from .routes import STATUSES, routes
from .server import make_server


def serve(port: int, host: str = "127.0.0.1") -> int:
    """Serve, and run the queued jobs (depot_app.jobs), until Ctrl+C or
    SIGTERM: exit code 0, or 1 when the server cannot start (no depot, the port taken).
    Without the interface (no Bun, a failed build), it says why and serves
    every route but the pages, which no other service needs."""
    if threading.current_thread() is not threading.main_thread():  # the only one that receives signals
        return _served(port, host)
    before = {one: signal.getsignal(one) for one in (signal.SIGTERM, signal.SIGINT)}
    signalled = False

    def stop(*_):
        """The first signal stops the service; the next ones do not cut that stop short."""
        nonlocal signalled
        signalled = True
        for one in before:
            signal.signal(one, signal.SIG_IGN)
        raise KeyboardInterrupt
    try:
        for one in before:
            signal.signal(one, stop)
        return _served(port, host)
    except KeyboardInterrupt:  # stopped before it served
        return 0
    finally:
        if not signalled:  # else the process ends here
            for one, handler in before.items():
                signal.signal(one, handler)


def _served(port: int, host: str) -> int:
    try:
        depot = opened()
        found, own = limits.read(env_file()), hosts.names(public_url(), env_file())
        try:
            static = ui.built()
        except ui.UiBuildFailed as error:
            say(f"depot serve: the pages are not served: {error}", WARNING)
            static = None
        jobs = Jobs(depot.address, STATUSES, found.choice_seconds)
        workers = Workers(depot.address, found)
        pages = Pages(depot.address, found, jobs.wake)
        server = make_server(routes(depot, jobs, None), static, port, host, workers, own, found, pages)
    except (DepotError, OSError) as error:
        say(f"depot serve: {type(error).__name__}: {error}", ERROR)
        return 1
    shown = f"[{host}]" if ":" in host else host
    say(f"depot serve: {depot.address} on http://{shown}:{server.server_address[1]}/ (Ctrl+C stops it)")
    try:
        workers.start()
        pages.start()
        jobs.start()
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        jobs.stop()
        workers.stop()
        pages.stop()
        server.server_close()
    return 0
