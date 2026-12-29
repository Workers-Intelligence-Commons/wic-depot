"""The names a depot answers to: a request says which it was sent to in its
Host header, so a page of another site that made its own name lead here is
told so, and gets no answer.

A depot answers to localhost and the loopback addresses, to the host of
DEPOT_URL, and to the names DEPOT_HOSTS lists, separated by commas, from
the environment, else from the .env file. A name is matched whatever the
port.
"""

import ipaddress
import os
import re
from urllib.parse import urlsplit

from depot.errors import BadDepotSetting
from depot.settings import read_env_file

SETTING = "DEPOT_HOSTS"
LOOPBACK = frozenset({"localhost"})
_HOST = re.compile(r"(\[[0-9A-Fa-f:.]+\]|[^\s:/?#@\[\],]+)(?::[0-9]{0,5})?")


def own_name(host: str, names: frozenset[str]) -> bool:
    """Whether a Host header names this depot: one of names, or a loopback address."""
    found = _HOST.fullmatch(host.strip())
    if found is None:
        return False
    name = _plain(found[1])
    if name in names:
        return True
    try:
        return ipaddress.ip_address(name).is_loopback
    except ValueError:
        return False


def names(url: str | None, env_file=None, environ=None) -> frozenset[str]:
    """The names the settings give, with localhost: DEPOT_HOSTS's, and the
    host of url, the depot's public address. BadDepotSetting for what is no name."""
    environ = os.environ if environ is None else environ
    told = environ.get(SETTING) or (read_env_file(env_file).get(SETTING) if env_file is not None else None) or ""
    found = set(LOOPBACK)
    if url and urlsplit(url).hostname:
        found.add(_plain(urlsplit(url).hostname))
    for one in filter(None, map(str.strip, told.split(","))):
        matched = _HOST.fullmatch(f"[{one}]" if one.count(":") > 1 and not one.startswith("[") else one)
        if matched is None or "*" in one:
            raise BadDepotSetting(f"{SETTING} holds {one!r}: give the names this depot is reached by, such as "
                                  "depot.example, separated by commas")
        found.add(_plain(matched[1]))
    return frozenset(found)


def _plain(name: str) -> str:
    return name.strip("[]").rstrip(".").lower()
