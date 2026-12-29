"""The version of this service: the package's own, written once, in pyproject.toml."""

from importlib.metadata import version

VERSION = version("wic-depot")
HEADER = "Service-Version"  # the header of GET /v1/health that gives it
