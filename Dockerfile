# The depot's service and its pages: the locked packages, this repository's code and its built interface, run as an
# ordinary user, the depot's file in /data. The design system's submodule must be checked out
# (`git submodule update --init`). The images are pinned by digest, and their licenses are in docs/licenses.md.
FROM oven/bun:1.4.4-debian@sha256:93d5032fe06d163427822dc1598f420363759bb18155c9cc90eb1be05a64a19e AS bun

FROM ghcr.io/astral-sh/uv:python3.14-trixie-slim@sha256:e77ac878fd4efce2e1def4c187ce5c96b81ad57ef7a744adb29e668650479e02 AS build
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
# the design system's build runs bunx, which is the same program under that name
RUN ln -s bun /usr/local/bin/bunx
ENV UV_PROJECT_ENVIRONMENT=/app UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /build
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN uv sync --locked --no-default-groups --no-install-project --no-cache
COPY package.json bun.lock ./
COPY vendor ./vendor
COPY ui ./ui
COPY src ./src
# the interface, built by the code that serves it, then installed with it
RUN uv sync --locked --no-default-groups --no-cache \
    && /app/bin/python -c "from depot_app.web import ui; ui.built()" \
    && uv sync --locked --no-default-groups --no-editable --reinstall-package wic-depot --no-cache

FROM python:3.14-slim-trixie@sha256:35caba83af2fe6da9a5d922f9b0156f21d1246a48278c58a08bd253303ba42e8
LABEL org.opencontainers.image.licenses="AGPL-3.0-or-later"
COPY --from=build /app /app
COPY docker/start.sh /usr/local/bin/depot-start
RUN mkdir /data && chown 1000:1000 /data
ENV PATH=/app/bin:$PATH PYTHONUNBUFFERED=1 DEPOT=/data/depot.sqlite XDG_CACHE_HOME=/data/cache SQLITE_TMPDIR=/data
WORKDIR /data
USER 1000:1000
VOLUME /data
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=12s --start-period=120s --start-interval=1s --retries=3 \
    CMD ["python", "-c", "from http.client import HTTPConnection as C; c = C('127.0.0.1', 8000, timeout=10); c.request('GET', '/v1/health'); raise SystemExit(c.getresponse().status != 204)"]
CMD ["sh", "/usr/local/bin/depot-start"]
