# The public depot web app's image (compose.yaml beside it): stateless wic-depot v2
# (PostgreSQL + immutable segments via local dir or S3). Excludes apsw, SQLite backup code,
# and the one-shot v1-to-v2 transfer script. The build context is the repository's root,
# and Dockerfile.dockerignore beside this file names what enters it: never a .env file.
# The design system's submodule must be checked out (`git submodule update --init`).
# The images are pinned by digest: a new version is a change to their lines, and their
# licenses are checked again (docs/licenses.md).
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
COPY migrations ./migrations
COPY src ./src
RUN uv sync --locked --no-default-groups --no-cache \
    && /app/bin/python -c "from depot import ui_build; ui_build.built()" \
    && uv sync --locked --no-default-groups --no-editable --reinstall-package wic-depot --no-cache

FROM python:3.14-slim-trixie@sha256:35caba83af2fe6da9a5d922f9b0156f21d1246a48278c58a08bd253303ba42e8
LABEL org.opencontainers.image.licenses="AGPL-3.0-or-later"
COPY --from=build /app /app
COPY migrations /app/migrations
COPY docker/start.sh /usr/local/bin/depot-start
RUN mkdir -p /data/segments && chown -R 1000:1000 /data
ENV PATH=/app/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    DEPOT_HOST=127.0.0.1 \
    DEPOT_PORT=8780 \
    DEPOT_MIGRATIONS_DIR=/app/migrations \
    DEPOT_SEGMENT_BACKEND=local \
    DEPOT_SEGMENTS_DIR=/data/segments
WORKDIR /data
USER 1000:1000
# Bun is not in this image: the build fails here if the interface counts as stale,
# which would make the server try to build it when it starts
RUN python -c "from depot import ui_build; ui_build.built()"
VOLUME /data
EXPOSE 8780
HEALTHCHECK --interval=30s --timeout=12s --start-period=60s --start-interval=1s --retries=3 \
    CMD ["python", "-c", "from http.client import HTTPConnection as C; c = C('127.0.0.1', 8780, timeout=10); c.request('GET', '/v1/health'); raise SystemExit(c.getresponse().status != 204)"]
CMD ["sh", "/usr/local/bin/depot-start"]
