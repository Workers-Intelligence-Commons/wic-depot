#!/bin/sh
# Runs pending SQL migrations, initializes metadata on first start, then serves via Granian.
set -eu
depot migrate
if [ -n "${DEPOT_NAME:-}" ] && [ -n "${DEPOT_MAINTAINER:-}" ] && [ -n "${DEPOT_TAKEDOWN_CONTACT:-}" ]; then
    depot init --if-not-exists --name "$DEPOT_NAME" --maintainer "$DEPOT_MAINTAINER" --takedown-contact "$DEPOT_TAKEDOWN_CONTACT"
fi
exec depot serve --host "${DEPOT_HOST:-0.0.0.0}" --port "${DEPOT_PORT:-8000}" --workers "${DEPOT_WEB_WORKERS:-1}"
