#!/bin/sh
# Serves the depot /data holds, making it first, empty, from the settings of compose.yaml when there is none.
set -eu
if [ ! -e "$DEPOT" ]; then
    depot new "$DEPOT" --name "$DEPOT_NAME" --maintainer "$DEPOT_MAINTAINER" --takedown-contact "$DEPOT_TAKEDOWN_CONTACT"
    # without a dock nothing sends the change files on, so none is kept; the first `depot backup` keeps them again
    [ -n "${DOCK:-}" ] || depot backup --off
fi
exec depot serve --host 0.0.0.0 --port 8000
