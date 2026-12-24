#!/bin/bash

set -Eeuo pipefail

# Antithesis starts the test commands when it gets the setup message. The
# commands of the `stress` template need the stress server, so wait for it.
until /bin/turso_stress client ping; do
    sleep 1
done

# Only Antithesis sets this variable. The container starts again after each
# crash fault. Append, so that a restart does not erase the SDK events that
# the test commands wrote before it.
if [ -n "${ANTITHESIS_OUTPUT_DIR:-}" ]; then
    echo '{"antithesis_setup": { "status": "complete", "details": null }}' >> "$ANTITHESIS_OUTPUT_DIR/sdk.jsonl"
fi

exec "$@"
