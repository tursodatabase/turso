#!/bin/bash

# Antithesis starts the test commands when it gets the setup message. The
# commands of the `stress-server` template need the stress server, so wait
# for it.
until /bin/turso_stress_server client ping; do
    sleep 1
done

# The container starts again after each crash fault. Append, so that a restart
# does not erase the SDK events that the test commands wrote before it.
echo '{"antithesis_setup": { "status": "complete", "details": null }}' >> "$ANTITHESIS_OUTPUT_DIR/sdk.jsonl"

set -Eeuo pipefail

exec "$@"
