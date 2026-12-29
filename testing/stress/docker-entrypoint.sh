#!/bin/bash

# The container starts again after each crash fault. Append, so that a restart
# does not erase the SDK events that the test commands wrote before it.
echo '{"antithesis_setup": { "status": "complete", "details": null }}' >> "$ANTITHESIS_OUTPUT_DIR/sdk.jsonl"

set -Eeuo pipefail

exec "$@"
