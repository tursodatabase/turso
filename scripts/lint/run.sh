#!/usr/bin/env bash
# Runs every ast-grep rule in scripts/lint/rules/. Usage: scripts/lint/run.sh [ast-grep scan args]
# Add a rule: put a YAML file in scripts/lint/rules/. Put matchers that rules share in scripts/lint/utils/.
# Each rule limits itself to paths with `files:`. Write rule messages as: what to do, not what is wrong.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
exec ast-grep scan --config sgconfig.yml "$@"
