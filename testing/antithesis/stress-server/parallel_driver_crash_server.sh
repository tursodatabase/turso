#!/usr/bin/env bash

# The fuzzer decides which runs of this command stop the server. Each new
# server process writes about 0.5 MB to the output of Antithesis, and
# Antithesis limits that output. Thus the command stops only a server process
# that started at least 2 minutes ago.
exec /bin/turso_stress_server client crash-server --one-in 20 --min-uptime 120
