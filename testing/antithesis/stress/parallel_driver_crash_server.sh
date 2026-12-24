#!/usr/bin/env bash

# The fuzzer decides which runs of this command stop the server.
exec /bin/turso_stress client crash-server --one-in 20
