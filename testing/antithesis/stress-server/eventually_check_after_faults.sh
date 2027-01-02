#!/usr/bin/env bash

# The server can need some time to start again after the last fault.
exec /bin/turso_stress_server client --connect-timeout 120 check-after-faults
