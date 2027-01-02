#!/usr/bin/env bash

exec /bin/turso_stress_server client setup --tx-mode sqlite --vfs memory_yield
