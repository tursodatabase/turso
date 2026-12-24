#!/usr/bin/env bash

exec /bin/turso_stress client setup --tx-mode sqlite --vfs memory_yield
