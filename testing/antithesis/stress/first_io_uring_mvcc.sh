#!/usr/bin/env bash

exec /bin/turso_stress client setup --tx-mode concurrent --vfs io_uring
