#!/usr/bin/env bash

# Integrity checks run in a separate step without the fault injecting libc, so
# an error that this libc injects cannot be mistaken for corruption. The EIO
# disk fault of Antithesis can still give errors to this step.

# --tmpdir creates the file in $TMPDIR, which is on the faulted volume in Antithesis.
db_file=$(mktemp --tmpdir stress-unreliable.XXXXXX.db)

LD_PRELOAD=/usr/lib/unreliable-libc.so /bin/turso_stress --nr-threads 2 --nr-iterations 10000 --db-file "$db_file" --skip-integrity-check
stress_status=$?

python3 /opt/antithesis/test/v1/stress-unreliable/helper_integrity_check.py "$db_file"
check_status=$?

if [ "$stress_status" -ne 0 ]; then
    exit "$stress_status"
fi
exit "$check_status"
