#!/bin/bash

# Keep the stress server up. A test command or a fault can stop the server.
# The next server process then recovers the database of the process before it.
#
# The arguments are the command that starts the server. Without arguments,
# the script starts the server of the Antithesis image.

if [ $# -eq 0 ]; then
    # Only the server process loads the fault library. The `fault` command
    # arms the library, and without that command it fails no call.
    set -- env LD_PRELOAD=/usr/lib/stress-faults.so \
        /bin/turso_stress_server server --listen 0.0.0.0:7878 --db-file /var/lib/turso-stress/stress.db
fi

# The pause before the next start, in milliseconds.
pause=200
while true; do
    start=$SECONDS
    "$@"
    # The next server process gets the status. It reports a server process
    # that a signal stopped, because such a process reports nothing.
    export TURSO_STRESS_EARLIER_STATUS=$?
    # The time shows how frequently the server starts, which decides how much
    # output the run writes.
    echo "the stress server stopped with status $TURSO_STRESS_EARLIER_STATUS after $(( SECONDS - start )) s"
    # A server that stops soon after its start is in a state that stops it
    # again. Each server process that opens the database writes the catalog of
    # its assertions, about 0.5 MB, to the output of Antithesis, and
    # Antithesis limits that output to 200 MB for each hour. Thus the pause
    # doubles after a run of less than 30 s, and it halves after a longer run.
    # The most frequent sequence of starts is then a long run, a pause of
    # 0.2 s, a short run and a pause of 0.4 s: less than 250 starts in one
    # hour.
    if (( SECONDS - start >= 30 )); then
        if (( pause > 200 )); then
            pause=$(( pause / 2 ))
        fi
    elif (( pause < 25600 )); then
        pause=$(( pause * 2 ))
    fi
    sleep "$(printf '%d.%03d' $(( pause / 1000 )) $(( pause % 1000 )))"
done
