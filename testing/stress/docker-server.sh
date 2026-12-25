#!/bin/bash

# Keep the stress server up. A test command or a fault can stop the server.
# The next server process then recovers the database of the process before it.

while true; do
    /bin/turso_stress server --listen 0.0.0.0:7878 --db-file /var/lib/turso-stress/stress.db
    echo "the stress server stopped with status $?"
    sleep 0.2
done
