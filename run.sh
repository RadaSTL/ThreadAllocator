#!/usr/bin/env bash
# run.sh: reserve threads, wait in the queue, run a command. Usage and logic: run.py. Settings: README.md.
D=$(dirname "$(readlink -f "$0")")
if [ -f "$D/config.env" ]; then set -a; . "$D/config.env"; set +a; fi
exec /usr/bin/env python3 -I "$D/run.py" "$@"
