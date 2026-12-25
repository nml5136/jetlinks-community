#!/usr/bin/env bash
# Run only the worker, or wrap the station's normal Java command in a single process group.
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
home=${AISTATION_HOME:?Set AISTATION_HOME to the AIStation video analytics checkout}
python=${AIS_PYTHON:-"$home/.venv/bin/python"}
if [[ ! -x "$python" || ! -d "$home/src/aistation" ]]; then
    echo 'Check AISTATION_HOME and AIS_PYTHON' >&2
    exit 2
fi
if [[ -z "${AIS_JETLINKS_TOKEN:-}" ]]; then
    AIS_JETLINKS_TOKEN=$(cd "$here" && "$python" -B -c 'from station_token import local_token; print(local_token())')
fi
export AIS_JETLINKS_TOKEN
export AIS_JETLINKS_PORT=${AIS_JETLINKS_PORT:-18182}
run_worker() {
    PYTHONPATH="$home/src${PYTHONPATH:+:$PYTHONPATH}" exec "$python" -B "$here/bridge.py"
}
if [[ $# -eq 0 ]]; then
    run_worker
fi
run_worker &
worker=$!
station=''
finish() {
    trap - EXIT INT TERM
    if [[ -n "$station" ]]; then kill "$station" 2>/dev/null || true; fi
    kill "$worker" 2>/dev/null || true
    wait || true
}
trap finish EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
# Never start the station against an existing worker bound with another credential.
"$python" -B - "$worker" <<'PY'
import http.client
import os
import sys
import time

for attempt in range(100):
    os.kill(int(sys.argv[1]), 0)
    conn = http.client.HTTPConnection("127.0.0.1", int(os.environ["AIS_JETLINKS_PORT"]), timeout=2)
    try:
        conn.request("POST", "/plans", "{}", {"Content-Type": "application/json",
                                             "X-Station-Token": os.environ["AIS_JETLINKS_TOKEN"]})
        if conn.getresponse().status != 200:
            sys.exit("Station worker authentication failed")
        break
    except ConnectionRefusedError:
        time.sleep(.2)
    finally:
        conn.close()
else:
    sys.exit("Station worker startup timed out")
PY
"$@" &
station=$!
wait "$station"
