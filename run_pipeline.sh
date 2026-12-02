#!/bin/bash
# Start the whole pipeline and keep it running until Ctrl-C.
#
#   ./run_pipeline.sh            logs go to logs/<name>.log ; dashboard at http://localhost:8501
#   ./run_pipeline.sh --no-app   same, without the Streamlit dashboard (use python analyst.py)
#
# Every component runs under a supervisor loop that restarts it if it exits, so
# the pipeline heals itself after a laptop sleep / Wi-Fi drop:
#   tunnel    SSH tunnel to Kafka on EC2 (keepalives detect a dead link in ~30s)
#   consumer  Kafka -> DuckDB + S3 (at-least-once; replays are idempotent)
#   bars/news Alpaca WebSockets -> Kafka (reconnect with backoff)
#   gapfill   every 10 min: re-fetch anything missed while disconnected (REST)
#   app       Streamlit dashboard + analyst
# caffeinate keeps the Mac awake while this runs (it cannot stop lid-close sleep).
set -u
cd "$(dirname "$0")"
PY=venv/bin/python
LOGS=logs
mkdir -p "$LOGS"
source .env            # EC2_KEY_PATH, EC2_USER, EC2_HOST
SUPERVISORS=()

log() { echo "$(date '+%H:%M:%S') $*"; }

# supervise NAME RESTART_DELAY COMMAND...   run COMMAND forever, restarting on exit
supervise() {
    local name=$1 delay=$2
    shift 2
    (
        child=""
        trap '[ -n "$child" ] && kill -TERM "$child" 2>/dev/null && wait "$child"; exit 0' TERM INT
        while true; do
            echo "=== $(date '+%F %T') starting $name" >> "$LOGS/$name.log"
            "$@" >> "$LOGS/$name.log" 2>&1 &
            child=$!
            wait "$child"
            status=$?
            child=""
            echo "=== $(date '+%F %T') $name exited ($status); restarting in ${delay}s" >> "$LOGS/$name.log"
            sleep "$delay" & wait $!
        done
    ) &
    SUPERVISORS+=($!)
    log "started $name (logs/$name.log)"
}

shutdown() {
    log "stopping pipeline..."
    # Stop producers first, then the consumer (it flushes to S3 and commits), then the tunnel.
    for pid in "${SUPERVISORS[@]}"; do kill -TERM "$pid" 2>/dev/null; done
    wait 2>/dev/null
    log "stopped."
    exit 0
}
trap shutdown INT TERM

# Free port 9092 from any tunnel started by hand; the supervised one replaces it.
old=$(lsof -tiTCP:9092 -sTCP:LISTEN 2>/dev/null)
[ -n "$old" ] && { log "closing existing tunnel (pid $old)"; kill $old; sleep 1; }

caffeinate -i -w $$ &

supervise tunnel 5 ssh -i "$EC2_KEY_PATH" -N -o BatchMode=yes -o ExitOnForwardFailure=yes \
    -o ServerAliveInterval=15 -o ServerAliveCountMax=2 \
    -L 127.0.0.1:9092:127.0.0.1:9092 "$EC2_USER@$EC2_HOST"

log "waiting for Kafka on 127.0.0.1:9092..."
until nc -z 127.0.0.1 9092 2>/dev/null; do sleep 1; done
log "Kafka reachable"

supervise consumer 10 $PY -u warehouse_consumer.py
supervise bars 10 $PY -u live_producer.py bars
supervise news 10 $PY -u live_producer.py news
supervise gapfill 600 bash -c "$PY -u backfill.py bars --timeframe 1Min --since-last; \
    $PY -u backfill.py bars --timeframe 1Day --since-last; $PY -u backfill.py news --since-last"
if [ "${1:-}" = "--no-app" ]; then
    log "pipeline running (no dashboard) - chat with: python analyst.py - Ctrl-C to stop"
else
    supervise app 5 venv/bin/streamlit run app.py --server.headless true --server.port 8501 \
        --browser.gatherUsageStats false
    log "pipeline running - dashboard: http://localhost:8501 - Ctrl-C to stop"
fi
wait
