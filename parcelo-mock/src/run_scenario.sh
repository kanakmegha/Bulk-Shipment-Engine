#!/usr/bin/env bash
# Parcelo take-home scenario. Run from the folder that holds your docker-compose.yml.
# Needs: bash, curl, docker with compose v2. On Windows use WSL or Git Bash.
set -uo pipefail

BACKEND_SERVICE="${BACKEND_SERVICE:-backend}"
BACKEND_URL="${BACKEND_URL:-http://localhost:8080}"
PARCELO_URL="${PARCELO_URL:-http://localhost:4000}"
SEED="${SEED:-42}"
SMALL_AT="${SMALL_AT:-60}"     # seconds after the load job is uploaded
KILL_AT="${KILL_AT:-120}"
DOWN_FOR="${DOWN_FOR:-10}"
TIMEOUT="${TIMEOUT:-1800}"
OUT="${OUT:-scenario-output}"

mkdir -p "$OUT"
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$OUT/scenario.log"; }
now() { date +%s; }
json_field() { sed -n "s/.*\"$1\"[[:space:]]*:[[:space:]]*\"\{0,1\}\([^\",}]*\).*/\1/p" | head -n1; }
wait_http() { # url, label
  for _ in $(seq 1 120); do
    code=$(curl -s -o /dev/null -w '%{http_code}' "$1" || true)
    [ "$code" != "000" ] && return 0
    sleep 1
  done
  log "ERROR: $2 did not come up at $1"; exit 1
}

log "Starting stack"
docker compose up -d || { log "ERROR: docker compose up failed"; exit 1; }
wait_http "$PARCELO_URL/health" "Parcelo"
wait_http "$BACKEND_URL/jobs" "backend"

curl -s -X POST "$PARCELO_URL/__reset" -H 'Content-Type: application/json' \
  -d "{\"seed\": $SEED, \"brownout\": true}" > /dev/null
curl -s "$PARCELO_URL/__datasets/load.csv" > "$OUT/load_10k.csv"
curl -s "$PARCELO_URL/__datasets/small.csv" > "$OUT/small_200.csv"
log "Parcelo reset (seed $SEED, brownout on); datasets saved"

( while true; do docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' >> "$OUT/mem.log" 2>/dev/null; sleep 2; done ) &
SAMPLER=$!
trap 'kill $SAMPLER 2>/dev/null' EXIT

upload() { curl -s -F "file=@$1;type=text/csv" "$BACKEND_URL/jobs" | json_field id; }

T0=$(now)
LOAD_ID=$(upload "$OUT/load_10k.csv")
[ -z "$LOAD_ID" ] && { log "ERROR: upload of load_10k.csv returned no id"; exit 1; }
log "Uploaded load_10k.csv -> job $LOAD_ID"

SMALL_ID=""; SMALL_T=0; KILLED=0; RESTARTED=0
LOAD_DONE=""; SMALL_DONE=""
state_of() { curl -s --max-time 5 "$BACKEND_URL/jobs/$1" | json_field state; }
finished() { case "$1" in done|failed|cancelled) return 0;; *) return 1;; esac; }

while true; do
  t=$(( $(now) - T0 ))
  if [ -z "$SMALL_ID" ] && [ $t -ge $SMALL_AT ]; then
    SMALL_ID=$(upload "$OUT/small_200.csv"); SMALL_T=$(now)
    log "Uploaded small_200.csv -> job ${SMALL_ID:-<none>}"
  fi
  if [ $KILLED -eq 0 ] && [ $t -ge $KILL_AT ]; then
    log "Killing $BACKEND_SERVICE"; docker compose kill "$BACKEND_SERVICE" > /dev/null 2>&1; KILLED=$(now)
  fi
  if [ $KILLED -ne 0 ] && [ $RESTARTED -eq 0 ] && [ $(( $(now) - KILLED )) -ge $DOWN_FOR ]; then
    log "Starting $BACKEND_SERVICE"; docker compose start "$BACKEND_SERVICE" > /dev/null 2>&1; RESTARTED=1
    wait_http "$BACKEND_URL/jobs" "backend after restart"
  fi
  if [ $KILLED -eq 0 ] || [ $RESTARTED -eq 1 ]; then
    if [ -z "$LOAD_DONE" ]; then s=$(state_of "$LOAD_ID"); finished "$s" && { LOAD_DONE=$(( $(now) - T0 )); log "load job $s after ${LOAD_DONE}s"; }; fi
    if [ -n "$SMALL_ID" ] && [ -z "$SMALL_DONE" ]; then s=$(state_of "$SMALL_ID"); finished "$s" && { SMALL_DONE=$(( $(now) - SMALL_T )); log "small job $s ${SMALL_DONE}s after upload"; }; fi
  fi
  [ -n "$LOAD_DONE" ] && [ -n "$SMALL_DONE" ] && break
  [ $t -ge $TIMEOUT ] && { log "TIMEOUT after ${TIMEOUT}s"; break; }
  sleep 3
done

curl -s "$BACKEND_URL/jobs/$LOAD_ID/result.csv" > "$OUT/result_load.csv"
[ -n "$SMALL_ID" ] && curl -s "$BACKEND_URL/jobs/$SMALL_ID/result.csv" > "$OUT/result_small.csv"
curl -s "$PARCELO_URL/__stats" > "$OUT/stats.json"
kill $SAMPLER 2>/dev/null

PEAKS=$(awk '{
  v=$2; n=v+0; u=v; gsub(/[0-9.]/,"",u);
  m = (u=="GiB") ? n*1024 : (u=="KiB") ? n/1024 : (u=="B") ? n/1048576 : n;
  if (m > peak[$1]) peak[$1]=m
} END { for (c in peak) printf "  %-40s %8.1f MiB\n", c, peak[c] }' "$OUT/mem.log" 2>/dev/null)

{
  echo "==== Scenario summary (seed $SEED) ===="
  echo "load job (10k):     ${LOAD_DONE:-not finished}s wall-clock"
  echo "small job (200):    ${SMALL_DONE:-not finished}s after upload"
  echo "peak memory per container:"
  echo "$PEAKS"
  echo "Parcelo stats:"
  sed 's/^/  /' "$OUT/stats.json"
  echo "Files in $OUT/: result_load.csv result_small.csv stats.json mem.log scenario.log"
} | tee "$OUT/summary.txt"
