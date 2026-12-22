#!/usr/bin/env bash
# Attach async-profiler to the running app container and capture a wall-clock and a
# CPU flamegraph (the py-spy --idle/--gil analogue). Requires the profiling overlay
# (docker-compose.profiling.yml) for SYS_ADMIN. Run a k6 profile under load in
# another shell so samples land while the app is busy.
#
# Usage: tests/performance/profile/run_asyncprofiler.sh [DURATION_SECONDS]
# On Windows Git Bash, MSYS_NO_PATHCONV=1 stops container paths being mangled.
set -euo pipefail
DURATION="${1:-30}"
OUT_DIR="$(cd "$(dirname "$0")" && pwd)/artifacts"
mkdir -p "$OUT_DIR"
cd "$(dirname "$0")/../../.."

APP_CID="$(docker compose ps -q app)"
if [ -z "$APP_CID" ]; then
  echo "app container not running. Start the profiling stack first:" >&2
  echo "  docker compose -f docker-compose.yml -f docker-compose.profiling.yml up -d --build" >&2
  exit 1
fi

# Install async-profiler into the container (ephemeral), as root: the app user cannot
# write to /opt. Pinned and checksummed, since it is attached to the running JVM.
AP_VERSION=4.6
AP_SHA256=1e79ed54d8952889a2e74f993d22ee925e3322460d4f37a2ed95bfb88585da36
AP_NAME="async-profiler-$AP_VERSION-linux-x64"
MSYS_NO_PATHCONV=1 docker exec -u 0 "$APP_CID" sh -c "
  test -x /opt/async-profiler/bin/asprof || {
    curl -fsSL -o /tmp/ap.tar.gz https://github.com/async-profiler/async-profiler/releases/download/v$AP_VERSION/$AP_NAME.tar.gz &&
    echo '$AP_SHA256  /tmp/ap.tar.gz' | sha256sum -c - >/dev/null &&
    tar xzf /tmp/ap.tar.gz -C /opt && mv /opt/$AP_NAME /opt/async-profiler; }"

APP_PID="$(MSYS_NO_PATHCONV=1 docker exec "$APP_CID" sh -c "pgrep -f app.jar | head -1")"
echo "Profiling app pid=$APP_PID for ${DURATION}s..."

# (1) Wall-clock flamegraph (overall time incl. parked threads).
MSYS_NO_PATHCONV=1 docker exec -u 0 "$APP_CID" /opt/async-profiler/bin/asprof \
  -e wall -d "$DURATION" -f /tmp/flame_wall.html "$APP_PID"
docker cp "$APP_CID:/tmp/flame_wall.html" "$OUT_DIR/flame_wall.html"

# (2) CPU flamegraph (on-CPU only). Sparse here => I/O-bound (see the decision rule).
MSYS_NO_PATHCONV=1 docker exec -u 0 "$APP_CID" /opt/async-profiler/bin/asprof \
  -e cpu -d "$DURATION" -f /tmp/flame_cpu.html "$APP_PID"
docker cp "$APP_CID:/tmp/flame_cpu.html" "$OUT_DIR/flame_cpu.html"

echo "Artifacts written to $OUT_DIR: flame_wall.html, flame_cpu.html"
