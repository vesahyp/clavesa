#!/usr/bin/env bash
set -euo pipefail

cleanup() {
    echo ""
    echo "Stopping..."
    kill $(jobs -p) 2>/dev/null || true
    wait 2>/dev/null || true
}
trap cleanup INT TERM EXIT

# Kill any existing processes on our ports
for port in 8080 5173 5174 5175; do
    lsof -ti tcp:$port | xargs kill -9 2>/dev/null || true
done

WORKSPACE="${WORKSPACE:-$(pwd)}"

echo "  Backend:  http://localhost:8080"
echo "  Frontend: http://localhost:5173"
echo "  Workspace: $WORKSPACE"
echo ""

# The UI server takes writes only from its own origin; the Vite page
# posts through Vite's proxy from :5173.
CLAVESA_UI_ALLOWED_ORIGINS="http://localhost:5173,http://127.0.0.1:5173" \
    go run ./cmd/clavesa/... ui --no-browser --workspace "$WORKSPACE" &
(cd ui && npm run dev) &

wait
