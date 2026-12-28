#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

echo "=== Running full Linux verification (blood check + blood test + release build + TS interop) ==="
docker build --progress=plain -f docker/Dockerfile.linux-test .

echo "=== Building minimal production Linux container image ==="
docker build --progress=plain -t blood-clusters:local -f Dockerfile .
docker images blood-clusters:local --format "table {{.Repository}}:{{.Tag}}\t{{.Size}}"
