#!/bin/bash
set -euo pipefail

# Wait for KDC to be ready
echo "Waiting for KDC at kdc:88..."
for i in {1..60}; do
    if nc -z kdc 88 2>/dev/null; then
        echo "KDC is ready"
        exit 0
    fi
    sleep 2
done
echo "ERROR: KDC not ready after 120 seconds"
exit 1