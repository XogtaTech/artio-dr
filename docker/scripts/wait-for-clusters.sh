#!/bin/bash
set -euo pipefail

echo "Waiting for all clusters to be ready..."

# Wait for primary NN
echo "Waiting for primary NameNode..."
for i in {1..60}; do
    if nc -z primary-nn 8020 2>/dev/null; then
        echo "Primary NameNode is ready"
        break
    fi
    sleep 2
done

# Wait for primary HMS
echo "Waiting for primary HMS..."
for i in {1..60}; do
    if nc -z primary-hms 9083 2>/dev/null; then
        echo "Primary HMS is ready"
        break
    fi
    sleep 2
done

# Wait for primary KMS
echo "Waiting for primary KMS..."
for i in {1..60}; do
    if nc -z primary-kms 16000 2>/dev/null; then
        echo "Primary KMS is ready"
        break
    fi
    sleep 2
done

# Wait for DR NN
echo "Waiting for DR NameNode..."
for i in {1..60}; do
    if nc -z dr-nn 8020 2>/dev/null; then
        echo "DR NameNode is ready"
        break
    fi
    sleep 2
done

# Wait for DR HMS
echo "Waiting for DR HMS..."
for i in {1..60}; do
    if nc -z dr-hms 9083 2>/dev/null; then
        echo "DR HMS is ready"
        break
    fi
    sleep 2
done

# Wait for DR KMS
echo "Waiting for DR KMS..."
for i in {1..60}; do
    if nc -z dr-kms 16000 2>/dev/null; then
        echo "DR KMS is ready"
        break
    fi
    sleep 2
done

echo "All clusters are ready!"