#!/bin/sh
# Everything Artio DR claims, checked in one command.
#
# The claims are about replication: that a table arrives whole or not at all,
# that the state file never runs ahead of the target, that a replica can be
# read by the catalog that holds it. There is a GitHub workflow in this
# repository and no remote to run it on, so this script is what actually
# gates.
#
#   ci/check.sh
#
# What it does not cover is printed at the end. That list is the point as much
# as the checks are: a gate that quietly covers less than the reader assumes is
# how a guarantee turns back into a habit.
set -eu

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

echo "== shared proxy rule"
# docs/proxy-conformance.json is a copy of artio-ingest's, the proxy rule
# (artio-ingest docs/PROXY.md) as test vectors. The Go proxy (internal/proxyenv)
# and the JVM's (artio-dr-common ProxyEnvironment) test against the copy, so
# it must equal artio-ingest's or the copies drift apart. An unreachable or
# missing upstream file fails the check: it is never a pass.
vectors_ref=${ARTIO_INGEST_PROXY_VECTORS_REF:-main}
upstream=$(mktemp)
if ! curl -fsSL --retry 3 --retry-delay 5 -o "$upstream" \
	"https://raw.githubusercontent.com/XogtaTech/artio-ingest/$vectors_ref/docs/proxy-conformance.json"; then
	echo "could not read artio-ingest's docs/proxy-conformance.json at $vectors_ref; the shared proxy rule was not checked" >&2
	exit 1
fi
diff -u "$upstream" docs/proxy-conformance.json || {
	echo "docs/proxy-conformance.json differs from artio-ingest's at $vectors_ref; copy it and make internal/proxyenv and ProxyEnvironment pass it" >&2
	exit 1
}
rm -f "$upstream"

# Every module in the repository, found rather than listed, so a module added
# without being named here is still gated. Vendored trees and leftover
# worktrees are not ours to check.
modules=$(find . -name go.mod \
	-not -path '*/vendor/*' -not -path '*/third_party/*' \
	-not -path '*/node_modules/*' -not -path '*/.claude/*' \
	-exec dirname {} \; | sort)

for m in $modules; do
	echo "== $m"
	(
		cd "$m"
		unformatted=$(gofmt -l . | grep -vE 'vendor/|third_party/' || true)
		if [ -n "$unformatted" ]; then
			echo "gofmt would rewrite:" >&2
			echo "$unformatted" >&2
			exit 1
		fi
		go vet ./...
		# Into a temporary directory when there is anything to write: `go build
		# ./...` puts a binary beside every main package, and some of those
		# binaries are committed, so the gate left the working tree dirty every
		# time it ran. A module with no main package writes nothing and takes
		# the plain form, because -o wants somewhere to put something.
		if go list -f '{{if eq .Name "main"}}x{{end}}' ./... | grep -q x; then
			go build -o "$(mktemp -d)/" ./...
		else
			go build ./...
		fi
		go test ./... -race -count=1 -timeout=900s
	)
done

cat <<'GAPS'

== passed. what this gate does not cover:

  - Both clouds. The replication tests use in-memory stores and a local
    catalog; S3, GCS, ADLS and their catalogs are reached only by a live run.
  - HDFS and the Hive Metastore. docker/ brings them up; this does not.
  - The daemon under a real failover. Stopping the primary and starting the
    standby is a runbook, and the runbook is not executable.
GAPS
