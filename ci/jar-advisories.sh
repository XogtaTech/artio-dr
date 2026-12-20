#!/bin/sh
# The daemon JAR carries no library with a published advisory that has a
# fixed release.
#
#   ci/jar-advisories.sh artio-dr-core/target/artio-dr-core-<version>-all.jar
#
# Trivy reads every library the shaded JAR bundles (its Maven entries and
# the JARs' own manifests) against its vulnerability and Java databases. An
# advisory with no fixed release anywhere is reported but does not fail the
# check (--ignore-unfixed); one with a fix fails it, so a library the daemon
# can move off is moved off before release.
#
# Uses trivy from PATH when present; otherwise downloads the pinned release
# below and checks its SHA-256 first.
set -eu

jar=${1:?usage: ci/jar-advisories.sh <daemon JAR>}
version=0.77.0
sha256=c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

trivy=$(command -v trivy || true)
if [ -z "$trivy" ]; then
	tarball="trivy_${version}_Linux-64bit.tar.gz"
	curl -fsSL -o "$work/$tarball" "https://github.com/aquasecurity/trivy/releases/download/v$version/$tarball"
	echo "$sha256  $work/$tarball" | sha256sum -c --quiet -
	tar -xzf "$work/$tarball" -C "$work" trivy
	trivy="$work/trivy"
fi

# rootfs over a directory holding only the JAR: the Java analyser looks
# inside it, and nothing else is scanned.
mkdir "$work/jar"
cp "$jar" "$work/jar/"
"$trivy" rootfs --scanners vuln --ignore-unfixed --exit-code 1 --timeout 30m \
	--db-repository mirror.gcr.io/aquasec/trivy-db:2 \
	--java-db-repository mirror.gcr.io/aquasec/trivy-java-db:1 \
	--cache-dir "${TRIVY_CACHE_DIR:-$work/cache}" \
	"$work/jar"
echo "ok: $(basename "$jar") carries no advisory with a fixed release"
