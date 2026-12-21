#!/bin/sh
# Carries Maven's local repository for the Docker builds between CI runs.
#
#   ci/m2-cache.sh load <dir>   before docker build: <dir> into the cache mount
#   ci/m2-cache.sh save <dir>   after docker build: the cache mount into <dir>
#
# The Dockerfiles that run Maven mount its local repository as the BuildKit
# cache "artio-m2" (RUN --mount=type=cache,id=artio-m2,...). On a developer's
# machine that cache lives in the builder and lasts; a GitHub-hosted runner
# starts with an empty builder every time, so every build fetched everything
# from Maven Central again and met its 429 rate limit. The workflow restores
# <dir> with actions/cache; load copies it into the cache mount, the build
# then finds every artifact it has seen before, and save copies the mount
# (with whatever the build fetched) back out for actions/cache to keep.
#
# Both steps are small builds on the Maven image the Dockerfiles already use,
# so nothing else is pulled. They print the file counts: when save finds none
# beyond what load brought, the build fetched nothing.
set -eu

usage() { echo "usage: $0 load|save <dir>" >&2; exit 2; }
[ $# -eq 2 ] || usage
cmd=$1
dir=$2
image=${M2_CACHE_IMAGE:-maven:3.9.9-eclipse-temurin-17}
mount="--mount=type=cache,id=artio-m2,target=/m2"
# Each step must run, not come from the layer cache, yet --no-cache would also
# hand it a fresh, empty cache mount; a build argument that differs every
# time makes it run against the real one.
nonce="M2_CACHE_RUN=$(date +%s)-$$"

count() { find "$1" -type f | wc -l | tr -d ' '; }

case $cmd in
load)
	if [ ! -d "$dir" ] || [ "$(count "$dir")" = 0 ]; then
		echo "m2-cache: $dir is empty; the build fetches what it needs"
		exit 0
	fi
	docker build --build-arg "$nonce" --quiet --output type=cacheonly --file - "$dir" >/dev/null <<DOCKERFILE
FROM $image
ARG M2_CACHE_RUN
RUN $mount --mount=type=bind,target=/seed echo "\$M2_CACHE_RUN" && cp -a /seed/. /m2/
DOCKERFILE
	echo "m2-cache: loaded $(count "$dir") files from $dir"
	;;
save)
	before=0
	if [ -d "$dir" ]; then before=$(count "$dir"); fi
	work=$(mktemp -d)
	trap 'rm -rf "$work"' EXIT
	mkdir "$work/context"
	# A failed download leaves a *.lastUpdated marker that would make a later
	# run skip the artifact, and .locks holds the build's lock files; neither
	# is kept.
	docker build --build-arg "$nonce" --quiet --output "type=local,dest=$work/out" --file - "$work/context" >/dev/null <<DOCKERFILE
FROM $image AS m2
ARG M2_CACHE_RUN
RUN $mount echo "\$M2_CACHE_RUN" && mkdir /out && cp -a /m2/. /out/ && find /out \\( -name '*.lastUpdated' -o -name .locks \\) -prune -exec rm -rf {} +
FROM scratch
COPY --from=m2 /out /
DOCKERFILE
	rm -rf "$dir"
	mkdir -p "$(dirname "$dir")"
	mv "$work/out" "$dir"
	after=$(count "$dir")
	echo "m2-cache: saved $after files to $dir ($((after - before)) more than were loaded)"
	;;
*) usage ;;
esac
