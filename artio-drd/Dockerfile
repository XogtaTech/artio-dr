# artio-drd as a container: one static binary on a minimal base with the CA
# bundle it needs to talk to clouds. The binary is cross-compiled outside
# the image — the Go compiler under CPU emulation was seen to crash — and
# copied in:
#
#   CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags='-s -w' -o build/artio-drd-linux-amd64 ./cmd/artio-drd
#   docker buildx build --platform linux/amd64 -f artio-drd/Dockerfile -t artio-drd:demo artio-drd
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
# checkov:skip=CKV_DOCKER_2: distroless static has no shell or HTTP client to run a probe with; the orchestrator probes the daemon's admin /health endpoint (artio-dr-deploy) instead.
ARG BIN=build/artio-drd-linux-amd64
COPY ${BIN} /artio-drd
# 65532 is distroless's nonroot user, given numerically so the runtime can
# verify it is not root without reading /etc/passwd.
USER 65532:65532
ENTRYPOINT ["/artio-drd"]
