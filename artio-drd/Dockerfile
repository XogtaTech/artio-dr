# artio-drd as a container: one static binary on a minimal base with the CA
# bundle it needs to talk to clouds. The binary is cross-compiled outside
# the image — the Go compiler under CPU emulation was seen to crash — and
# copied in:
#
#   CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags='-s -w' -o build/artio-drd-linux-amd64 ./cmd/artio-drd
#   docker buildx build --platform linux/amd64 -f artio-drd/Dockerfile -t artio-drd:demo artio-drd
FROM gcr.io/distroless/static-debian12:nonroot
ARG BIN=build/artio-drd-linux-amd64
COPY ${BIN} /artio-drd
USER nonroot
ENTRYPOINT ["/artio-drd"]
