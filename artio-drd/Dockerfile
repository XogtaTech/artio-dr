# artio-drd as a container: one static binary on a minimal base with the CA
# bundle it needs to talk to clouds. Built from the vendored tree, so the
# image matches the checked-in dependencies exactly.
#
#   docker buildx build --platform linux/amd64 -f artio-drd/Dockerfile -t artio-drd:demo artio-drd
FROM golang:1.24-bookworm AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 GOFLAGS=-mod=vendor go build -trimpath -ldflags='-s -w' -o /artio-drd ./cmd/artio-drd

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /artio-drd /artio-drd
USER nonroot
ENTRYPOINT ["/artio-drd"]
