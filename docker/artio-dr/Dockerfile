# Artio DR Daemon Dockerfile
# Builds the Go daemon and packages it with config for dual-cluster deployment

FROM golang:1.26.12-bookworm AS builder

WORKDIR /src
COPY artio-drd/ ./artio-drd/
WORKDIR /src/artio-drd
RUN CGO_ENABLED=0 go build -mod=vendor -o /out/artio-drd ./cmd/artio-drd

FROM ubuntu:22.04

# Install runtime dependencies
# Unpinned on purpose: the image takes the distribution's current security
# updates at each build rather than freezing package versions.
# hadolint ignore=DL3008
RUN apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends \
    krb5-user \
    netcat-openbsd \
    curl \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Set up Kerberos
ENV KRB5_CONFIG=/etc/krb5.conf

# Create artio-dr user
RUN groupadd -r -g 10001 artio-dr && useradd -r -u 10001 -g artio-dr -d /opt/artio-dr -s /bin/bash artio-dr

# Copy built binary
COPY --from=builder /out/artio-drd /opt/artio-dr/bin/artio-drd
RUN chmod +x /opt/artio-dr/bin/artio-drd

# Copy config
COPY docker/artio-dr/conf/artio-drd.yaml /etc/artio-dr/artio-drd.yaml

# Copy scripts
COPY docker/scripts/ /scripts/
RUN chmod +x /scripts/*.sh

# Create work directories
RUN mkdir -p /artio-dr/audit-spill /artio-dr/seed-stage /artio-dr/editlog-stage /artio-dr/work \
    && chown -R artio-dr:artio-dr /artio-dr

# Set up Kerberos keytab directory
RUN mkdir -p /etc/security/keytabs && chmod 700 /etc/security/keytabs

USER 10001:10001
WORKDIR /opt/artio-dr

ENV PATH="/opt/artio-dr/bin:${PATH}"

# Liveness: the admin server answers. /health itself returns 503 until the
# daemon is LIVE (catch-up included), so the probe asks only for an answer,
# not a 200; readiness is /health's status and /admin/readiness.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD ["curl", "-s", "-o", "/dev/null", "-m", "4", "http://127.0.0.1:8080/health"]

ENTRYPOINT ["/scripts/wait-for-clusters.sh"]
CMD ["artio-drd", "run", "/etc/artio-dr/artio-drd.yaml"]