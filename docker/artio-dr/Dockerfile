# Artio DR Daemon Dockerfile
# Builds the Go daemon and packages it with config for dual-cluster deployment

FROM golang:1.26.11-bookworm AS builder

WORKDIR /src
COPY artio-drd/ ./artio-drd/
RUN cd artio-drd && CGO_ENABLED=0 go build -mod=vendor -o /out/artio-drd ./cmd/artio-drd

FROM ubuntu:22.04

# Install runtime dependencies
RUN apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \
    openjdk-11-jre-headless \
    krb5-user \
    netcat-openbsd \
    curl \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Set up Kerberos
ENV KRB5_CONFIG=/etc/krb5.conf

# Create artio-dr user
RUN groupadd -r artio-dr && useradd -r -g artio-dr -d /opt/artio-dr -s /bin/bash artio-dr

# Copy built binary
COPY --from=builder /out/artio-drd /opt/artio-dr/bin/artio-drd
RUN chmod +x /opt/artio-dr/bin/artio-drd

# Copy config
COPY docker/artio-dr/conf/artio-dr.yaml /etc/artio-dr/artio-dr.yaml

# Copy scripts
COPY docker/scripts/ /scripts/
RUN chmod +x /scripts/*.sh

# Create work directories
RUN mkdir -p /artio-dr/audit-spill /artio-dr/seed-stage /artio-dr/editlog-stage /artio-dr/work \
    && chown -R artio-dr:artio-dr /artio-dr

# Set up Kerberos keytab directory
RUN mkdir -p /etc/security/keytabs && chmod 700 /etc/security/keytabs

USER artio-dr
WORKDIR /opt/artio-dr

ENV PATH="/opt/artio-dr/bin:${PATH}"
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

ENTRYPOINT ["/scripts/wait-for-clusters.sh"]
CMD ["artio-drd", "run", "/etc/artio-dr/artio-dr.yaml"]