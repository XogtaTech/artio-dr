# Changelog

Earlier releases are described on the GitHub releases page.

## Unreleased

### Fixed
- The Java engine sent `audit.password: "${ARTIO_DR_DB_PASSWORD}"` (as in
  `docker/artio-dr/conf/artio-dr.yaml` and the deployment example) to the
  database as the literal text. A `${NAME}` in `audit.password` is now read
  through `SecretEnv`: from the file `NAME_FILE` names, from `NAME` only under
  `-allow-env-secrets` / `ARTIO_ALLOW_ENV_SECRETS=1`, and a placeholder that
  resolves to nothing stops startup with a message naming `NAME_FILE`. The
  systemd unit shows `ARTIO_DR_DB_PASSWORD_FILE` through `LoadCredential=`.
- A Kerberos metastore that refuses the SASL mechanism was reported as
  `SASL init token: write: broken pipe` when its close reset the connection
  under the client's token write. The client now reads the refusal already on
  the wire and reports the server's reason, as thriftsasl does.

## v1.2.0

### Upgrade notes
- **Breaking default: secrets come from files.** `artio-drd` (`run` and
  `iceberg`) and the Java daemon now refuse a secret supplied as a plain
  environment variable: `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`,
  `AWS_CONTAINER_AUTHORIZATION_TOKEN`, `AZURE_STORAGE_KEY`,
  `AZURE_STORAGE_SAS_TOKEN`, `AZURE_CLIENT_SECRET`, `ARTIO_DR_ADMIN_TOKEN`,
  and any `${NAME}` in an `artio-drd iceberg` config whose name holds a
  password, secret, token, credential or key (`POLARIS_CLIENT_SECRET`, ...).
  Move each to `NAME_FILE`, naming an owner-only file (mode 0400 or 0600).
  The startup error names the variable to move.
  One-line opt-out: `-allow-env-secrets` or `ARTIO_ALLOW_ENV_SECRETS=1`
  (each variable is then accepted and warned about once).
- `-require-secret-files` and `ARTIO_REQUIRE_SECRET_FILES`, the switches
  Artio Keyring and Artio Custody take, are accepted as aliases of the
  default; set together with the opt-in, they win. A value of either
  variable that is not a boolean is an error.
- Not covered: variables a library or child process reads for itself — the
  Java engine's Hadoop/S3A and JDBC clients, Spark, a cloud CLI, the Postgres
  image's `POSTGRES_PASSWORD` in the test compose files. Identifiers
  (`AWS_ACCESS_KEY_ID`, `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`) and
  `GOOGLE_APPLICATION_CREDENTIALS` (a path) stay plain variables.

### Added
- `artio-drd/internal/secretenv`: one helper for every secret the Go daemon
  reads from outside its config, and for `${NAME}` expansion in the `iceberg`
  config, where every `NAME` now also honours `NAME_FILE`.
- `SecretEnv` in the Java engine, the same rule for its admin token
  (`ARTIO_DR_ADMIN_TOKEN_FILE`).

### Changed
- `docker/docker-compose.yml` no longer sets `ARTIO_DR_DB_PASSWORD`, which
  nothing read. The deployment README no longer claims the daemon config
  expands `${env:VAR}`; it does not.
- Dependencies stay at their tags: the HDFS fork at
  `third_party/hdfs/v0.12.0-artio.1`, thriftsasl v1.0.1, avroguard v0.1.0.
