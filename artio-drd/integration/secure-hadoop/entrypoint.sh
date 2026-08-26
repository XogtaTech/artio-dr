#!/usr/bin/env bash
set -euo pipefail

exec java -cp "$FIXTURE_CP" com.xogtatech.artio.acceptance.SecureHadoopFixture
