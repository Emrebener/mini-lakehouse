#!/bin/sh
# Bootstraps the catalog and creates a warehouse. Safe to run again: it looks before it acts.
# Bootstrapping accepts Lakekeeper's terms of use (Apache 2.0).
#
#   lakekeeper_setup.sh [NAME]
#
# NAME defaults to `lakehouse`, the main warehouse. Its files live under the bucket's
# `warehouse/` prefix, as they always have; any other warehouse lives under `NAME/`.
# Run by Compose (service lakekeeper-setup: `make up`, `make warehouse NAME=...`) and, on the
# host, by the integration tests (LAKEKEEPER_URL=http://127.0.0.1:8181).
set -eu

LK="${LAKEKEEPER_URL:-http://lakekeeper:8181}"
PROJECT=00000000-0000-0000-0000-000000000000
NAME="${1:-lakehouse}"

# The name goes into a grep pattern, a JSON body and a key prefix: keep it plain.
case "$NAME" in
    "" | *[!A-Za-z0-9_-]*)
        echo "warehouse name must be letters, digits, '_' or '-': $NAME" >&2
        exit 2
        ;;
esac
if [ "$NAME" = lakehouse ]; then
    PREFIX=warehouse
else
    PREFIX="$NAME"
fi

# Both of these are plain-string checks on compact-or-spaced JSON.
if curl -fsS "$LK/management/v1/info" | grep -Eq '"bootstrapped": ?true'; then
    echo "catalog already bootstrapped"
else
    echo "bootstrapping catalog"
    curl -fsS -X POST "$LK/management/v1/bootstrap" \
        -H 'Content-Type: application/json' \
        --data '{"accept-terms-of-use": true}'
fi

if curl -fsS "$LK/management/v1/warehouse" | grep -Eq "\"name\": ?\"$NAME\""; then
    echo "warehouse $NAME already exists"
    exit 0
fi

echo "creating warehouse $NAME"
curl -fsS -X POST "$LK/management/v1/warehouse" \
    -H 'Content-Type: application/json' \
    --data @- <<JSON
{
  "warehouse-name": "$NAME",
  "project-id": "$PROJECT",
  "storage-profile": {
    "type": "s3",
    "bucket": "lakehouse",
    "key-prefix": "$PREFIX",
    "endpoint": "http://seaweedfs.localhost:8333",
    "sts-endpoint": "http://seaweedfs.localhost:8333",
    "region": "local",
    "path-style-access": true,
    "flavor": "s3-compat",
    "sts-enabled": true,
    "remote-signing-enabled": false
  },
  "storage-credential": {
    "type": "s3",
    "credential-type": "access-key",
    "aws-access-key-id": "$SEAWEED_ACCESS_KEY",
    "aws-secret-access-key": "$SEAWEED_SECRET_KEY"
  },
  "delete-profile": {"type": "hard"}
}
JSON
echo
echo "done"
