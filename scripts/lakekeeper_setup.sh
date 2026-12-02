#!/bin/sh
# One-shot job run by Compose (service lakekeeper-setup): bootstraps the catalog and creates
# the `lakehouse` warehouse. Safe to run again: it looks before it acts.
# Bootstrapping accepts Lakekeeper's terms of use (Apache 2.0).
set -eu

LK="${LAKEKEEPER_URL:-http://lakekeeper:8181}"
PROJECT=00000000-0000-0000-0000-000000000000

# Both of these are plain-string checks on compact-or-spaced JSON.
if curl -fsS "$LK/management/v1/info" | grep -Eq '"bootstrapped": ?true'; then
    echo "catalog already bootstrapped"
else
    echo "bootstrapping catalog"
    curl -fsS -X POST "$LK/management/v1/bootstrap" \
        -H 'Content-Type: application/json' \
        --data '{"accept-terms-of-use": true}'
fi

if curl -fsS "$LK/management/v1/warehouse" | grep -Eq '"name": ?"lakehouse"'; then
    echo "warehouse lakehouse already exists"
    exit 0
fi

echo "creating warehouse lakehouse"
curl -fsS -X POST "$LK/management/v1/warehouse" \
    -H 'Content-Type: application/json' \
    --data @- <<JSON
{
  "warehouse-name": "lakehouse",
  "project-id": "$PROJECT",
  "storage-profile": {
    "type": "s3",
    "bucket": "lakehouse",
    "key-prefix": "warehouse",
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
