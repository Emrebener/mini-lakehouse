#!/usr/bin/env bash
# Writes the local secrets file once. An existing file is kept: Lakekeeper stores the
# warehouse credential encrypted with LAKEKEEPER_PG_ENCRYPTION_KEY, so regenerating it
# would lock the catalog out of its own data. Delete the file by hand to start over.
set -euo pipefail

env_file="${ENV_FILE:-.env}"

if [ -f "$env_file" ]; then
    echo "$env_file already exists, keeping it"
    exit 0
fi

umask 077
# Hex for anything that ends up in a URL (the Postgres password); the STS signing key is
# base64, the format SeaweedFS's own examples use.
cat > "$env_file" <<ENV
POSTGRES_PASSWORD=$(openssl rand -hex 16)
LAKEKEEPER_PG_ENCRYPTION_KEY=$(openssl rand -hex 32)
SEAWEED_ACCESS_KEY=SW$(openssl rand -hex 12)
SEAWEED_SECRET_KEY=$(openssl rand -hex 32)
SEAWEED_STS_SIGNING_KEY=$(openssl rand -base64 32)
ENV
chmod 600 "$env_file"
echo "wrote $env_file"
