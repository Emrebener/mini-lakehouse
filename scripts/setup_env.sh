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

if ! command -v openssl > /dev/null; then
    echo "openssl is needed to generate the secrets; $env_file was not written" >&2
    exit 1
fi

# Generate everything before writing anything: a failure leaves no file, so the next run
# does not keep a half-written one. (`set -e` does not stop at a failed `$(...)` inside a
# here-document.) Hex for anything that ends up in a URL (the Postgres password); the STS
# signing key is base64, the format SeaweedFS's own examples use.
postgres_password=$(openssl rand -hex 16)
encryption_key=$(openssl rand -hex 32)
access_key=SW$(openssl rand -hex 12)
secret_key=$(openssl rand -hex 32)
signing_key=$(openssl rand -base64 32)

umask 077
cat > "$env_file" <<ENV
POSTGRES_PASSWORD=$postgres_password
LAKEKEEPER_PG_ENCRYPTION_KEY=$encryption_key
SEAWEED_ACCESS_KEY=$access_key
SEAWEED_SECRET_KEY=$secret_key
SEAWEED_STS_SIGNING_KEY=$signing_key
ENV
chmod 600 "$env_file"
echo "wrote $env_file"
