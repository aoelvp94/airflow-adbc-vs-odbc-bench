#!/usr/bin/env bash
# Create or refresh .env with locally generated Fernet + JWT secrets.
# Never commit .env. Demo passwords for Postgres stay in .env.example.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ENV_FILE="${ENV_FILE:-$REPO_ROOT/.env}"
EXAMPLE="$REPO_ROOT/.env.example"

if [ ! -f "$EXAMPLE" ]; then
  echo "Missing $EXAMPLE" >&2
  exit 1
fi

if [ ! -f "$ENV_FILE" ]; then
  cp "$EXAMPLE" "$ENV_FILE"
  echo "Created $ENV_FILE from .env.example"
fi

# Prefer cryptography's Fernet generator when available; fall back to openssl.
if python3 -c "from cryptography.fernet import Fernet" 2>/dev/null; then
  FERNET_KEY="$(python3 -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())')"
else
  FERNET_KEY="$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')"
fi
JWT_SECRET="$(openssl rand -hex 32)"
API_SECRET="$(openssl rand -hex 32)"

# Rewrite key lines in place (portable enough for Linux/macOS).
tmp="$(mktemp)"
awk -v fernet="$FERNET_KEY" -v jwt="$JWT_SECRET" -v api="$API_SECRET" '
  BEGIN { done_f=0; done_j=0; done_a=0 }
  /^AIRFLOW__CORE__FERNET_KEY=/ { print "AIRFLOW__CORE__FERNET_KEY=" fernet; done_f=1; next }
  /^AIRFLOW__API_AUTH__JWT_SECRET=/ { print "AIRFLOW__API_AUTH__JWT_SECRET=" jwt; done_j=1; next }
  /^AIRFLOW__API__SECRET_KEY=/ { print "AIRFLOW__API__SECRET_KEY=" api; done_a=1; next }
  { print }
  END {
    if (!done_f) print "AIRFLOW__CORE__FERNET_KEY=" fernet
    if (!done_j) print "AIRFLOW__API_AUTH__JWT_SECRET=" jwt
    if (!done_a) print "AIRFLOW__API__SECRET_KEY=" api
  }
' "$ENV_FILE" > "$tmp"
mv "$tmp" "$ENV_FILE"

# Ensure AIRFLOW_UID for Linux bind mounts.
if ! grep -q '^AIRFLOW_UID=' "$ENV_FILE"; then
  echo "AIRFLOW_UID=$(id -u)" >> "$ENV_FILE"
fi

echo "Wrote local demo keys into $ENV_FILE (not for production)."
