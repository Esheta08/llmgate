#!/usr/bin/env bash
# Writes deploy/.env and starts the stack. Run on the server; safe to run again (updates, changed provider keys).
#   SITE_ADDRESS=llm.example.com ./deploy/setup.sh
# Provider keys come from AWS Parameter Store (/llmgate/groq-api-key, /llmgate/gemini-api-key) when available.
set -euo pipefail
cd "$(dirname "$0")"
umask 077 # .env is readable by its owner only
touch .env

get() { sed -n "s/^$1=//p" .env | head -1; }
put() { # name value: replaces or adds one line
  { grep -v "^$1=" .env || true; printf '%s=%s\n' "$1" "$2"; } > .env.new && mv .env.new .env
}
param() { # empty if there is no AWS CLI, no permission or no such parameter
  aws ssm get-parameter --name "$1" --with-decryption --query Parameter.Value --output text 2>/dev/null || true
}

# Made once on the server and then kept: changing DB_PASSWORD later would lock the gateway out of its database.
for name in LLMGATE_ADMIN_KEY DB_PASSWORD GRAFANA_PASSWORD; do
  [ -n "$(get "$name")" ] || put "$name" "$(openssl rand -hex 24)"
done
[ -z "${SITE_ADDRESS:-}" ] || put SITE_ADDRESS "$SITE_ADDRESS"
[ -n "$(get SITE_ADDRESS)" ] || { echo "Set SITE_ADDRESS, e.g. SITE_ADDRESS=llm.example.com $0" >&2; exit 1; }

groq="${GROQ_API_KEY:-$(param /llmgate/groq-api-key)}"
gemini="${GEMINI_API_KEY:-$(param /llmgate/gemini-api-key)}"
[ -z "$groq" ] || put GROQ_API_KEY "$groq"
[ -z "$gemini" ] || put GEMINI_API_KEY "$gemini"
[ -n "$(get GROQ_API_KEY)$(get GEMINI_API_KEY)" ] || echo "WARNING: no provider key found, so no model can answer" >&2

docker compose up -d --build --wait --wait-timeout 900 caddy gateway grafana prometheus
echo "LLMGate is running at: $(get SITE_ADDRESS)"
