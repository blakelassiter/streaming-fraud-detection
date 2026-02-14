#!/bin/bash
set -euo pipefail

SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
SCHEMA_DIR="$(cd "$(dirname "$0")/../schemas" && pwd)"

echo "Registering Avro schemas with Schema Registry..."

register_schema() {
  local subject="$1"
  local schema_file="$2"

  # Read schema, escape for JSON payload
  local schema
  schema=$(cat "$schema_file" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')

  echo "  Registering: $subject"
  local response
  response=$(curl -s -w "\n%{http_code}" -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data "{\"schema\": $schema}" \
    "$SCHEMA_REGISTRY_URL/subjects/$subject/versions")

  local http_code
  http_code=$(echo "$response" | tail -1)
  local body
  body=$(echo "$response" | head -1)

  if [ "$http_code" -ge 200 ] && [ "$http_code" -lt 300 ]; then
    echo "    OK (id: $(echo "$body" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])'))"
  else
    echo "    FAILED ($http_code): $body"
    return 1
  fi
}

register_schema "transactions-value" "$SCHEMA_DIR/transaction.avsc"
register_schema "account-updates-value" "$SCHEMA_DIR/account.avsc"
register_schema "merchant-updates-value" "$SCHEMA_DIR/merchant.avsc"
register_schema "enriched-transactions-value" "$SCHEMA_DIR/enriched-transaction.avsc"
register_schema "fraud-alerts-value" "$SCHEMA_DIR/fraud-alert.avsc"

echo ""
echo "Verifying registered subjects..."
curl -s "$SCHEMA_REGISTRY_URL/subjects" | python3 -m json.tool

echo ""
echo "Schema registration complete."
