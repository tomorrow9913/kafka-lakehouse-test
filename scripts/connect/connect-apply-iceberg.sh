#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
CUSTOMER_ID="${CUSTOMER_ID:-CUST01}"
WAREHOUSE_BASE="s3a://security-lake/iceberg/warehouse"

apply_with_customer_warehouse() {
  local connector_name="$1"
  local src_file="$2"
  local tmp_file
  tmp_file="$(mktemp)"
  jq --arg wh "${WAREHOUSE_BASE}/customer_id=${CUSTOMER_ID}" '.["iceberg.catalog.warehouse"] = $wh' "${src_file}" > "${tmp_file}"
  bash "${SCRIPT_DIR}/connect-apply.sh" "${connector_name}" "${tmp_file}"
  rm -f "${tmp_file}"
}

apply_with_customer_warehouse iceberg-security-proc "${ROOT_DIR}/connectors/iceberg-sink-security-proc.json"
apply_with_customer_warehouse iceberg-security-net "${ROOT_DIR}/connectors/iceberg-sink-security-net.json"
apply_with_customer_warehouse iceberg-security-file "${ROOT_DIR}/connectors/iceberg-sink-security-file.json"
