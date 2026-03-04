#!/usr/bin/env bash
set -euo pipefail

MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://minio:9000}"
MINIO_ACCESS_KEY="${MINIO_ACCESS_KEY:-admin}"
MINIO_SECRET_KEY="${MINIO_SECRET_KEY:-password123}"
MINIO_BUCKET="${MINIO_BUCKET:-security-lake}"
MINIO_CUSTOMERS="${MINIO_CUSTOMERS:-CUST01}"

mc alias set local "${MINIO_ENDPOINT}" "${MINIO_ACCESS_KEY}" "${MINIO_SECRET_KEY}"
mc mb -p "local/${MINIO_BUCKET}" || true

# Create marker objects to make customer-aware Iceberg prefixes visible in UI/policy setup.
tmp_marker="$(mktemp)"
trap 'rm -f "${tmp_marker}"' EXIT
: > "${tmp_marker}"

for cid in ${MINIO_CUSTOMERS//,/ }; do
  for table in security_net security_proc security_file; do
    target="local/${MINIO_BUCKET}/iceberg/warehouse/customer_id=${cid}/bronze/${table}/.init"
    mc cp "${tmp_marker}" "${target}" >/dev/null
  done
done

mc ls "local/${MINIO_BUCKET}/iceberg/warehouse/" || true
echo "minio-init done (customers: ${MINIO_CUSTOMERS})"
