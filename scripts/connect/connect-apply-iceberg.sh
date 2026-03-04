#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"

bash "${SCRIPT_DIR}/connect-apply.sh" iceberg-security-proc "${ROOT_DIR}/connectors/iceberg-sink-security-proc.json"
bash "${SCRIPT_DIR}/connect-apply.sh" iceberg-security-net "${ROOT_DIR}/connectors/iceberg-sink-security-net.json"
bash "${SCRIPT_DIR}/connect-apply.sh" iceberg-security-file "${ROOT_DIR}/connectors/iceberg-sink-security-file.json"
