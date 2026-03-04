#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PLUGIN_DIR="${ROOT_DIR}/plugins"
WORK_DIR="${ROOT_DIR}/.tmp-iceberg-build"

mkdir -p "${PLUGIN_DIR}" "${WORK_DIR}"

echo "[build] iceberg kafka connect runtime zip"
docker run --rm \
  -v "${WORK_DIR}:/workspace" \
  eclipse-temurin:17-jdk bash -lc '
    set -euo pipefail
    apt-get update
    apt-get install -y git unzip wget
    wget -q https://services.gradle.org/distributions/gradle-8.14.3-bin.zip
    unzip -q gradle-8.14.3-bin.zip -d /opt
    export PATH=/opt/gradle-8.14.3/bin:$PATH
    git clone --depth 1 https://github.com/apache/iceberg.git
    cd iceberg
    # Resolve task name dynamically because project paths can change across versions.
    TASK="$(
      ./gradlew -q tasks --all \
      | sed -n "s/^[[:space:]]*\\(:[^[:space:]]*distZip\\)[[:space:]].*/\\1/p" \
      | grep -Ei "kafka.*connect.*runtime|connect.*runtime.*kafka|iceberg.*connect.*runtime" \
      | head -n 1
    )"

    if [ -z "$TASK" ]; then
      echo "failed to find kafka connect runtime distZip task"
      ./gradlew -q tasks --all | grep -Ei "kafka|connect|distZip" || true
      exit 1
    fi

    echo "resolved gradle task: $TASK"
    ./gradlew -x test -x integrationTest "$TASK"

    ZIP_PATH="$(find . -type f -name "iceberg-kafka-connect-runtime-*.zip" | head -n 1)"
    if [ -z "$ZIP_PATH" ]; then
      echo "runtime zip not found after build"
      find . -type f -name "*.zip" | head -n 50
      exit 1
    fi

    cp "$ZIP_PATH" /workspace/
  '

cp "${WORK_DIR}"/iceberg-kafka-connect-runtime-*.zip "${PLUGIN_DIR}/"
ls -lh "${PLUGIN_DIR}"/iceberg-kafka-connect-runtime-*.zip
echo "[done] plugin zip copied to ${PLUGIN_DIR}"
