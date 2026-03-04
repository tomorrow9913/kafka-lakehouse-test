# Iceberg Kafka Connect Plugin Install

Reference: [Apache Iceberg Kafka Connect (nightly)](https://iceberg.apache.org/docs/nightly/kafka-connect/)

## Why this is needed

`org.apache.iceberg.connect.IcebergSinkConnector` is not available from the current Confluent Hub coordinates used in this project.  
Use the Iceberg runtime zip built/distributed by Apache Iceberg and install it into Kafka Connect.

## Steps

0. Default behavior in this repo:
- Kafka Connect startup tries Confluent Hub package first:
  - `iceberg/iceberg-kafka-connect:latest`
  - fallback `tabular/iceberg-kafka-connect:latest`
- If both fail, it falls back to local zip in `./plugins`.

1. Prepare plugin directory:
```bash
cd /Users/mqueue/Desktop/project/sentinel-lake
bash ./scripts/plugins/prepare-iceberg-plugin.sh
```

2. Put Iceberg runtime zip into `./plugins/`:
- filename should match `*iceberg*kafka*connect*runtime*.zip`
- or build it locally:
```bash
bash ./scripts/plugins/build-iceberg-connect-plugin.sh
```

3. Recreate connect:
```bash
docker compose up -d --force-recreate kafka-connect
```

4. Verify plugin load:
```bash
curl -s http://localhost:8083/connector-plugins | jq .
```
- Must include `org.apache.iceberg.connect.IcebergSinkConnector`.

5. Apply connectors:
```bash
bash ./scripts/connect/connect-apply-iceberg.sh
```
