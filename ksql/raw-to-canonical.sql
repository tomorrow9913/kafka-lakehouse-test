SET 'auto.offset.reset' = 'earliest';

CREATE OR REPLACE STREAM raw_process_events (
  ts BIGINT,
  `time` STRING,
  metadata STRUCT<
    node STRING,
    `namespace` STRING,
    owner_kind STRING,
    owner_name STRING,
    pod STRING,
    pod_uid STRING,
    container STRING,
    container_id STRING
  >,
  payload STRUCT<
    event STRUCT<
      event_name STRING,
      login_uid BIGINT,
      ppid BIGINT,
      pid BIGINT,
      tid BIGINT,
      uid BIGINT,
      gid BIGINT,
      start_time BIGINT,
      parent_start_time BIGINT,
      comm STRING,
      ret BIGINT
    >,
    proc STRUCT<
      child_pid BIGINT,
      child_start_time BIGINT
    >
  >
) WITH (
  KAFKA_TOPIC = 'test-process-events',
  VALUE_FORMAT = 'JSON'
);

CREATE OR REPLACE STREAM raw_network_events (
  ts BIGINT,
  `time` STRING,
  metadata STRUCT<
    node STRING,
    `namespace` STRING,
    owner_kind STRING,
    owner_name STRING,
    pod STRING,
    pod_uid STRING,
    container STRING,
    container_id STRING
  >,
  payload STRUCT<
    event STRUCT<
      event_name STRING,
      login_uid BIGINT,
      ppid BIGINT,
      pid BIGINT,
      tid BIGINT,
      uid BIGINT,
      gid BIGINT,
      start_time BIGINT,
      parent_start_time BIGINT,
      comm STRING,
      ret BIGINT
    >,
    net STRUCT<
      sock_id STRING,
      sock_start_time BIGINT,
      address_family INTEGER,
      proto STRING,
      source STRUCT<ip STRING, port INTEGER, endpoint STRING>,
      destination STRUCT<ip STRING, port INTEGER, endpoint STRING>,
      bytes BIGINT
    >
  >
) WITH (
  KAFKA_TOPIC = 'test-network-events',
  VALUE_FORMAT = 'JSON'
);

CREATE OR REPLACE STREAM raw_file_events (
  ts BIGINT,
  `time` STRING,
  metadata STRUCT<
    node STRING,
    `namespace` STRING,
    owner_kind STRING,
    owner_name STRING,
    pod STRING,
    pod_uid STRING,
    container STRING,
    container_id STRING
  >,
  payload STRUCT<
    event STRUCT<
      event_name STRING,
      login_uid BIGINT,
      ppid BIGINT,
      pid BIGINT,
      tid BIGINT,
      uid BIGINT,
      gid BIGINT,
      start_time BIGINT,
      parent_start_time BIGINT,
      comm STRING,
      ret BIGINT
    >,
    file STRUCT<
      path STRING,
      name STRING,
      extension STRING,
      `size` BIGINT,
      inode BIGINT,
      mode INTEGER
    >
  >
) WITH (
  KAFKA_TOPIC = 'test-file-events',
  VALUE_FORMAT = 'JSON'
);

CREATE OR REPLACE STREAM security_proc
WITH (
  KAFKA_TOPIC = 'security_proc',
  VALUE_FORMAT = 'AVRO'
) AS
SELECT
  CONCAT(
    CAST(ts AS STRING), ':',
    COALESCE(metadata->node, ''), ':',
    COALESCE(metadata->pod_uid, ''), ':',
    COALESCE(metadata->container_id, ''), ':',
    COALESCE(payload->event->event_name, ''), ':',
    CAST(COALESCE(payload->event->pid, CAST(-1 AS BIGINT)) AS STRING), ':',
    CAST(COALESCE(payload->event->tid, CAST(-1 AS BIGINT)) AS STRING), ':',
    CAST(COALESCE(payload->event->start_time, CAST(-1 AS BIGINT)) AS STRING)
  ) AS event_key,
  CONCAT('test-process-events', ':', CAST(ROWPARTITION AS STRING), ':', CAST(ROWOFFSET AS STRING)) AS ingest_id,
  'ksql-migration-v1' AS ingest_run_id,
  ts AS event_time,
  1 AS schema_version,
  `time` AS raw_time,
  metadata AS metadata,
  payload AS payload
FROM raw_process_events
WHERE ts IS NOT NULL
  AND metadata IS NOT NULL
  AND payload IS NOT NULL
  AND payload->event IS NOT NULL
  AND payload->proc IS NOT NULL
EMIT CHANGES;

CREATE OR REPLACE STREAM security_net
WITH (
  KAFKA_TOPIC = 'security_net',
  VALUE_FORMAT = 'AVRO'
) AS
SELECT
  CONCAT(
    CAST(ts AS STRING), ':',
    COALESCE(metadata->node, ''), ':',
    COALESCE(metadata->pod_uid, ''), ':',
    COALESCE(metadata->container_id, ''), ':',
    COALESCE(payload->event->event_name, ''), ':',
    CAST(COALESCE(payload->event->pid, CAST(-1 AS BIGINT)) AS STRING), ':',
    CAST(COALESCE(payload->event->tid, CAST(-1 AS BIGINT)) AS STRING), ':',
    CAST(COALESCE(payload->event->start_time, CAST(-1 AS BIGINT)) AS STRING)
  ) AS event_key,
  CONCAT('test-network-events', ':', CAST(ROWPARTITION AS STRING), ':', CAST(ROWOFFSET AS STRING)) AS ingest_id,
  'ksql-migration-v1' AS ingest_run_id,
  ts AS event_time,
  1 AS schema_version,
  `time` AS raw_time,
  metadata AS metadata,
  payload AS payload
FROM raw_network_events
WHERE ts IS NOT NULL
  AND metadata IS NOT NULL
  AND payload IS NOT NULL
  AND payload->event IS NOT NULL
  AND payload->net IS NOT NULL
EMIT CHANGES;

CREATE OR REPLACE STREAM security_file
WITH (
  KAFKA_TOPIC = 'security_file',
  VALUE_FORMAT = 'AVRO'
) AS
SELECT
  CONCAT(
    CAST(ts AS STRING), ':',
    COALESCE(metadata->node, ''), ':',
    COALESCE(metadata->pod_uid, ''), ':',
    COALESCE(metadata->container_id, ''), ':',
    COALESCE(payload->event->event_name, ''), ':',
    CAST(COALESCE(payload->event->pid, CAST(-1 AS BIGINT)) AS STRING), ':',
    CAST(COALESCE(payload->event->tid, CAST(-1 AS BIGINT)) AS STRING), ':',
    CAST(COALESCE(payload->event->start_time, CAST(-1 AS BIGINT)) AS STRING)
  ) AS event_key,
  CONCAT('test-file-events', ':', CAST(ROWPARTITION AS STRING), ':', CAST(ROWOFFSET AS STRING)) AS ingest_id,
  'ksql-migration-v1' AS ingest_run_id,
  ts AS event_time,
  1 AS schema_version,
  `time` AS raw_time,
  metadata AS metadata,
  payload AS payload
FROM raw_file_events
WHERE ts IS NOT NULL
  AND metadata IS NOT NULL
  AND payload IS NOT NULL
  AND payload->event IS NOT NULL
EMIT CHANGES;

CREATE OR REPLACE STREAM validation_failures_v2 (
  raw_topic STRING,
  reason STRING,
  raw_ts BIGINT,
  raw_time STRING,
  src_partition INTEGER,
  src_offset BIGINT
) WITH (
  KAFKA_TOPIC = 'security_validation_dlq',
  PARTITIONS = 6,
  REPLICAS = 3,
  VALUE_FORMAT = 'JSON'
);

INSERT INTO validation_failures_v2
SELECT
  'test-process-events' AS raw_topic,
  'invalid process payload for canonical conversion' AS reason,
  ts AS raw_ts,
  `time` AS raw_time,
  ROWPARTITION AS src_partition,
  ROWOFFSET AS src_offset
FROM raw_process_events
WHERE ts IS NULL
   OR metadata IS NULL
   OR payload IS NULL
   OR payload->event IS NULL
   OR payload->proc IS NULL
EMIT CHANGES;

INSERT INTO validation_failures_v2
SELECT
  'test-network-events' AS raw_topic,
  'invalid network payload for canonical conversion' AS reason,
  ts AS raw_ts,
  `time` AS raw_time,
  ROWPARTITION AS src_partition,
  ROWOFFSET AS src_offset
FROM raw_network_events
WHERE ts IS NULL
   OR metadata IS NULL
   OR payload IS NULL
   OR payload->event IS NULL
   OR payload->net IS NULL
EMIT CHANGES;

INSERT INTO validation_failures_v2
SELECT
  'test-file-events' AS raw_topic,
  'invalid file payload for canonical conversion' AS reason,
  ts AS raw_ts,
  `time` AS raw_time,
  ROWPARTITION AS src_partition,
  ROWOFFSET AS src_offset
FROM raw_file_events
WHERE ts IS NULL
   OR metadata IS NULL
   OR payload IS NULL
   OR payload->event IS NULL
EMIT CHANGES;
