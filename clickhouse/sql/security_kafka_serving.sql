CREATE DATABASE IF NOT EXISTS security;

DROP VIEW IF EXISTS security.net_watermark;
DROP VIEW IF EXISTS security.proc_watermark;
DROP VIEW IF EXISTS security.file_watermark;

DROP TABLE IF EXISTS security.mv_security_net;
DROP TABLE IF EXISTS security.mv_security_proc;
DROP TABLE IF EXISTS security.mv_security_file;

DROP TABLE IF EXISTS security.kafka_security_net;
DROP TABLE IF EXISTS security.kafka_security_proc;
DROP TABLE IF EXISTS security.kafka_security_file;

CREATE TABLE IF NOT EXISTS security.security_net_events
(
  event_time DateTime64(3, 'UTC'),
  event_key String,
  ingest_id String,
  ingest_run_id String,
  schema_version UInt32,
  node String,
  namespace String,
  pod_uid String,
  container_id String,
  event_name String,
  pid Int64,
  tid Int64,
  src_ip String,
  src_port UInt16,
  dst_ip String,
  dst_port UInt16,
  bytes Int64,
  raw String
)
ENGINE = MergeTree
PARTITION BY toDate(event_time)
ORDER BY (toDate(event_time), event_name, src_ip, dst_ip, event_key)
TTL event_time + INTERVAL 7 DAY
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS security.security_proc_events
(
  event_time DateTime64(3, 'UTC'),
  event_key String,
  ingest_id String,
  ingest_run_id String,
  schema_version UInt32,
  node String,
  namespace String,
  pod_uid String,
  container_id String,
  event_name String,
  pid Int64,
  tid Int64,
  uid Int64,
  gid Int64,
  ppid Int64,
  child_pid Int64,
  raw String
)
ENGINE = MergeTree
PARTITION BY toDate(event_time)
ORDER BY (toDate(event_time), event_name, pid, event_key)
TTL event_time + INTERVAL 7 DAY;

CREATE TABLE IF NOT EXISTS security.security_file_events
(
  event_time DateTime64(3, 'UTC'),
  event_key String,
  ingest_id String,
  ingest_run_id String,
  schema_version UInt32,
  node String,
  namespace String,
  pod_uid String,
  container_id String,
  event_name String,
  pid Int64,
  tid Int64,
  path String,
  name String,
  extension String,
  size Int64,
  inode Int64,
  raw String
)
ENGINE = MergeTree
PARTITION BY toDate(event_time)
ORDER BY (toDate(event_time), event_name, extension, event_key)
TTL event_time + INTERVAL 7 DAY;

CREATE TABLE IF NOT EXISTS security.kafka_security_net
(
  `EVENT_KEY` Nullable(String),
  `INGEST_ID` Nullable(String),
  `INGEST_RUN_ID` Nullable(String),
  `EVENT_TIME` Nullable(Int64),
  `SCHEMA_VERSION` Nullable(Int32),
  `RAW_TIME` Nullable(String),
  `METADATA` Tuple(
    `NODE` Nullable(String),
    `namespace` Nullable(String),
    `OWNER_KIND` Nullable(String),
    `OWNER_NAME` Nullable(String),
    `POD` Nullable(String),
    `POD_UID` Nullable(String),
    `CONTAINER` Nullable(String),
    `CONTAINER_ID` Nullable(String)
  ),
  `PAYLOAD` Tuple(
    `EVENT` Tuple(
      `EVENT_NAME` Nullable(String),
      `LOGIN_UID` Nullable(Int64),
      `PPID` Nullable(Int64),
      `PID` Nullable(Int64),
      `TID` Nullable(Int64),
      `UID` Nullable(Int64),
      `GID` Nullable(Int64),
      `START_TIME` Nullable(Int64),
      `PARENT_START_TIME` Nullable(Int64),
      `COMM` Nullable(String),
      `RET` Nullable(Int64)
    ),
    `NET` Tuple(
      `SOCK_ID` Nullable(String),
      `SOCK_START_TIME` Nullable(Int64),
      `ADDRESS_FAMILY` Nullable(Int32),
      `PROTO` Nullable(String),
      `SOURCE` Tuple(`IP` Nullable(String), `PORT` Nullable(Int32), `ENDPOINT` Nullable(String)),
      `DESTINATION` Tuple(`IP` Nullable(String), `PORT` Nullable(Int32), `ENDPOINT` Nullable(String)),
      `BYTES` Nullable(Int64)
    )
  )
)
ENGINE = Kafka
SETTINGS
  kafka_broker_list = 'kafka-1:9092,kafka-2:9092,kafka-3:9092',
  kafka_topic_list = 'security_net',
  kafka_group_name = 'ch_security_net',
  kafka_format = 'AvroConfluent',
  kafka_num_consumers = 4,
  kafka_thread_per_consumer = 1,
  format_avro_schema_registry_url = 'http://schema-registry:8081';

CREATE TABLE IF NOT EXISTS security.kafka_security_proc
(
  `EVENT_KEY` Nullable(String),
  `INGEST_ID` Nullable(String),
  `INGEST_RUN_ID` Nullable(String),
  `EVENT_TIME` Nullable(Int64),
  `SCHEMA_VERSION` Nullable(Int32),
  `RAW_TIME` Nullable(String),
  `METADATA` Tuple(
    `NODE` Nullable(String),
    `namespace` Nullable(String),
    `OWNER_KIND` Nullable(String),
    `OWNER_NAME` Nullable(String),
    `POD` Nullable(String),
    `POD_UID` Nullable(String),
    `CONTAINER` Nullable(String),
    `CONTAINER_ID` Nullable(String)
  ),
  `PAYLOAD` Tuple(
    `EVENT` Tuple(
      `EVENT_NAME` Nullable(String),
      `LOGIN_UID` Nullable(Int64),
      `PPID` Nullable(Int64),
      `PID` Nullable(Int64),
      `TID` Nullable(Int64),
      `UID` Nullable(Int64),
      `GID` Nullable(Int64),
      `START_TIME` Nullable(Int64),
      `PARENT_START_TIME` Nullable(Int64),
      `COMM` Nullable(String),
      `RET` Nullable(Int64)
    ),
    `PROC` Tuple(
      `CHILD_PID` Nullable(Int64),
      `CHILD_START_TIME` Nullable(Int64)
    )
  )
)
ENGINE = Kafka
SETTINGS
  kafka_broker_list = 'kafka-1:9092,kafka-2:9092,kafka-3:9092',
  kafka_topic_list = 'security_proc',
  kafka_group_name = 'ch_security_proc',
  kafka_format = 'AvroConfluent',
  kafka_num_consumers = 4,
  kafka_thread_per_consumer = 1,
  format_avro_schema_registry_url = 'http://schema-registry:8081';

CREATE TABLE IF NOT EXISTS security.kafka_security_file
(
  `EVENT_KEY` Nullable(String),
  `INGEST_ID` Nullable(String),
  `INGEST_RUN_ID` Nullable(String),
  `EVENT_TIME` Nullable(Int64),
  `SCHEMA_VERSION` Nullable(Int32),
  `RAW_TIME` Nullable(String),
  `METADATA` Tuple(
    `NODE` Nullable(String),
    `namespace` Nullable(String),
    `OWNER_KIND` Nullable(String),
    `OWNER_NAME` Nullable(String),
    `POD` Nullable(String),
    `POD_UID` Nullable(String),
    `CONTAINER` Nullable(String),
    `CONTAINER_ID` Nullable(String)
  ),
  `PAYLOAD` Tuple(
    `EVENT` Tuple(
      `EVENT_NAME` Nullable(String),
      `LOGIN_UID` Nullable(Int64),
      `PPID` Nullable(Int64),
      `PID` Nullable(Int64),
      `TID` Nullable(Int64),
      `UID` Nullable(Int64),
      `GID` Nullable(Int64),
      `START_TIME` Nullable(Int64),
      `PARENT_START_TIME` Nullable(Int64),
      `COMM` Nullable(String),
      `RET` Nullable(Int64)
    ),
    `FILE` Tuple(
      `PATH` Nullable(String),
      `NAME` Nullable(String),
      `EXTENSION` Nullable(String),
      `size` Nullable(Int64),
      `INODE` Nullable(Int64),
      `MODE` Nullable(Int32)
    )
  )
)
ENGINE = Kafka
SETTINGS
  kafka_broker_list = 'kafka-1:9092,kafka-2:9092,kafka-3:9092',
  kafka_topic_list = 'security_file',
  kafka_group_name = 'ch_security_file',
  kafka_format = 'AvroConfluent',
  kafka_num_consumers = 4,
  kafka_thread_per_consumer = 1,
  format_avro_schema_registry_url = 'http://schema-registry:8081';

CREATE MATERIALIZED VIEW IF NOT EXISTS security.mv_security_net
TO security.security_net_events
AS
SELECT
  coalesce(parseDateTime64BestEffortOrNull(RAW_TIME), toDateTime64(ifNull(EVENT_TIME, 0) / 1000000000., 3, 'UTC'), now64(3)) AS event_time,
  ifNull(EVENT_KEY, '') AS event_key,
  ifNull(INGEST_ID, '') AS ingest_id,
  ifNull(INGEST_RUN_ID, '') AS ingest_run_id,
  toUInt32(ifNull(SCHEMA_VERSION, 0)) AS schema_version,
  ifNull(tupleElement(METADATA, 'NODE'), '') AS node,
  ifNull(tupleElement(METADATA, 'namespace'), '') AS namespace,
  ifNull(tupleElement(METADATA, 'POD_UID'), '') AS pod_uid,
  ifNull(tupleElement(METADATA, 'CONTAINER_ID'), '') AS container_id,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'EVENT_NAME'), '') AS event_name,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'PID'), 0) AS pid,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'TID'), 0) AS tid,
  ifNull(tupleElement(tupleElement(tupleElement(PAYLOAD, 'NET'), 'SOURCE'), 'IP'), '') AS src_ip,
  toUInt16(ifNull(tupleElement(tupleElement(tupleElement(PAYLOAD, 'NET'), 'SOURCE'), 'PORT'), 0)) AS src_port,
  ifNull(tupleElement(tupleElement(tupleElement(PAYLOAD, 'NET'), 'DESTINATION'), 'IP'), '') AS dst_ip,
  toUInt16(ifNull(tupleElement(tupleElement(tupleElement(PAYLOAD, 'NET'), 'DESTINATION'), 'PORT'), 0)) AS dst_port,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'NET'), 'BYTES'), 0) AS bytes,
  '' AS raw
FROM security.kafka_security_net;

CREATE MATERIALIZED VIEW IF NOT EXISTS security.mv_security_proc
TO security.security_proc_events
AS
SELECT
  coalesce(parseDateTime64BestEffortOrNull(RAW_TIME), toDateTime64(ifNull(EVENT_TIME, 0) / 1000000000., 3, 'UTC'), now64(3)) AS event_time,
  ifNull(EVENT_KEY, '') AS event_key,
  ifNull(INGEST_ID, '') AS ingest_id,
  ifNull(INGEST_RUN_ID, '') AS ingest_run_id,
  toUInt32(ifNull(SCHEMA_VERSION, 0)) AS schema_version,
  ifNull(tupleElement(METADATA, 'NODE'), '') AS node,
  ifNull(tupleElement(METADATA, 'namespace'), '') AS namespace,
  ifNull(tupleElement(METADATA, 'POD_UID'), '') AS pod_uid,
  ifNull(tupleElement(METADATA, 'CONTAINER_ID'), '') AS container_id,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'EVENT_NAME'), '') AS event_name,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'PID'), 0) AS pid,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'TID'), 0) AS tid,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'UID'), 0) AS uid,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'GID'), 0) AS gid,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'PPID'), 0) AS ppid,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'PROC'), 'CHILD_PID'), 0) AS child_pid,
  '' AS raw
FROM security.kafka_security_proc;

CREATE MATERIALIZED VIEW IF NOT EXISTS security.mv_security_file
TO security.security_file_events
AS
SELECT
  coalesce(parseDateTime64BestEffortOrNull(RAW_TIME), toDateTime64(ifNull(EVENT_TIME, 0) / 1000000000., 3, 'UTC'), now64(3)) AS event_time,
  ifNull(EVENT_KEY, '') AS event_key,
  ifNull(INGEST_ID, '') AS ingest_id,
  ifNull(INGEST_RUN_ID, '') AS ingest_run_id,
  toUInt32(ifNull(SCHEMA_VERSION, 0)) AS schema_version,
  ifNull(tupleElement(METADATA, 'NODE'), '') AS node,
  ifNull(tupleElement(METADATA, 'namespace'), '') AS namespace,
  ifNull(tupleElement(METADATA, 'POD_UID'), '') AS pod_uid,
  ifNull(tupleElement(METADATA, 'CONTAINER_ID'), '') AS container_id,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'EVENT_NAME'), '') AS event_name,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'PID'), 0) AS pid,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'EVENT'), 'TID'), 0) AS tid,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'FILE'), 'PATH'), '') AS path,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'FILE'), 'NAME'), '') AS name,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'FILE'), 'EXTENSION'), '') AS extension,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'FILE'), 'size'), 0) AS size,
  ifNull(tupleElement(tupleElement(PAYLOAD, 'FILE'), 'INODE'), 0) AS inode,
  '' AS raw
FROM security.kafka_security_file;

CREATE VIEW IF NOT EXISTS security.net_watermark AS
SELECT
  max(event_time) AS max_event_time,
  now64(3) AS now_time,
  dateDiff('second', max(event_time), now64(3)) AS lag_seconds
FROM security.security_net_events;

CREATE VIEW IF NOT EXISTS security.proc_watermark AS
SELECT
  max(event_time) AS max_event_time,
  now64(3) AS now_time,
  dateDiff('second', max(event_time), now64(3)) AS lag_seconds
FROM security.security_proc_events;

CREATE VIEW IF NOT EXISTS security.file_watermark AS
SELECT
  max(event_time) AS max_event_time,
  now64(3) AS now_time,
  dateDiff('second', max(event_time), now64(3)) AS lag_seconds
FROM security.security_file_events;
