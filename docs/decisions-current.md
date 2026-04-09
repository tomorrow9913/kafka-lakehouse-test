# Sentinel Lake 결정사항 요약 (현재 기준)

문서 기준일: 2026-03-09
본 문서는 현재 저장소에 반영된 최종 결정사항만 요약한다.

## 1) 아키텍처 기준점

1. 프로덕션 권장 수집 형태는 Canonical 직행이다.
   - producer 또는 upstream bridge가 schemaful canonical 이벤트를 직접 발행한다.
2. Canonical 토픽이 공식 기준 데이터이다.
   - `security_proc`
   - `security_net`
   - `security_file`
3. 기존 Raw JSON 토픽은 과도기/재현/리플레이 용도로 유지한다.
   - `test-process-events`
   - `test-network-events`
   - `test-file-events`
4. Raw/Canonical 이중 운영은 과도기 정책이며, 신규 저장/분석 기준은 Canonical이다.
5. Canonical 뒤의 downstream 구조는 ingress 방식과 무관하게 동일하게 유지한다.
   - 현재: `raw -> transform -> canonical`
   - 목표: `producer -> canonical`

## 2) 변환/검증 계층

1. 프로덕션 권장 경로는 Raw 변환 계층이 아니라 Canonical 직행이다.
2. 외부 클러스터 Raw JSON을 검증 후 로컬 Canonical 토픽으로 반영하는 브리지는 허용한다.
   - 기준 스크립트: [/Users/mqueue/Desktop/project/sentinel-lake/scripts/python/security_direct_bridge.py](/Users/mqueue/Desktop/project/sentinel-lake/scripts/python/security_direct_bridge.py)
   - 검증 스크립트: [/Users/mqueue/Desktop/project/sentinel-lake/scripts/verify/canonical-direct-verify.sh](/Users/mqueue/Desktop/project/sentinel-lake/scripts/verify/canonical-direct-verify.sh)
3. Raw -> Canonical 변환용 ksqlDB persistent query는 레거시/과도기 경로로 유지한다.
   - 정의 파일: [/Users/mqueue/Desktop/project/sentinel-lake/ksql/raw-to-canonical.sql](/Users/mqueue/Desktop/project/sentinel-lake/ksql/raw-to-canonical.sql)
   - 적용 스크립트: [/Users/mqueue/Desktop/project/sentinel-lake/scripts/ksql/ksql-apply.sh](/Users/mqueue/Desktop/project/sentinel-lake/scripts/ksql/ksql-apply.sh)
4. 구형 validation 쿼리 정리는 별도 스크립트로 수행한다.
   - [/Users/mqueue/Desktop/project/sentinel-lake/scripts/ksql/ksql-cleanup-legacy.sh](/Users/mqueue/Desktop/project/sentinel-lake/scripts/ksql/ksql-cleanup-legacy.sh)
5. Raw JSON schema 파일은 producer wire contract가 아니라 transformer 입력 검증 기준으로 취급한다.

## 3) 키/식별 정책

1. `event_key`는 결정적(deterministic) 키를 사용한다.
   - 구성: `ts,node,pod_uid,container_id,event_name,pid,tid,start_time`
2. `ingest_id`는 UUID를 사용하지 않는다.
   - 구성: `raw_topic:partition:offset`
3. `ingest_run_id`는 배치/재처리 구분용으로 유지한다.

## 4) DLQ 정책

1. Validation DLQ와 Connect DLQ는 분리한다.
   - `security_validation_dlq`: Raw->Canonical 변환/검증 실패
   - `_connect-dlq`: Connect 저장/직렬화/커밋 실패
2. Validation DLQ 최소 필드:
   - `raw_topic`, `reason`, `raw_ts`, `raw_time`, `src_partition`, `src_offset`

## 5) 스키마/계약 정책

1. 운영에서 Canonical wire format은 한 번에 하나만 사용한다.
2. 현재 1순위 권장안은 Avro + Schema Registry다.
3. 테스트/평가 목적에서는 Canonical JSON Schema serializer를 병행 검증할 수 있다.
4. Canonical 의미 모델은 하나로 유지하고, serializer 선택지만 분리한다.
5. TopicNameStrategy 기준 subject는 토픽별 분리한다.
6. ksql 경로에서 Canonical subject는 ksql이 등록/관리한다.
7. 수동 스키마 등록 스크립트는 기본적으로 Canonical 등록을 skip한다.
   - [/Users/mqueue/Desktop/project/sentinel-lake/scripts/schema/schema-register-avro.sh](/Users/mqueue/Desktop/project/sentinel-lake/scripts/schema/schema-register-avro.sh)

## 6) 저장 계층 정책

1. Kafka Connect는 storage-only 역할만 수행한다.
2. Iceberg Sink Connector 3개를 토픽별로 분리 운영한다.
   - `iceberg-security-proc`
   - `iceberg-security-net`
   - `iceberg-security-file`
3. MinIO(S3 호환) 저장을 위해 s3a endpoint/path-style/credential을 커넥터에 명시한다.
4. Connect 컨테이너에는 Iceberg 의존 JAR를 자동 보강한다.
5. 고객 분리는 버킷 분리가 아니라 prefix 분리(P2)로 구현한다.
   - bucket: `security-lake`
   - warehouse root: `iceberg/warehouse/`
   - tenant prefix: `customer_id=<CID>`
6. Canonical 3개 토픽은 고객 prefix 하위 Bronze 3개 테이블로 매핑한다.
   - `.../customer_id=<CID>/bronze/security_net/`
   - `.../customer_id=<CID>/bronze/security_proc/`
   - `.../customer_id=<CID>/bronze/security_file/`
7. 파티션은 Iceberg partition spec으로만 관리한다.
   - 디렉토리 파티셔닝(`h=...`, `node=...`) 금지
   - Bronze 기본 partition: `days(event_time)`
8. 초기 운영은 단일 writer 원칙을 유지한다.

## 7) 운영 실행 표준

1. Canonical 직행 검증은 아래 스크립트를 우선 기준으로 수행한다.
   - [/Users/mqueue/Desktop/project/sentinel-lake/scripts/verify/canonical-direct-verify.sh](/Users/mqueue/Desktop/project/sentinel-lake/scripts/verify/canonical-direct-verify.sh)
2. Raw 기반 과도기 검증은 e2e 스크립트로 수행한다.
   - [/Users/mqueue/Desktop/project/sentinel-lake/scripts/verify/e2e-verify.sh](/Users/mqueue/Desktop/project/sentinel-lake/scripts/verify/e2e-verify.sh)
3. 상세 수동 절차는 runbook을 기준으로 수행한다.
   - [/Users/mqueue/Desktop/project/sentinel-lake/docs/runbook-reset-to-minio-verify.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/runbook-reset-to-minio-verify.md)

## 8) 관련 기준 문서

1. 아키텍처 최종본:
   - [/Users/mqueue/Desktop/project/sentinel-lake/docs/architecture-final.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/architecture-final.md)
2. ADR:
   - [/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0004-producer-direct-canonical-and-external-bridge.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0004-producer-direct-canonical-and-external-bridge.md)
   - [/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0003-customer-aware-prefix-layout.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0003-customer-aware-prefix-layout.md)

## 9) 2026-03-04 Iceberg/MinIO 운영 이슈 해결 기록

1. 증상:
   - Iceberg Sink task가 `403 Forbidden`으로 실패
   - 로그에서 `https://security-lake.s3.amazonaws.com` 호출 확인
2. 원인:
   - MinIO endpoint 설정이 Iceberg/Hadoop 경로에 확실히 주입되지 않아 AWS 기본 endpoint로 폴백됨
3. 조치:
   - Connect 컨테이너에 Hadoop 설정 주입
   - `HADOOP_CONF_DIR=/opt/iceberg-conf` 설정
   - `core-site.xml`에 `fs.s3a.endpoint=http://minio:9000` 등 S3A 설정 고정
   - 커넥터에 `iceberg.hadoop-conf-dir=/opt/iceberg-conf` 적용
   - `iceberg.tables.auto-create-enabled=true` 활성화
4. 결과:
   - `NoSuchTableException` 해소 후 Iceberg metadata commit 확인
   - MinIO에 metadata + data 파일 생성 확인
   - 예: `security_file/data/*.parquet`, `security_file/metadata/v2.metadata.json`

## 10) UI 경고 해석 기준

1. Kafka UI의 `fallback serde was used` 경고는 디코딩 폴백 경고다.
2. Raw 토픽(`test-*`)에서 발생 시 일반적으로 허용 가능하다.
3. Canonical 토픽(`security_*`)에서 지속 발생 시 선택된 wire format의 Registry/Serde 설정 점검이 필요하다.

## 11) Preview 불가 파일 관련 기준

1. MinIO/Kafka UI에서 `Preview unavailable`은 파일 타입 미지원인 경우가 많다.
2. Preview 불가와 저장 실패는 동일하지 않다.
3. 저장 확인은 객체 존재 기준으로 판단한다:
   - `metadata/*.json`, `metadata/*.avro`, `data/*.parquet`
