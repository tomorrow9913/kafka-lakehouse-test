# ADR-0001: Canonical + Schema Registry + Storage-only Connect + Lakehouse Baseline

- Date: 2026-03-03
- Status: Superseded by ADR-0002
- Deciders: Sentinel Lake team
- Related:
  - [/Users/mqueue/Desktop/project/sentinel-lake/docs/architecture-final.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/architecture-final.md)

## Context

Sentinel Lake 운영 기준점이 `Raw -> Validated` 이중 스트림, 비계약형 JSON 전송, Connect 책임 경계 불명확성 때문에 흔들릴 위험이 있었다.  
장기 운영을 위해 데이터 계약, 저장 파이프라인 책임, 계층 역할을 단일 기준으로 고정할 필요가 있다.

## Decision

다음 구조를 최종 확정한다.

1. Canonical event stream을 Kafka의 단일 기준점으로 사용한다.
2. Kafka Raw 토픽을 장기 공식 기준으로 유지하지 않는다.
3. Canonical 이벤트는 Schema Registry 계약을 만족하는 schemaful 이벤트만 허용한다.
4. Kafka Connect는 storage-only 책임만 가진다.
5. Connect DLQ는 저장/직렬화/커밋 실패에만 사용한다.
6. 별도 Validated 재발행 토픽은 운영 구조에 포함하지 않는다.
7. Bronze는 형식적 원장(schema-valid ledger), Silver는 의미적 정제 계층으로 분리한다.
8. Canonical 토픽 기본 세트는 다음 3개로 고정한다.
   - `test-process-events`
   - `test-network-events`
   - `test-file-events`
9. 키 정책은 다음 필드를 Canonical 이벤트에 포함하는 것으로 고정한다.
   - `event_key`
   - `_ingest_id`
   - `ingest_run_id`
   - `schema_version` 또는 registry schema id

## Consequences

1. Producer는 Confluent JSON Schema Serializer를 사용해 Schema Registry wire format(Schema ID 포함)으로 발행해야 한다.
2. Connect는 JsonSchemaConverter 기반으로 동작해야 하며, plain JSON(`schemas=false`) 구성은 금지된다.
3. 데이터 품질/비즈니스 규칙 실패 처리는 DLQ가 아니라 Silver/Quarantine에서 수행해야 한다.
4. Bronze 저장 포맷은 Parquet/Iceberg 전략을 따른다.
5. 운영 확장 시 커넥터는 토픽별로 분리 가능하지만, 기준 계약(1~9)은 유지해야 한다.

## Implementation Notes

본 저장소에서는 다음이 반영되었다.

1. Schema Registry 서비스 추가
2. Connect value converter를 JsonSchemaConverter로 전환
3. Canonical 토픽 3개 + `_connect-dlq` 부트스트랩 반영
4. S3 Sink에 storage-failure DLQ 정책 반영

아래는 저장소 외부(Producer 코드베이스 등)에서 이어서 반영해야 한다.

1. Producer JSON Schema Serializer 전환
2. Iceberg Sink 전환 여부 최종 결정 및 구현
