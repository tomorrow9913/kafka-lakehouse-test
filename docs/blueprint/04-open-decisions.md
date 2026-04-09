# Open Decisions

## 문서 목적

이 문서는 구현 전에 아직 잠가야 하는 전역 정책값과 운영 수치를 표로 모은다. feature별 세부 구현 설명은 포함하지 않는다.

| 항목 | 무엇을 결정해야 하는가 | 왜 중요한가 | 옵션 | 권장안 |
| --- | --- | --- | --- | --- |
| Canonical wire format | canonical topic 직렬화 포맷을 무엇으로 고정할지 | producer, consumer, Connect, Iceberg 호환성에 직접 영향 | Avro, JSON Schema, Protobuf | Avro 또는 JSON Schema 중 하나를 단일 표준으로 고정 |
| Producer validation 범위 | producer가 어디까지 형식 검증을 할지 | publish 실패와 downstream 오류 경계가 달라짐 | serializer-only, schema + enum/range, business 일부 포함 | schema/type/enum 수준까지 producer에서 검증 |
| Business-invalid 처리 | business-invalid 이벤트를 어디로 보낼지 | canonical topic 신뢰도와 운영 흐름에 영향 | consumer-local discard, common rejected topic, findings topic | 공통 rejected or findings topic 정의 |
| Raw archive 유지 여부 | 실서비스에서 raw를 별도 보존할지 | replay, 감사, 비용에 영향 | 미유지, Kafka raw topic 유지, object storage archive | 실시간 경로와 분리된 archive로 유지 검토 |
| Unified schema core fields | non-null core field를 어디까지 강제할지 | 모든 downstream contract의 최소 기반 | 약한 core, 강한 core | `source_type`, `event_time`, `event_name`, `customer_id`, stable asset id`를 필수화 |
| Iceberg flush 기준 | 운영에서 정상이라고 보는 commit/flush 시간과 batch 크기 | 소량 테스트 오판을 방지 | 즉시 flush 기대, batch-window 기준 | realistic batch + commit window 기준 정의 |
| Customer partitioning policy | 고객별 분리를 path only로 할지 table boundary까지 나눌지 | 운영 확장성과 권한 분리에 영향 | prefix only, table-per-customer, db-per-customer | 현재는 customer-aware warehouse root 유지 |
| Transitional bridge 종료 조건 | raw bridge/validator bridge를 언제 제거할지 | target-state 이행 기준이 필요 | 문서만 유지, 병행 운영, 단계 제거 | producer-direct canonical 성공 후 단계적 축소 |

