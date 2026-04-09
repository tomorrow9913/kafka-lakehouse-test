# Requirements

## 문서 목적

이 문서는 이 저장소의 ingest and contract design이 전역적으로 만족해야 하는 요구사항을 정리한다. 루트에서는 공통 원칙만 다루고, subfeature별 세부 규칙은 `features/` 아래에서 고정한다.

## 문제 정의

보안 이벤트 파이프라인은 아래 요구를 동시에 만족해야 한다.

- 외부 또는 이질적 입력을 받아들일 수 있어야 한다.
- 실시간 탐지 경로의 lag를 과도하게 늘리지 않아야 한다.
- 저장 경로는 Iceberg/MinIO 기준으로 고객별 물리 분리를 가져야 한다.
- Kubernetes와 on-prem를 동시에 표현할 수 있어야 한다.
- 사람이 읽는 문서와 에이전트가 바로 작업에 쓰는 문서가 분리되어야 한다.

## 서비스 정의

이 시스템은 raw compatibility layer를 필요 시 제공하되, canonical event contract를 중심으로 realtime consumption과 Iceberg storage를 일관되게 연결하는 설계 기준을 제공한다.

## Canonical 용어

- raw topic
  - 외부 입력을 그대로 또는 최소 가공으로 담는 호환 계층
- canonical topic
  - 내부 공통 contract가 고정된 `security_*` 토픽
- producer-direct canonical
  - producer가 schemaful canonical 메시지를 직접 발행하는 구조
- transitional bridge
  - raw bridge + validator bridge를 통해 canonical로 이동하는 현재/전환기 구조
- business validation
  - 형식은 맞지만 도메인 규칙을 위반하는지 판정하는 검증

## 전역 요구사항

1. canonical topic은 realtime detection과 Iceberg sink가 함께 읽는 내부 표준 경계여야 한다.
2. 실시간 경로는 가능한 한 재발행 hop 수를 줄여야 한다.
3. 통합 스키마는 유지하되, 모든 필드를 nullable로 열어두지 않는다.
4. 공통 코어 필드는 non-null contract를 우선한다.
5. 환경별 세부 필드는 optional로 둘 수 있어야 한다.
6. raw 경로는 실서비스 필수 의존성이 아니라 compatibility or archive 경로로 다루는 것을 우선한다.
7. 적재용 consumer와 비즈니스 consumer는 별도 consumer group으로 독립 운영 가능해야 한다.
8. 고객별 물리 분리는 MinIO path 기준으로 명확해야 한다.

## Feature별 최소 보장

- External bridge
  - 외부 Kafka를 local raw topics로 복제할 수 있어야 한다.
- Producer-direct canonical
  - producer가 canonical schema를 적용해 직접 발행할 수 있어야 한다.
- Canonical schema
  - Kubernetes와 on-prem를 하나의 계약으로 표현할 수 있어야 한다.
- Validation and error handling
  - 형식 검증 실패와 business validation 실패를 구분할 수 있어야 한다.
- Realtime consumption
  - 저장과 탐지가 서로의 lag에 직접 종속되지 않아야 한다.
- Iceberg storage
  - canonical topic을 고객별 경로로 적재할 수 있어야 한다.

## 입력/출력 경계

- 입력 경계
  - external Kafka
  - local raw topics
  - producer-direct canonical events
- 출력 경계
  - canonical topics
  - validation or business error topics
  - MinIO/Iceberg table storage
  - downstream detection and analytics consumers

## MVP 범위

- current transitional bridge 구조를 설명하고 유지할 수 있어야 한다.
- producer-direct canonical target-state를 설계 수준으로 고정해야 한다.
- canonical schema 통합 원칙을 고정해야 한다.
- validation responsibility와 DLQ 경계를 고정해야 한다.
- Iceberg customer-aware path와 small-batch flush 관찰 결과를 반영해야 한다.

## Acceptance 기준

- 루트 문서만 읽고도 current-state와 target-state를 구분할 수 있어야 한다.
- 특정 feature 문서만 읽고도 그 책임 경계와 계약을 이해할 수 있어야 한다.
- producer-direct canonical이 왜 권장되는지, raw bridge가 왜 transitional인지 설명할 수 있어야 한다.
- unified schema와 nullable 전략이 분명히 정리되어 있어야 한다.
- realtime consumption과 Iceberg storage가 같은 canonical boundary를 공유한다는 점이 분명해야 한다.

## 읽기 안내

- current-state vs target-state는 [03-architecture.md](./03-architecture.md)
- schema 전략은 [features/02-contract/01-canonical-schema/00-index.md](./features/02-contract/01-canonical-schema/00-index.md)
- validation 전략은 [features/02-contract/02-validation-and-error-handling/00-index.md](./features/02-contract/02-validation-and-error-handling/00-index.md)

