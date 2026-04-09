# Blueprint Index

## 문서 목적

이 문서는 `docs/blueprint/` 아래 문서군이 각각 어떤 질문에 답하는지 빠르게 안내한다. 루트 문서는 전역 합의와 읽기 순서를 설명하고, 실제 구현 단위에 가까운 세부사항은 `features/` 아래 문서가 담당한다.

## 루트 문서

- [01-overview.md](./01-overview.md)
  - 이 시스템이 왜 필요한지, 현재 구조와 목표 구조를 어떻게 읽어야 하는지 알고 싶을 때 본다.
- [02-requirements.md](./02-requirements.md)
  - 전역 요구사항, canonical 용어, MVP 범위, acceptance 기준을 확인할 때 본다.
- [03-architecture.md](./03-architecture.md)
  - 전체 처리 구조, 레이어 경계, current-state와 target-state 관계를 이해할 때 본다.
- [04-open-decisions.md](./04-open-decisions.md)
  - 아직 잠기지 않은 정책값과 운영 수치를 한 번에 확인할 때 본다.
- [99-context-restoration.md](./99-context-restoration.md)
  - 기존 문서에서 지금 구조로 재배치할 때 어떤 판단을 했는지, 어디에서 drift가 생기기 쉬운지 복원할 때 본다.

## Feature Group

- [features/01-ingest/01-external-bridge/00-index.md](./features/01-ingest/01-external-bridge/00-index.md)
  - 외부 Kafka를 로컬 raw 토픽으로 가져오는 브리지의 책임과 한계를 본다.
- [features/01-ingest/02-producer-direct-canonical/00-index.md](./features/01-ingest/02-producer-direct-canonical/00-index.md)
  - 실서비스 기준으로 권장하는 producer-direct canonical 구조를 본다.
- [features/02-contract/01-canonical-schema/00-index.md](./features/02-contract/01-canonical-schema/00-index.md)
  - 통합 스키마, nullable 전략, wire contract 원칙을 본다.
- [features/02-contract/02-validation-and-error-handling/00-index.md](./features/02-contract/02-validation-and-error-handling/00-index.md)
  - 형식 검증과 비즈니스 검증을 어디서 책임질지, DLQ를 어떻게 다룰지 본다.
- [features/03-output/01-realtime-consumption/00-index.md](./features/03-output/01-realtime-consumption/00-index.md)
  - 적재와 탐지를 어떻게 분리 소비할지, lag를 어떻게 다룰지 본다.
- [features/03-output/02-iceberg-storage/00-index.md](./features/03-output/02-iceberg-storage/00-index.md)
  - 고객별 물리 분리, Iceberg commit/flush, MinIO 경로 관점을 본다.

## 빠른 읽기 분기

- 현재 구조를 한 번에 파악하려면:
  - `01-overview -> 02-requirements -> 03-architecture`
- producer-direct canonical 전환 판단을 하려면:
  - `01-overview -> features/01-ingest/02-producer-direct-canonical -> features/02-contract/01-canonical-schema`
- raw 기반 브리지 구조를 유지해야 하는 이유와 한계를 보려면:
  - `03-architecture -> features/01-ingest/01-external-bridge`
- DLQ와 검증 책임 분리를 보려면:
  - `features/02-contract/02-validation-and-error-handling`
- Iceberg 적재와 실제 flush 특성을 보려면:
  - `features/03-output/02-iceberg-storage`

