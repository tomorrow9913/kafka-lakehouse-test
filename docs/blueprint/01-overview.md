# Overview

## 문서 목적

이 문서는 현재 저장소가 다루는 ingest, canonical contract, realtime consumption, Iceberg storage 고민을 한 장으로 요약한다. 루트 문서는 읽기 안내와 전체 방향을 설명하고, 세부사항은 `features/` 문서로 내려간다.

## 문제 정의

이 저장소의 핵심 문제는 보안 이벤트를 Kafka 기반으로 수집하고, 실시간 탐지와 장기 저장을 동시에 만족시키는 내부 표준 이벤트 경계를 어디에 둘 것인가이다. 특히 아래 긴장이 계속 존재한다.

- 외부 또는 이질적인 입력을 그대로 수용할 것인가
- 실시간 탐지 지연을 줄이기 위해 producer가 직접 canonical 이벤트를 발행하게 할 것인가
- Kubernetes와 on-prem를 하나의 스키마로 통합할 것인가
- Iceberg 저장을 위해 어떤 wire contract를 고정해야 하는가

## 서비스 정의

이 시스템은 보안 이벤트를 `canonical Kafka topics`로 정규화하고, 그 canonical 이벤트를 기준으로 realtime detection, Iceberg storage, 후속 분석을 동시에 가능하게 하는 ingest and event contract engine이다.

## 어떻게 읽어야 하는가

- 전체 방향만 빠르게 보고 싶으면:
  - [02-requirements.md](./02-requirements.md)
  - [03-architecture.md](./03-architecture.md)
- 현재 bridge 기반 구조와 target-state 관계를 보고 싶으면:
  - [features/01-ingest/01-external-bridge/02-architecture.md](./features/01-ingest/01-external-bridge/02-architecture.md)
  - [features/01-ingest/02-producer-direct-canonical/02-architecture.md](./features/01-ingest/02-producer-direct-canonical/02-architecture.md)
- 스키마/nullable/pydantic 고민을 보고 싶으면:
  - [features/02-contract/01-canonical-schema/02-architecture.md](./features/02-contract/01-canonical-schema/02-architecture.md)
  - [features/02-contract/01-canonical-schema/03-design.md](./features/02-contract/01-canonical-schema/03-design.md)
- 검증 책임과 DLQ 분리를 보고 싶으면:
  - [features/02-contract/02-validation-and-error-handling/02-architecture.md](./features/02-contract/02-validation-and-error-handling/02-architecture.md)
- 적재와 실시간 소비의 운영 경계를 보고 싶으면:
  - [features/03-output/01-realtime-consumption/02-architecture.md](./features/03-output/01-realtime-consumption/02-architecture.md)
  - [features/03-output/02-iceberg-storage/02-architecture.md](./features/03-output/02-iceberg-storage/02-architecture.md)

## 현재 구조와 목표 구조

현재 저장소는 transitional shape를 지원한다.

- 외부 Kafka -> raw bridge -> local raw topics
- raw -> direct validator bridge -> canonical topics
- canonical -> realtime consumer / Iceberg sink

장기적으로 권장하는 target-state는 더 단순하다.

- producer -> canonical topics
- canonical -> realtime consumer / Iceberg sink

이때 raw는 선택적 archive 또는 replay 지원 경로로만 남고, 실시간 경로의 필수 단계가 아니다.

## 핵심 요약

- canonical topic은 실시간 탐지와 장기 저장이 공유하는 내부 경계여야 한다.
- 실서비스 기준으로는 producer-direct canonical이 가장 단순하고 실시간성에 유리하다.
- raw bridge와 validator bridge는 현재 전환기와 로컬 검증에는 유효하지만 장기적 실시간 구조의 이상형은 아니다.
- 통합 스키마는 유지하되, 공통 코어 필드는 필수로 두고 환경별 필드는 optional로 두는 것이 맞다.
- 형식 검증은 producer 또는 serializer 쪽이 맡고, business validation은 downstream consumer가 맡을 수 있다.
- Iceberg는 소량 테스트에서 metadata만 먼저 보일 수 있으며, realistic batch에서 parquet flush를 확인해야 한다.

