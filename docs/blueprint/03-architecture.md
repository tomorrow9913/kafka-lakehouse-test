# Architecture

## 문서 목적

이 문서는 현재 저장소가 지원하는 구조와 장기적으로 권장하는 구조를 함께 보여준다. current-state와 target-state의 관계를 분리해서 설명하고, feature별 세부 구조는 `features/`로 연결한다.

## 전역 아키텍처 원칙

1. canonical topic은 내부 공통 경계다.
2. 실시간 탐지와 적재는 같은 canonical topic을 서로 다른 consumer group으로 읽는다.
3. raw는 필수 내부 경계가 아니라 compatibility layer가 될 수 있다.
4. producer-direct canonical이 실서비스 기본형이다.
5. bridge는 전환기/검증용으로는 유효하지만, 실시간 경로의 기본형은 아니다.

## 전체 시스템 구조

```mermaid
flowchart LR
    A["External Kafka or Source Producers"] --> B["Raw Bridge or Producer-Direct Canonical"]
    B --> C["Local Raw Topics (optional)"]
    C --> D["Validator / Canonicalizer (transitional only)"]
    B --> E["Canonical Topics security_*"]
    D --> E
    E --> F["Realtime Detection Consumers"]
    E --> G["Iceberg Sink"]
    E --> H["Other Internal Consumers"]
    G --> I["MinIO / Iceberg"]
```

## 현재 구조와 목표 구조 관계

### 현재 구조

```mermaid
flowchart LR
    A["External Kafka"] --> B["scripts/python/kafka_bridge.py"]
    B --> C["Local raw topics"]
    C --> D["scripts/python/security_direct_bridge.py"]
    D --> E["Canonical topics security_*"]
    D --> F["validation DLQ"]
    E --> G["Iceberg sink"]
    E --> H["Realtime consumers"]
```

### 목표 구조

```mermaid
flowchart LR
    A["Producer with schema"] --> B["Canonical topics security_*"]
    B --> C["Iceberg sink"]
    B --> D["Realtime consumers"]
    B --> E["Other internal consumers"]
```

Bridge 기반 current-state는 producer-direct canonical target-state로 가기 위한 compatibility and migration path로 본다.

## Feature와 레이어 대응

- Ingest layer
  - external bridge
  - producer-direct canonical
- Contract layer
  - canonical schema
  - validation and error handling
- Output layer
  - realtime consumption
  - Iceberg storage

## 저장소 역할/처리 흐름

- raw topics
  - optional compatibility or replay input
- canonical topics
  - 내부 표준 event bus
- validation DLQ
  - 형식 또는 normalization 실패
- business-invalid handling
  - downstream consumer 관점의 rejected or findings topic
- Iceberg storage
  - canonical topic의 고객별 장기 보존

## 운영 경계

- producer team
  - schemaful publishing, serialization correctness
- ingest team or platform layer
  - raw bridge 유지 여부, canonical contract 운영
- storage layer
  - Iceberg connector와 MinIO 운영
- detection layer
  - business validation, alerting, downstream semantics

## 읽기 안내

- ingest 구조 상세
  - [features/01-ingest/01-external-bridge/02-architecture.md](./features/01-ingest/01-external-bridge/02-architecture.md)
  - [features/01-ingest/02-producer-direct-canonical/02-architecture.md](./features/01-ingest/02-producer-direct-canonical/02-architecture.md)
- contract 상세
  - [features/02-contract/01-canonical-schema/02-architecture.md](./features/02-contract/01-canonical-schema/02-architecture.md)
  - [features/02-contract/02-validation-and-error-handling/02-architecture.md](./features/02-contract/02-validation-and-error-handling/02-architecture.md)
- output 상세
  - [features/03-output/01-realtime-consumption/02-architecture.md](./features/03-output/01-realtime-consumption/02-architecture.md)
  - [features/03-output/02-iceberg-storage/02-architecture.md](./features/03-output/02-iceberg-storage/02-architecture.md)

