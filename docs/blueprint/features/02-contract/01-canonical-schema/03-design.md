# Canonical Schema Design

## 문서 역할

이 문서는 canonical schema를 실제 설계할 때 어떤 필드를 필수로 보고, 어떤 필드를 optional로 둘지 구현 직전 관점에서 고정한다.

## 필드 전략

- Required common/core
  - `schema_version`
  - `customer_id`
  - `source_type`
  - `event_time`
  - `event_name`
  - stable asset identity such as `host_id`
- Optional environment-specific
  - Kubernetes context such as namespace, pod, container
  - On-prem context such as hostname, user, process path

## Nullable 전략

- nullable은 지원되지만 남용하지 않는다.
- 코어 필드는 가능하면 non-null을 유지한다.
- optional branch는 environment-specific bundle로 묶는 편이 좋다.

## Pydantic 전략

- `pydantic`
  - internal Python model
- registry-managed schema
  - Kafka wire contract

