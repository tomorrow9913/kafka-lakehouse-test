# Canonical Schema Requirements

## 책임

canonical schema는 internal canonical topic이 downstream에 제공하는 최소 contract를 정의한다.

## 기능 요구사항

1. Kubernetes와 on-prem를 하나의 계약으로 표현할 수 있어야 한다.
2. 공통 코어 필드는 필수로 정의할 수 있어야 한다.
3. 환경별 필드는 optional로 둘 수 있어야 한다.
4. `source_type` 같은 discriminator를 포함해야 한다.
5. schema는 Kafka wire contract와 Connect/Iceberg downstream이 함께 이해할 수 있어야 한다.

## 비목표

- 모든 환경별 세부 필드를 한 수준으로 강제하는 것
- 모든 필드를 nullable로 열어두는 것

## Acceptance 기준

- 통합 스키마를 유지하면서도 공통 필수 필드가 분명해야 한다.
- `pydantic only`가 왜 충분하지 않은지 설명할 수 있어야 한다.

