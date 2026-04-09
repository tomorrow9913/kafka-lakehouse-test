# Iceberg Storage Requirements

## 책임

Iceberg storage는 canonical topic의 이벤트를 고객별로 물리 분리된 MinIO 경로에 장기 저장하는 구조를 정의한다.

## 기능 요구사항

1. customer-aware warehouse root를 가져야 한다.
2. canonical topic 기반으로 저장돼야 한다.
3. 실시간 탐지 경로와 직접 결합되지 않아야 한다.
4. small-batch와 realistic-batch에서의 관찰 차이를 운영적으로 설명할 수 있어야 한다.

## Acceptance 기준

- MinIO 경로 기준 customer-aware root를 설명할 수 있어야 한다.
- small-batch에서 metadata만 먼저 보일 수 있다는 점이 명시돼 있어야 한다.

