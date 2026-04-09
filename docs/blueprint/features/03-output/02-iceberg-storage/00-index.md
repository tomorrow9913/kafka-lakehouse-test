# Iceberg Storage Index

## 이 subfeature가 답하는 질문

- 고객별 물리 분리는 어떻게 되는가
- 왜 exact custom path 대신 Iceberg table root 중심으로 생각해야 하는가
- 왜 소량 테스트에서는 parquet가 바로 안 보일 수 있는가

## 문서 역할

- [01-requirements.md](./01-requirements.md)
  - Iceberg storage가 만족해야 하는 최소 요구를 정의한다.
- [02-architecture.md](./02-architecture.md)
  - canonical topic에서 MinIO/Iceberg로 이어지는 구조와 customer-aware path를 설명한다.
- [03-design.md](./03-design.md)
  - 경로, flush 해석, 검증 기준을 구현 직전 수준으로 고정한다.

