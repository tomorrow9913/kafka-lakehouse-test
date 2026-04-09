# Canonical Schema Index

## 이 subfeature가 답하는 질문

- Kubernetes와 on-prem를 하나의 스키마로 통합할 수 있는가
- nullable이 많아질 때 무엇이 문제인가
- pydantic은 어디까지 유효한가

## 문서 역할

- [01-requirements.md](./01-requirements.md)
  - canonical schema가 만족해야 할 목표를 정의한다.
- [02-architecture.md](./02-architecture.md)
  - unified schema, core fields, optional fields, wire contract 관계를 설명한다.
- [03-design.md](./03-design.md)
  - 필수/선택 필드 전략, discriminator, pydantic 위치를 구현 직전 수준으로 고정한다.

