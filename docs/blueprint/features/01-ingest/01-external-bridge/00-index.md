# External Bridge Index

## 이 subfeature가 답하는 질문

- 외부 Kafka를 로컬 raw 토픽으로 가져오는 브리지는 왜 필요한가
- 이 브리지는 어디까지 책임지고 어디서 멈춰야 하는가
- 왜 이것이 장기적인 실서비스 기본형은 아닌가

## 문서 역할

- [01-requirements.md](./01-requirements.md)
  - external bridge의 책임과 MVP 경계를 정의한다.
- [02-architecture.md](./02-architecture.md)
  - 외부 Kafka에서 local raw topics로 이어지는 구조와 운영 경계를 설명한다.
- [03-design.md](./03-design.md)
  - 토픽 범위, offset reset, replay 원칙 같은 구현 직전 규칙을 고정한다.

