# Validation And Error Handling Index

## 이 subfeature가 답하는 질문

- 형식 검증과 business validation은 어디서 책임지는가
- producer와 consumer는 각각 어떤 실패를 다뤄야 하는가
- DLQ를 하나로 볼지 나눠서 볼지 어떻게 정리하는가

## 문서 역할

- [01-requirements.md](./01-requirements.md)
  - validation responsibility와 error handling 목표를 정의한다.
- [02-architecture.md](./02-architecture.md)
  - producer validation, downstream business validation, DLQ 흐름을 설명한다.
- [03-design.md](./03-design.md)
  - failure class와 topic 역할을 구현 직전 규칙으로 고정한다.

