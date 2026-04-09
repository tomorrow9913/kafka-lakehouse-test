# Validation And Error Handling Requirements

## 책임

이 subfeature는 형식 검증과 business validation의 책임 경계를 분리하고, 실패 이벤트를 어떤 channel로 보낼지 정의한다.

## 기능 요구사항

1. 형식 오류와 business-invalid를 구분해야 한다.
2. producer는 schema/type correctness를 책임질 수 있어야 한다.
3. downstream consumer는 business validation을 독립적으로 수행할 수 있어야 한다.
4. failure path는 운영자가 분리해서 볼 수 있어야 한다.

## Acceptance 기준

- producer error와 consumer business rejection이 다른 성격의 실패라는 점이 분명해야 한다.
- canonical topic에 schema-valid but business-invalid가 남을 수 있다는 점이 명시돼 있어야 한다.

