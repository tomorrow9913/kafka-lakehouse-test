# Validation And Error Handling Design

## 문서 역할

이 문서는 failure class를 구현 직전 수준으로 나눈다. 목적은 형식 오류와 비즈니스 오류가 섞이지 않게 하는 것이다.

## Failure Class

- Producer schema/type failure
  - serializer 단계 실패
  - publish 전 실패
- Transitional validator failure
  - raw to canonical 변환 실패
  - validation DLQ 대상
- Business-invalid event
  - schema는 valid
  - downstream rule 위반
  - common rejected topic 또는 findings contract 대상
- Sink failure
  - storage layer 문제
  - consumer/sink operational DLQ 대상

