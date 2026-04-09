# Producer Direct Canonical Requirements

## 책임

producer-direct canonical은 producer가 schemaful canonical event를 직접 발행하는 구조를 정의한다.

## 기능 요구사항

1. producer는 canonical schema를 적용해 직접 발행할 수 있어야 한다.
2. canonical topic은 realtime detection과 Iceberg sink가 공유하는 표준 경계여야 한다.
3. 중간 raw validation hop 없이도 구조가 성립해야 한다.
4. 형식 검증 실패는 producer 쪽에서 즉시 감지 가능해야 한다.

## 기대 효과

- 지연 최소화
- hop 감소
- canonical contract 일원화
- 적재와 탐지의 기준 데이터 통일

## Acceptance 기준

- `producer -> canonical -> sink/detection` 구조를 independently 설명할 수 있어야 한다.
- raw bridge와 validator bridge 없이도 핵심 흐름이 성립해야 한다.

