# External Bridge Requirements

## 책임

external bridge는 외부 Kafka의 이벤트를 로컬 raw topics로 복제하는 compatibility and replay component다.

## 기능 요구사항

1. 외부 Kafka를 읽어 local raw topics로 복제할 수 있어야 한다.
2. local cluster에서 실데이터 검증을 가능하게 해야 한다.
3. source offset reset을 통해 replay test를 수행할 수 있어야 한다.
4. raw payload를 canonical semantics로 해석하지 않는다.

## 비목표

- canonical validation
- business validation
- Iceberg 적재
- 실서비스 장기 realtime pipeline의 중심 역할

## MVP 경계

- `scripts/python/kafka_bridge.py` 수준의 외부-to-local replay 유지

## Acceptance 기준

- 외부 입력을 local raw topics에서 재현할 수 있어야 한다.
- bridge가 없어도 producer-direct canonical 구조 설명은 성립해야 한다.

