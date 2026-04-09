# Producer Direct Canonical Design

## 문서 역할

이 문서는 producer-direct canonical 구조를 실제 운영 기본형으로 채택할 때의 구현 직전 합의를 정리한다. producer는 실시간성 확보를 위해 canonical event 발행을 직접 담당한다.

## 구현 직전 규칙

- canonical topics는 `security_*`로 본다.
- producer는 canonical schema와 serializer를 적용해 발행한다.
- serializer 통과 실패는 publish 실패로 간주한다.
- realtime detection과 storage는 canonical topic을 별도 consumer group으로 읽는다.
- raw archive는 선택사항이며, 실시간 경로의 필수 단계가 아니다.

