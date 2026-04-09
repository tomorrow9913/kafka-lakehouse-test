# External Bridge Design

## 문서 역할

이 문서는 external bridge를 구현하거나 운영할 때 필요한 최소 규칙을 고정한다. bridge는 compatibility and replay component라는 원칙을 벗어나지 않아야 한다.

## 구현 직전 규칙

- 입력 토픽은 raw topics만 대상으로 한다.
- bridge는 payload 내용을 canonical semantics로 변환하지 않는다.
- replay는 offset reset을 통해 수행한다.
- bridge 성공 기준은 local raw topics로의 복제 완료다.
- bridge failure는 downstream canonical failure와 별도 운영 이벤트로 본다.

## 운영 규칙

- bridge lag는 raw ingest health 지표로 본다.
- bridge가 없어도 producer-direct canonical target-state 설명은 바뀌지 않는다.

