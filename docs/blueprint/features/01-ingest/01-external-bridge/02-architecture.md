# External Bridge Architecture

## 구조

```mermaid
flowchart LR
    A["External Kafka"] --> B["External Bridge"]
    B --> C["Local raw topics"]
```

## 경계

- upstream
  - external Kafka cluster
- downstream
  - local raw topics

이 브리지는 raw compatibility layer까지만 책임진다. canonical contract나 business semantics는 downstream 단계가 책임진다.

## 왜 필요한가

- 외부 클러스터를 직접 건드리지 않고 local 환경에서 실데이터를 검증할 수 있다.
- migration, replay, local verification에 유용하다.

## 왜 장기 기본형은 아닌가

- bridge hop이 하나 더 생긴다.
- 실시간 경로의 lag point가 늘어난다.
- producer-direct canonical이 가능하면 이 hop은 필수 경계가 아니다.

