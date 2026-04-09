# Validation And Error Handling Architecture

## 구조

```mermaid
flowchart LR
    A["Producer"] --> B["Schema/type validation"]
    B -->|valid| C["Canonical topic"]
    B -->|invalid| D["Producer-side error or DLQ"]
    C --> E["Business consumer"]
    E -->|accepted| F["Findings / normal processing"]
    E -->|business-invalid| G["Business rejected topic or DLQ"]
```

## 핵심 설명

- schema/type validation은 producer 또는 serializer에서 처리할 수 있다.
- business validation은 downstream consumer에서 처리할 수 있다.
- 이 모델에서는 canonical topic에 business-invalid 이벤트가 잠시 존재할 수 있다.

## 운영상 주의점

- rejected 처리를 consumer마다 다르게 두면 운영이 분산된다.
- 가능하면 공통 rejected topic 또는 findings contract를 정의하는 편이 낫다.

