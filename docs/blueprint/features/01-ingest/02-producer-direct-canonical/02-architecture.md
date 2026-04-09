# Producer Direct Canonical Architecture

## 구조

```mermaid
flowchart LR
    A["Producer with schema"] --> B["Canonical topics security_*"]
    B --> C["Realtime detection consumers"]
    B --> D["Iceberg sink"]
    B --> E["Other internal consumers"]
    D --> F["MinIO / Iceberg"]
```

## 핵심 원칙

- canonical topic이 내부 truth boundary다.
- detection과 storage는 같은 canonical topic을 다른 consumer group으로 읽는다.
- raw는 optional archive or replay 경로로만 남을 수 있다.

## 운영 경계

- producer가 schema/type correctness를 책임진다.
- downstream consumer는 business semantics를 해석한다.

