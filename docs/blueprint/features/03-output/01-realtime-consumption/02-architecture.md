# Realtime Consumption Architecture

## 구조

```mermaid
flowchart LR
    A["Canonical topics security_*"] --> B["Detection consumer group"]
    A --> C["Iceberg sink consumer group"]
    A --> D["Other internal consumer groups"]
```

## 핵심 설명

canonical topic을 공통 boundary로 두면 detection과 storage가 같은 이벤트를 독립 consumer group으로 소비할 수 있다. 이렇게 해야 적재용 lag가 탐지용 lag와 직접 결합되지 않는다.

