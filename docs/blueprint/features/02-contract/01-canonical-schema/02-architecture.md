# Canonical Schema Architecture

## 구조 원칙

```mermaid
flowchart TD
    A["Unified Canonical Schema"] --> B["Required common/core fields"]
    A --> C["Optional Kubernetes-specific fields"]
    A --> D["Optional On-prem-specific fields"]
```

## 핵심 설명

문제는 통합 스키마 자체가 아니라, 코어 필드까지 전부 nullable이 되는 통합 스키마다. 통합은 유지하되 계약의 중심은 common/core fields에 둔다.

## Pydantic 위치

`pydantic`은 Python 내부 도메인 모델로는 유효하다. 하지만 Kafka wire contract 자체를 대체하지는 못한다. Kafka Connect, Iceberg, 비-Python consumer와 공유하려면 registry-managed schema가 필요하다.

