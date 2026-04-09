# Iceberg Storage Architecture

## 구조

```mermaid
flowchart LR
    A["Canonical topics security_*"] --> B["Iceberg Sink"]
    B --> C["MinIO / Iceberg"]
```

## 고객별 물리 분리

customer-aware storage root는 다음 형태를 기준으로 본다.

- `security-lake/bronze/customer_id=<CID>/bronze/security_proc/...`
- `security-lake/bronze/customer_id=<CID>/bronze/security_net/...`
- `security-lake/bronze/customer_id=<CID>/bronze/security_file/...`

## 핵심 설명

Iceberg는 사용자가 완전히 자유로운 object key를 설계하는 저장 방식이 아니라 table root와 metadata를 중심으로 관리하는 저장 방식이다. 따라서 exact custom path보다 table root, partitioning, commit behavior를 중심으로 봐야 한다.

