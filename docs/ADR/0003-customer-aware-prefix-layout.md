# ADR-0003: Customer-aware Prefix Layout for Iceberg Bronze

- Date: 2026-03-04
- Status: Accepted
- Deciders: Sentinel Lake team
- Related:
  - [/Users/mqueue/Desktop/project/sentinel-lake/docs/architecture-final.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/architecture-final.md)
  - [/Users/mqueue/Desktop/project/sentinel-lake/docs/decisions-current.md](/Users/mqueue/Desktop/project/sentinel-lake/docs/decisions-current.md)

## Context

향후 고객별 접근권한, 보존정책, 감사 대응을 단순화하려면 물리 경계를 고객 단위로 유지해야 한다.  
동시에 Iceberg의 핵심 장점(메타데이터 기반 partition 관리)을 유지하기 위해 디렉토리 파티셔닝 규칙에 의존하지 않아야 한다.

## Decision

1. 버킷은 단일 버킷 `security-lake`를 유지한다.
2. Iceberg warehouse root는 `iceberg/warehouse/`로 고정한다.
3. 고객별 물리 분리 기준은 prefix로 고정한다.
   - `security-lake/iceberg/warehouse/customer_id=<CID>/`
4. 계층 경로 규칙:
   - `.../customer_id=<CID>/<layer>/`
   - 현재 `layer=bronze`를 우선 적용
5. Canonical topic 3개와 Bronze Iceberg 테이블 3개를 1:1 매핑한다.
   - `security_net` -> `bronze.security_net`
   - `security_proc` -> `bronze.security_proc`
   - `security_file` -> `bronze.security_file`
6. 테이블 location 규칙:
   - `.../customer_id=<CID>/bronze/security_net/`
   - `.../customer_id=<CID>/bronze/security_proc/`
   - `.../customer_id=<CID>/bronze/security_file/`
7. 파티션 관리 원칙:
   - 디렉토리=파티션 규칙 금지
   - Iceberg partition spec로만 관리
8. Bronze 기본 partition spec:
   - `days(event_time)`
9. 단일 writer 원칙:
   - 초기에는 단일 writer 정책 유지
   - 멀티 writer는 충돌/운영 정책 확립 후 허용

## Consequences

1. 고객 prefix 단위 IAM/MinIO 정책 분리가 쉬워진다.
2. 고객별 보존 정책, 감사 대응, 권한 경계 설계가 단순해진다.
3. small file 리스크를 초기 단계에서 억제하기 위해 `days(event_time)`를 기본값으로 운영한다.
4. 고성장 구간에서는 partition spec 확장(`hours(event_time)`, `bucket(node, N)`)을 검토한다.
5. 버킷 분리(P1)는 상위 요구가 생길 때 승격한다.

## Implementation Notes

1. Naming convention:
   - bucket: `security-lake`
   - warehouse root: `iceberg/warehouse/`
   - tenant prefix: `customer_id=<CID>`
   - layer: `bronze|silver|gold`
   - table dir: `security_net|security_proc|security_file`
2. 예시 레이아웃:

```text
security-lake/
  iceberg/
    warehouse/
      customer_id=CUST01/
        bronze/
          security_net/
            data/
            metadata/
          security_proc/
            data/
            metadata/
          security_file/
            data/
            metadata/
```

