# ADR Directory Guide

이 디렉토리는 Architecture Decision Record를 저장한다.

## File Naming

- 형식: `NNNN-short-kebab-case-title.md`
- 예시: `0001-canonical-schema-registry-lakehouse-baseline.md`

## Required Sections

각 ADR은 아래 순서를 따른다.

1. Header metadata
   - Date
   - Status
   - Deciders
   - Related (optional)
2. Context
3. Decision
4. Consequences
5. Implementation Notes (optional)

## Index

1. [ADR-0001: Canonical + Schema Registry + Storage-only Connect + Lakehouse Baseline](/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0001-canonical-schema-registry-lakehouse-baseline.md)
2. [ADR-0002: Raw JSON Ingest Kept, Canonical Avro Introduced via Validation Layer](/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0002-raw-to-canonical-avro-migration.md)
   - Historical migration-step ADR. Current preferred direction is refined by ADR-0004.
3. [ADR-0003: Customer-aware Prefix Layout for Iceberg Bronze](/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0003-customer-aware-prefix-layout.md)
4. [ADR-0004: Producer-Direct Canonical Preferred, External Canonical Bridge Allowed](/Users/mqueue/Desktop/project/sentinel-lake/docs/ADR/0004-producer-direct-canonical-and-external-bridge.md)

## Current Summary

1. [Current Decisions Summary](/Users/mqueue/Desktop/project/sentinel-lake/docs/decisions-current.md)
