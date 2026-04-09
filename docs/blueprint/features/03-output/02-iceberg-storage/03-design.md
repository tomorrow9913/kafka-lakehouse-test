# Iceberg Storage Design

## 문서 역할

이 문서는 Iceberg 저장을 검증하거나 운영할 때 필요한 최소 규칙을 고정한다. 주된 목적은 small-batch 관찰값과 realistic-batch 관찰값을 구분하는 것이다.

## 운영 규칙

- small-batch에서는 metadata만 먼저 보일 수 있다.
- realistic batch에서는 parquet data file, snapshot metadata, manifest 계열 파일이 생성되는지 확인한다.
- MinIO object listing 기준으로 metadata와 data file을 구분해서 본다.
- realtime health와 storage health는 अलग개념으로 본다.

## 검증 기준

- weak signal
  - `metadata/v1.metadata.json` 생성
- strong signal
  - `data/*.parquet` 생성
  - snapshot metadata 생성

