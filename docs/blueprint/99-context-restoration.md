# Context Restoration

## 문서 목적

이 문서는 기존 문서와 대화를 현재 blueprint 구조로 재배치할 때 적용한 서비스 전용 메타 컨텍스트를 정리한다. 구현 본문은 반복하지 않고, 복원과 drift 방지에 필요한 정보만 남긴다.

## Canonical Source

현재 blueprint 재배치의 주요 source는 다음 문서들이다.

- `docs/architecture-operating-principles.md`
- `docs/architecture-final.md`
- `docs/decisions-current.md`
- `docs/ADR/0004-producer-direct-canonical-and-external-bridge.md`
- `docs/runbook-reset-to-minio-verify.md`
- 브랜치 작업 중 정리된 운영 판단과 구조 논의

## 재배치 원칙

- 기존 문서의 흐름은 보존하지 않고, current-state와 target-state를 분리하는 방향으로 재배치했다.
- raw bridge와 validator bridge는 현재 구조 설명에는 남기되, 권장 구조의 중심에는 두지 않았다.
- schema, nullable, pydantic, validation 책임, Iceberg flush 특성은 서로 다른 질문에 답하므로 각 feature 문서로 분산했다.

## MVP와 Target-State가 헷갈리기 쉬운 지점

- current-state
  - raw bridge와 validator bridge가 실제 저장소 코드에 존재한다.
- target-state
  - producer-direct canonical이 실서비스 기본형으로 권장된다.

문서를 읽을 때 raw bridge가 존재한다고 해서 그 구조가 장기 권장안이라는 뜻은 아니다.

## Naming History

- raw topic
  - compatibility layer, replay input
- canonical topic
  - `security_*`
- direct bridge
  - raw to canonical validator 역할
- producer-direct canonical
  - bridge 없이 producer가 canonical event를 직접 발행하는 목표 구조

## 다른 서비스와 정렬이 필요한 지점

- canonical contract와 validation 책임 경계는 다른 서비스 blueprint에서도 동일한 용어를 유지해야 한다.
- realtime consumer와 storage consumer가 같은 canonical topic을 공유한다는 원칙은 downstream과 정렬돼야 한다.

## Drift Risk

아래 경계는 문서 drift가 생기기 쉽다.

- canonical wire format 선택과 실제 저장소 코드
- Iceberg path 설명과 실제 connector 설정
- producer-direct canonical 권장안과 transitional bridge 유지 설명
- nullable 전략과 실제 schema 예시

