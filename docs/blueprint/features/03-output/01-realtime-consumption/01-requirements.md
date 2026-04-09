# Realtime Consumption Requirements

## 책임

realtime consumption은 저장과 탐지가 같은 canonical topic을 공유하되, 서로의 처리가 직접적인 병목이 되지 않도록 하는 구조를 정의한다.

## 기능 요구사항

1. detection과 storage는 같은 canonical topic을 읽을 수 있어야 한다.
2. detection과 storage는 별도 consumer group으로 독립 운영 가능해야 한다.
3. lag는 consumer group 단위로 해석할 수 있어야 한다.
4. 저장 lag가 탐지 지연을 강제하지 않아야 한다.

## Acceptance 기준

- `지난주 데이터가 오늘 알림` 같은 현상을 왜 줄일 수 있는지 설명할 수 있어야 한다.

