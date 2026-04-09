# Realtime Consumption Design

## 문서 역할

이 문서는 realtime consumer 구조를 운영할 때 필요한 최소 규칙을 고정한다.

## 운영 규칙

- detection lag와 storage lag는 별도 지표로 본다.
- canonical topic은 internal event bus다.
- downstream business consumer는 canonical topic을 직접 읽되, own consumer group을 사용한다.
- raw topic은 realtime business consumer의 주 입력이 아니다.

