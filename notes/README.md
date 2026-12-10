# 개념 노트

『카프카 핵심 가이드』 2판 목차를 따라 Kafka 4.x 기준으로 정리한 주제별 노트예요. 회차별 기록(`sessions/`)에서 개념만 뽑아 장별로 묶었어요.

| 장 | 노트 | 학습일 |
|---|---|---|
| 1 | [카프카 기본](kafka/01-kafka-basics.md) | D1 |
| 2 | [브로커·토픽·KRaft](kafka/02-broker-topic-kraft.md) | D2 |
| 3 | [프로듀서](kafka/03-producer.md) | D3~D5 |
| 4 | [컨슈머](kafka/04-consumer.md) | D6~D7 |
| 5 | [AdminClient](kafka/05-admin-client.md) | D8 |
| 6 | [내부 메커니즘](kafka/06-internals.md) | D9~D10 |
| 7 | [신뢰성](kafka/07-reliability.md) | D11~D12 |
| 8 | [정확히 한 번](kafka/08-exactly-once.md) | D13~D14 |
| 9 | [Kafka Connect](kafka/09-connect.md) | D15~D16 |
| 10 | [MirrorMaker 2](kafka/10-mirroring.md) | D17 |
| 11 | [보안](kafka/11-security.md) | D18 |
| 12·13 | [운영·모니터링](kafka/12-operations-monitoring.md) | D20 |
| 14 | [Kafka Streams](kafka/13-streams.md) | D21~D23 |
| 보충 | [ksqlDB·CCDAK 범위](kafka/14-ksqldb.md) | D24 |

각 노트 구성: 그림으로 보기 → 개념별(한 줄 정의 · 비유 · 동작 원리 · 설정·기본값 · 시험 함정 · 실무 연결 · 내가 헷갈렸던 점) → 관련 노트 · 출처.

사이트로 보기: `python3 scripts/build_site.py && mkdocs serve` (GitHub Pages 배포는 `.github/workflows/pages.yml`).
