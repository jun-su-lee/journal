# 30일 커리큘럼

교재: 『카프카 핵심 가이드』 2판. 책에 없는 CCDAK 범위는 Confluent 공식 문서로 보충.

| Day | 날짜 | 주제 |
|---|---|---|
| 0 | 11/16 | 시험 개요 + 로컬 환경 구성 (Docker, KRaft 단일 브로커 + Schema Registry) |
| 1 | 11/17 | 1장 카프카 시작하기 |
| 2 | 11/18 | 2장 카프카 설치하기 (KRaft, 브로커·토픽 핵심 설정) |
| 3–6 | 11/19–11/22 | 3장 프로듀서 (acks, retries, delivery.timeout.ms, 멱등성, 배치·linger, 압축, 파티셔너, 직렬화, Avro + Schema Registry) |
| 7–10 | 11/23–11/26 | 4장 컨슈머 (그룹, 리밸런스, cooperative-sticky, static membership, poll 루프, 커밋, auto.offset.reset, 리밸런스 리스너, standalone) |
| 11 | 11/27 | 5장 AdminClient |
| 12–14 | 11/28–11/30 | 6장 내부 메커니즘 (컨트롤러/KRaft, 복제, ISR, 요청 처리, 세그먼트·인덱스, 컴팩션) |
| 15–16 | 12/01–12/02 | 7장 신뢰성 있는 데이터 전달 |
| 17 | 12/03 | 8장 정확히 한 번 의미 구조 (멱등 프로듀서, 트랜잭션, isolation.level) |
| 18–19 | 12/04–12/05 | 9장 데이터 파이프라인 (Kafka Connect, 컨버터, SMT, DLQ) |
| 20 | 12/06 | [보충] Schema Registry 심화 (호환성 모드, subject naming strategy) |
| 21 | 12/07 | 10장 미러링(MirrorMaker 2) + 11장 보안 |
| 22 | 12/08 | 12장 운영 + 13장 모니터링 |
| 23–25 | 12/09–12/11 | 14장 스트림 처리 + Kafka Streams (KStream/KTable, 조인, 윈도우, 상태 저장소, TopologyTestDriver) |
| 26 | 12/12 | [보충] ksqlDB + CCDAK 범위 점검 |
| 27–29 | 12/13–12/15 | 모의고사 + 오답 기반 약점 복습 |
| 30 | 12/16 | 최종 정리 + 시험 당일 체크리스트 |

## 하루 구성

- 아침: 새 진도 (읽을 범위, 핵심 요약, 설정값 표, 확인 문제 3개)
- 점심: 실습·심화 (CLI/코드 실습, 헷갈리는 포인트, 시나리오 문제 5개)
- 저녁: 에빙하우스 복습 (+1/+3/+7/+14/+30일 주제) + CCDAK 스타일 10~15문항
