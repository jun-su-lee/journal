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
| 27–29 | 12/13–12/15 | 모의고사 + 오답 기반 약점 복습 (실제 시작 D25, CCDAK 문제 은행 참고: ops/ccdak-mock-sources.md) |
| 30 | 12/16 | 최종 정리 + 시험 당일 체크리스트 |

## 하루 구성 (2026-12-30~, 월·수·금·일 07:47 하루 1회)

- 순서: ① 복습(밀린 것부터, 8문항 · 밀린 주제 15개 이상이면 12문항) → 채점 → "ㄱ" → 변형 → ② 설정 문제(1부) 또는 동작 원리 문제(2부) 16문항 → 채점 → "ㄱ" → 변형 → 마무리
- 밀린 복습은 버리지 않고 다음 회차로 넘긴다 (2026-12-30)
- 모의고사는 보류(사용자가 다시 하자고 할 때만 20문항)
- 설정마다 레벨: 1 객관식(하는 일·이름) → 2 객관식(기본값·비슷한 설정 구분) → 3 주관식(이름 → 기본값) → 4 주관식(상황 → 이름+기본값) = 마스터. 마스터 뒤 +7일·+30일 재확인
- 점심(2026-12-01)·저녁·책 요약(2026-12-29 완주) 회차는 없음

## 1부 — 기본 설정 마스터 (59개, 위에서부터 한 묶음씩)

| 묶음 | 설정 | 표 페이지 |
|---|---|---|
| 1 프로듀서 (15) | acks, retries, request.timeout.ms, delivery.timeout.ms, max.in.flight.requests.per.connection, linger.ms, batch.size, enable.idempotence, buffer.memory, max.block.ms, compression.type, max.request.size, partitioner.class, transactional.id, transaction.timeout.ms | D44-config-producer |
| 2 컨슈머 (16) | group.protocol, partition.assignment.strategy, session.timeout.ms, heartbeat.interval.ms, max.poll.interval.ms, max.poll.records, group.instance.id, enable.auto.commit, auto.commit.interval.ms, auto.offset.reset, fetch.min.bytes, fetch.max.wait.ms, max.partition.fetch.bytes, fetch.max.bytes, client.rack, isolation.level | (열 때 생성) |
| 3 토픽·로그 (14) | num.partitions, default.replication.factor, auto.create.topics.enable, log.retention.hours, retention.bytes, log.segment.bytes, segment.ms, message.max.bytes, cleanup.policy, min.cleanable.dirty.ratio, delete.retention.ms, min.compaction.lag.ms, min.insync.replicas, unclean.leader.election.enable | (열 때 생성) |
| 4 브로커·복제·트랜잭션 (14) | advertised.listeners, process.roles, broker.rack, replica.selector.class, replica.lag.time.max.ms, auto.leader.rebalance.enable, broker.session.timeout.ms, broker.heartbeat.interval.ms, num.io.threads, num.network.threads, offsets.retention.minutes, transaction.max.timeout.ms, transaction.state.log.replication.factor, transaction.state.log.min.isr | (열 때 생성) |

다음 묶음은 지금 묶음에서 마스터 못 한 설정이 4개 이하가 되면 연다.

## 2부 — 동작 원리 (1부를 다 마스터한 뒤)

| # | 단원 |
|---|---|
| 1 | 프로듀서 전송 흐름 |
| 2 | 재시도·멱등성·순서 |
| 3 | 컨슈머 그룹·리밸런스 |
| 4 | poll·커밋·오프셋 |
| 5 | 복제·ISR·High Watermark·리더 선출 |
| 6 | 요청 처리·저장 구조·컴팩션 |
| 7 | KRaft |
| 8 | 트랜잭션·정확히 한 번 |
| 9 | Connect |
| 10 | Streams |
| 11 | 미러링·보안 |
| 12 | Schema Registry·ksqlDB |

단원마다 핵심 개념 6~8개, 개념별 레벨 1 객관식(역할·순서) → 2 객관식(상황) → 3 주관식(왜). 모두 레벨 3을 통과해야 다음 단원.

<details><summary>이전 하루 구성 (~2026-12-29)</summary>

- 아침: 설정 카드 → **밀린 복습부터** → 그날 학습자료(`lessons/kafka/`, github.io 링크) 읽기 → 자료 문제. 자료 문제를 다 풀어야 다음 진도 (2026-12-05)
- 저녁: 설정 카드 → 에빙하우스 복습 (+0/+1/+3/+7/+14/+30일 주제 + 밀린 복습 + 약점) + CCDAK 스타일 10~12문항 → 하루 요약
- 복습이 신규 진도보다 우선 (2026-12-05). 밀린 복습이 많으면 새 진도를 줄인다
- 난이도: 처음 배운 개념은 이해 확인용 쉬운 문제, 복습이 쌓일수록 어렵게. 객관식·주관식 비율은 맞추지 않음 (2026-12-05)
- 점심 회차는 2026-12-01 폐지

</details>
