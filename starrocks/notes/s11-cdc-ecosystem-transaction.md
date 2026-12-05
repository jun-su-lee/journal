---
title: StarRocks CDC·Kafka 생태계 연결과 트랜잭션 개념 노트
unit: S11
learned: 2026-12-03
updated: 2026-12-05
---

# S11 CDC·Kafka 생태계 연결, SQL Transaction, Stream Load 트랜잭션 인터페이스

## 개요

Kafka/CDC 데이터를 StarRocks로 넣는 길은 세 가지다. **Routine Load**(DB 안 컨슈머, exactly-once), **Kafka Connect 싱크 커넥터**(Connect에 꽂는 sink, 내부는 Stream Load, at-least-once), **Flink CDC**(Kafka 없이 binlog/WAL 직접, 무거운 변환). 그리고 여러 문장·여러 테이블을 한 번에 보이게 하는 장치로 **SQL Transaction**(v3.5.0 Beta)과 **Stream Load 트랜잭션 인터페이스**(Flink exactly-once·멀티 테이블 트랜잭션의 바탕)가 있다. 뼈대는 ① 커넥터가 at-least-once인 이유와 PK 테이블이 흡수하는 원리 ② 세 길의 선택 기준 ③ SQL Transaction의 read-your-writes 없음. Flink는 짧게만(사용자 요청). 문서 기준: 12-03 조회(최신 문서).

## 그림으로 보기

```mermaid
flowchart LR
  DB["MySQL / PostgreSQL"] -->|"Debezium"| MSK["Kafka (MSK)"]
  MSK -->|"Routine Load<br/>exactly-once"| SR["StarRocks PK 테이블"]
  MSK -->|"Kafka Connect sink<br/>Stream Load, at-least-once"| SR
  DB -->|"Flink CDC<br/>binlog/WAL 직접"| FL["Flink"]
  FL -->|"Flink 커넥터<br/>(트랜잭션 Stream Load)"| SR
```

## 1. Kafka Connect 싱크 커넥터 (StarRocks Connector for Apache Kafka)

**한 줄 정의**: Kafka Connect(standalone/distributed)에 꽂는 StarRocks 자체 sink로, 모은 배치를 Stream Load로 보낸다.

**비유**: MSK Connect에 Iceberg/Snowflake sink를 꽂는 것과 같은 자리.

**동작 원리**
- 메모리 버퍼 → 플러시 조건 중 먼저 오는 것: `bufferflush.maxbytes` / `bufferflush.intervalms` / Connect의 `offset.flush.interval.ms`.
- `sink.properties.*` = Stream Load 옵션 그대로 전달(partial_update·partial_update_mode도 여기로).
- 전달 보장 **at-least-once**: Stream Load 커밋 후 Kafka offset 커밋 전에 장애 → 재시작 시 같은 메시지 재전송 → 중복.
- Debezium: `transforms`에 `unwrap`(ExtractNewRecordState, 예시 `delete.handling.mode=rewrite`) + `addfield`(AddOpFieldForDebeziumRecord — PK 테이블일 때만, op 필드 추가).
- 토픽→테이블 기본 같은 이름, `starrocks.topic2table.map`으로 매핑. 병렬도 `tasks.max`.
- 한 메시지를 여러 행으로 펼치기 불가. Confluent Hub엔 없음(ZIP 업로드).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| bufferflush.maxbytes | 약 90MB | |
| bufferflush.intervalms | 1000ms | |
| 호환(커넥터 1.0.6) | Kafka 3.4+/4.0+, StarRocks 2.5+ | |

**함정**
- at-least-once인데 Duplicate Key 테이블로 받으면 재전송분이 중복 행으로 쌓인다.
- 재전송 순서가 뒤바뀌면 PK upsert만으론 옛 값이 이길 수 있음 → merge_condition(S10).

**실무 연결**
- 이미 MSK Connect로 Debezium을 운영 중이니 같은 운영 방식으로 sink를 추가할 수 있다. Snowflake Kafka connector와 비슷한 감각.

**내가 헷갈렸던 점**
- 12-03 아침 Q1 ❌(모름): 전달 보장 = at-least-once, Routine Load는 exactly-once(weak). 변형과 12-05 보충 Q12 정답(연속 1회).

## 2. 세 가지 길 비교

**한 줄 정의**: 인프라·변환·포맷·원자성 요구로 고르고, 대가를 같이 말한다.

| 길 | 고를 때 | 대가 |
|---|---|---|
| Routine Load | 추가 인프라 없이, CSV/JSON/Avro, 변환은 COLUMNS·WHERE 수준 | 조인·토픽 결합·Protobuf·Debezium 봉투 해체 불가 |
| Kafka connector | 이미 Connect 운영, Protobuf 등 converter·SMT(Debezium unwrap), 토픽 다수, Confluent Cloud, 배치·병렬도 세밀 제어 | at-least-once → PK 테이블 필수급, Connect 운영 |
| Flink(CDC) | Kafka 없이 binlog 직접, 조인·집계, 멀티 테이블 원자 커밋 | Flink 클러스터 운영, checkpoint 튜닝 |

**함정**
- "Routine Load가 늘 제일 낫다" → Protobuf·Debezium 봉투·토픽 30개면 커넥터가 맞다(12-03 Q3).

**실무 연결**
- 우리 구조(Debezium → MSK)에선 Routine Load와 Kafka connector가 현실적 후보. Flink는 변환 요구가 커질 때.

**내가 헷갈렸던 점**
- 트레이드오프 말하기는 S9부터 이어진 weak(대가를 빼먹음).

## 3. Flink CDC로 DB 직접 동기화 (짧게)

**한 줄 정의**: Flink CDC가 DB 로그를 직접 읽어 전량 → 증분으로 이어서 StarRocks에 넣는다.

**동작 원리**

| 항목 | MySQL 페이지 | PostgreSQL 페이지 |
|---|---|---|
| 구성 | Flink CDC <3.0 + SMT(StarRocks Migration Tool)가 DDL·Flink SQL 생성 | Flink CDC 3.x pipeline(YAML) |
| 원본 요구 | binlog_format=ROW | wal_level=logical, publication, PK + REPLICA IDENTITY FULL, checkpoint 필수 |
| 보장(문서 표기) | exactly-once | at-least-once(PK 테이블이라 재생 무해) |
| DDL | 동기 안 됨 → 수동 | 동기 안 됨 → 수동 변경 후 재스냅샷 |

- DELETE는 **PK 테이블에만** 반영. 샤딩 테이블을 한 테이블로 합치기 가능. Flink CDC 3.x는 스키마 변경·전체 DB 동기 지원(별도 가이드).

**함정**
- 원본 ADD COLUMN이 자동 반영된다고 기대(<3.0 + SMT 경로에선 아님).

**실무 연결**
- Debezium이 이미 있으니 당장은 대안 정도. Debezium은 스키마 변경을 이벤트로 내보내므로 차이를 비교할 때 참고.

**내가 헷갈렸던 점**
- (없음)

## 4. Stream Load 트랜잭션 인터페이스와 멀티 테이블 트랜잭션 (짧게)

**한 줄 정의**: Stream Load를 트랜잭션 단위로 나눠 호출해, 여러 요청(·여러 테이블)을 label 하나로 한꺼번에 커밋하는 HTTP 인터페이스.

**비유**: Kafka 트랜잭셔널 프로듀서 — commit 전엔 안 보인다.

**동작 원리**
- `/api/transaction/load`로 데이터를 보내고, 공유 label 하나로 `/api/transaction/commit` → 그 주기의 여러 테이블이 한꺼번에 보이거나 안 보임.
- Flink 커넥터 exactly-once(checkpoint 2PC)의 바탕(S9).
- Flink 멀티 테이블 트랜잭션: StarRocks v4.0+ & connector v1.2.9+, `sink.transaction.multi-table.enabled=true`, `sink.version=V2`, `sink.semantic=at-least-once`만. 이 모드엔 prepare 단계 없음.
- 같은 DB만, 순서는 source partition 안에서만 보장, 품질 거부 시 label 전체 abort, Merge Commit과 동시 사용 불가.
- 다른 엔드포인트(begin·rollback 등) 세부는 문서 재확인 필요.

**함정**
- v4.1.6 이하: 실패한 멀티 테이블 커밋을 OK로 보고해 행이 조용히 빠질 수 있음(PR #80351에서 수정).

**실무 연결**
- Iceberg도 REST 스펙에 멀티 테이블 커밋(`/transactions/commit`)이 있으나 구현별 지원 차이(12-03 정정).

**내가 헷갈렸던 점**
- 12-03 아침 개념 4는 사용자 요청으로 건너뜀(Flink 잘 모름) → 필요 시 짧게만.

## 5. SQL Transaction

**한 줄 정의**: 여러 DML을 `BEGIN … COMMIT`으로 묶어 한 번에 보이게 하는 기능(v3.5.0, Beta).

**비유**: Snowflake 트랜잭션과 겉은 같지만 "자기 쓰기를 못 읽는다"는 게 가장 큰 차이.

**동작 원리**
- `BEGIN [WORK]` / `START TRANSACTION` → `COMMIT` / `ROLLBACK`.
- 같은 DB, 세션에 묶임(세션 끊기면 자동 롤백), 중첩 불가, INSERT OVERWRITE 불가.
- UPDATE·같은 테이블 여러 INSERT는 **shared-data v4.0+**. DELETE는 PK 테이블만. 테이블당 UPDATE/DELETE 하나, INSERT 뒤엔 UPDATE/DELETE 불가.
- **read-your-writes 없음**: 앞서 바꾼 테이블을 뒤 문장이 읽으면 **에러**(각 문장은 시작 전에 커밋된 데이터만 봄). 격리 = 제한된 READ COMMITTED.
- **쓰기 충돌 검사 없음**: 두 세션이 같은 행을 바꿔도 둘 다 커밋, COMMIT 순서대로 반영(나중이 이김).

**함정**
- `BEGIN; INSERT INTO staging …; INSERT INTO final SELECT * FROM staging; COMMIT;` → 실패.
- 동시 갱신을 트랜잭션이 막아 준다고 기대.

**실무 연결**
- dbt/Snowflake식 "staging에 쓰고 같은 트랜잭션에서 읽어 final" 패턴은 못 옮긴다 → 두 문장 모두 커밋된 원본만 읽게 로직을 인라인하거나 트랜잭션을 나눈다.

**내가 헷갈렸던 점**
- 12-05 아침: 같은 트랜잭션에서 방금 쓴 테이블을 읽으면 "옛값으로 계산"이라고 답함 → 실제로는 에러. 다른(이번 트랜잭션에서 안 쓴) 테이블 읽기는 정상.
- 12-03 아침 Q6 🔺: "트랜잭션 직전 상태로 기억(옛값으로 계산)"이라고 답함 → 조용히 옛값이 아니라 **에러**(weak).

## 관련 노트

- [S8 Routine Load](s08-routine-load.md)
- [S9 Broker Load·Pipe·커넥터](s09-broker-pipe-connectors.md)
- [S10 PK 테이블 CDC](s10-pk-cdc-transform.md)
- [S7 적재 개요](s07-loading.md)
- [S2 배포](s02-deployment.md)

## 출처

- https://docs.starrocks.io/docs/loading/kafka/Kafka-connector-starrocks.md
- https://docs.starrocks.io/docs/loading/Flink_cdc_load.md
- https://docs.starrocks.io/docs/loading/Flink_cdc_postgres.md
- https://docs.starrocks.io/docs/loading/Flink_multi_table_transaction.md
- https://docs.starrocks.io/docs/loading/SQL_transaction.md
