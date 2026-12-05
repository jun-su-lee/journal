---
title: StarRocks Broker Load·Pipe·Spark/Flink 커넥터 개념 노트
unit: S9
learned: 2026-12-01
updated: 2026-12-05
---

# S9 Broker Load, Pipe, Spark/Flink 커넥터

## 개요

파일·외부 엔진에서 들어오는 적재 네 가지. **Broker Load**는 파일 대량 1회(잡 = 트랜잭션 하나), **Pipe**는 계속 쌓이는 파일(파일 단위 추적, 여러 트랜잭션), **Flink 커넥터**와 **Spark 커넥터**는 엔진 쪽에서 레코드를 모아 내부적으로 Stream Load로 넣는다. 뼈대는 ① 원자성 단위 차이(잡 vs 파일 배치) ② Pipe가 "넣은 파일"을 판단하는 기준 ③ Flink exactly-once = checkpoint 때만 flush ④ 도구 선택과 그 대가. 문서 기준: Latest-4.1(11-30 조회). **[추론]** = 문서에 직접 없는 해석.

## 그림으로 보기

```mermaid
flowchart TB
  S3["S3·HDFS 파일"] -->|"1회 대량"| BL["Broker Load<br/>잡 1개 = 트랜잭션 1개"]
  S3 -->|"계속 쌓임"| PP["Pipe<br/>파일명+digest 추적<br/>여러 트랜잭션"]
  KF["Kafka 등"] --> FL["Flink 커넥터<br/>버퍼 → Stream Load"]
  SP["Spark DataFrame"] --> SC["Spark 커넥터<br/>Stream Load 기반"]
  BL --> T["StarRocks 테이블"]
  PP --> T
  FL --> T
  SC --> T
```

## 1. Broker Load

**한 줄 정의**: HDFS·S3 등의 파일을 SQL 한 문장(`LOAD LABEL ...`)으로 넣는 비동기 대량 적재.

**비유**: Snowflake `COPY INTO` — 한 번 쏘고 상태 조회.

**동작 원리**
- FE가 계획 → BE들이 병렬로 읽음 → `SHOW LOAD WHERE LABEL = '...'`로 State(PENDING→LOADING→FINISHED/CANCELLED)·ErrorMsg·TrackingSQL. 취소는 `CANCEL LOAD`.
- 한 잡의 태스크는 **한 트랜잭션** → 파일 100개 중 1개가 문제여도 전부 실패.
- v2.5부터 broker-free(`WITH BROKER` 키워드만, 별도 Broker 프로세스 불필요). 여러 HDFS 클러스터·Kerberos 사용자면 broker 그룹이 필요할 수 있음.
- 포맷: CSV/Parquet/ORC, JSON은 v3.2.3+.
- 병렬도: 인스턴스 수 = min(데이터량 / 64MB(min_bytes_per_broker_scanner), load_parallel_instance_num × BE 수). v2.5+ 초과 잡은 우선순위 큐잉.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| min_bytes_per_broker_scanner | 64MB | 인스턴스당 최소 데이터 |
| load_parallel_instance_num | 1 | BE당 인스턴스 수 |

**함정**
- BE 수가 적으면 1TB 잡도 느림 → load_parallel_instance_num 확인(desired_concurrent_number는 Routine Load 설정).
- 잡을 크게 만들면 실패 시 전체 재시도 부담 → 기간별로 나누기.

**실무 연결**
- 2년치 S3 Parquet 백필 = Broker Load 기간별 분할 또는 `INSERT ... FILES()`.

**내가 헷갈렸던 점**
- (없음)

## 2. Pipe

**한 줄 정의**: 오브젝트 스토리지에 계속 떨어지는 파일을 파일 단위로 추적하며 적재하는 잡(v3.2+, Parquet/ORC).

**비유**: Snowpipe(AUTO_INGEST).

**동작 원리**
- `CREATE PIPE ... AS INSERT INTO t SELECT * FROM FILES(...)`.
- **파일명 + digest(S3는 ETag)**로 이미 넣은 파일 판단 → 같은 파일 skip, `AUTO_INGEST`로 새 파일 자동 감지.
- 파일 수·크기로 자동 분할 → **여러 트랜잭션** → 적재 중 중간 결과가 보임, 파일 적재 순서 보장 X.
- 실패 파일만 `ALTER PIPE ... RETRY FILE '...'`. 일시 중지/재개 `SUSPEND / RESUME`.
- 상태: `SHOW PIPES`, `information_schema.pipe_files`(LOAD_STATE, ERROR_MSG).
- 문서 권장 규모 100GB~1TB+.

| 비교 | INSERT + FILES() | Pipe |
|---|---|---|
| 넣은 파일 기억 | X | 파일명+digest |
| 트랜잭션 | 단일(끝나야 보임) | 여러 개(중간 결과 보임) |
| 실패 시 | 전체 재시도 | 실패 파일만 RETRY |

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| POLL_INTERVAL · BATCH_SIZE · BATCH_FILES | 문서에 없음 | 문서 재확인 필요 |

**함정**
- "데이터가 반쯤만 있다" → 여러 트랜잭션이라 정상.
- 일부 데이터 없음 → Pipe DROP 후 재적재가 아니라 pipe_files 확인 → 원인 수정 → 그 파일만 RETRY(DROP은 중복 위험).
- 같은 이름으로 내용만 고쳐 재업로드 → digest가 달라 새 파일로 재적재 → append 테이블이면 중복, PK 테이블이면 키 기준 덮어씀 [추론].

**실무 연결**
- 백필 + 증분을 Pipe 하나로 하면 경계 파일 겹침이 자연 해결(대가: 중간 결과 보임·순서 보장 X).

**내가 헷갈렸던 점**
- 12-01 아침 Q2 🔺: "모아서 커밋해 버전이 적다"고 답함 → 틀림, Pipe는 오히려 여러 트랜잭션으로 쪼갠다. 실패 파일만 RETRY FILE 요소도 누락(weak). 12-05 보충 Q9 정답(연속 1회).

## 3. Flink 커넥터 (짧게)

**한 줄 정의**: Flink sink가 레코드를 버퍼에 모았다가 Stream Load로 넣는 커넥터.

**비유**: Kafka 트랜잭션 + read_committed, Iceberg Flink sink의 checkpoint commit — "커밋돼야 보인다".

**동작 원리**
- `sink.semantic` 기본 **at-least-once**: 버퍼 크기/시간 조건으로 flush.
- exactly-once: Stream Load 트랜잭션 인터페이스 + checkpoint 2PC → **checkpoint 때만 flush** → 지연 ≈ checkpoint 간격.
- `sink.label-prefix`: 장애 후 남은 PREPARED 트랜잭션 정리용, **모든 적재 잡에서 유일**해야 함.
- PK 테이블이면 UPDATE/DELETE row kind → upsert/delete. `sink.ignore.update-before` 기본 true(after 이미지로 upsert하면 충분).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| sink.semantic | at-least-once | |
| sink.buffer-flush.max-bytes | 90MB | |
| sink.buffer-flush.interval-ms | 300000 | at-least-once에만 적용 |
| sink.ignore.update-before | true | |
| 트랜잭션 인터페이스 요구 | StarRocks 2.4+, connector 1.2.4+ | 2.5+ 권장 |

**함정**
- exactly-once에서 interval-ms만 줄여 지연을 잡으려 함 → 효과 없음.
- checkpoint를 너무 짧게 → 트랜잭션·버전 증가 [추론].
- 두 잡이 같은 label-prefix → 재시작한 잡이 다른 잡의 PREPARED 트랜잭션을 정리할 수 있음 [추론].

**실무 연결**
- 우리 팀은 Flink를 안 쓰므로 "변환이 무거울 때의 선택지" 정도로 기억.

**내가 헷갈렸던 점**
- (없음) — Flink는 깊이 다루지 않기로 함(watch).

## 4. Spark 커넥터

**한 줄 정의**: Spark DataFrame 읽기/쓰기 커넥터(DataSource V2), 쓰기는 Stream Load 기반(batch·structured streaming).

**동작 원리**
- 보장 수준(at-least-once/exactly-once)은 **문서에 명시 없음**.
- `starrocks.write.max.retries` 기본 3(양수면 일반 Stream Load, 트랜잭션 인터페이스는 retries ≤ 0일 때만). `label.prefix` 기본 `spark-`.
- 재시도 중복 가능성 대비로 PK 테이블이 안전 [추론].

**함정**
- "Spark 커넥터는 at-least-once"를 문서 사실처럼 말하기 → 추론임.

**실무 연결**
- Spark ETL 결과를 서빙용으로 내릴 때.

**내가 헷갈렸던 점**
- (없음)

## 5. 도구 고르기와 트레이드오프

**한 줄 정의**: 소스·변환 복잡도·운영 부담으로 고르고, 고른 쪽의 대가를 같이 말한다.

| 상황 | 도구 | 대가 |
|---|---|---|
| 앱 푸시·작은 파일(≤10GB) | Stream Load | 작은 요청 남발 시 버전 누적 |
| Kafka 단순 적재 | Routine Load | 변환 제한(COLUMNS·WHERE), 토픽→테이블 1:1 |
| Kafka + 조인·변환·여러 소스 | Flink | 클러스터 운영, exactly-once면 지연 ≈ checkpoint |
| S3·HDFS 대량 1회 | Broker Load / INSERT ... FILES() | 잡이 크면 실패 시 전체 재시도 |
| S3에 계속 쌓이는 파일 | Pipe | 중간 결과 보임, 순서 보장 X |
| Spark 파이프라인 결과 | Spark 커넥터 | 보장 수준 문서 미명시 |

**함정**
- 선택 조건만 말하고 대가를 빼먹기.

**실무 연결**
- Debezium → MSK → PK 테이블: 변환 거의 없으면 Routine Load, 이미 MSK Connect 운영·SMT 필요하면 Kafka connector(S11).

**내가 헷갈렸던 점**
- 12-05 아침: "Flink는 exactly-once 불가"라고 답함 → Flink 커넥터도 exactly-once 가능(Stream Load 트랜잭션, checkpoint 때 커밋). 대가는 클러스터 운영 부담과 checkpoint 주기만큼의 가시성 지연.
- 12-01 아침 Q5 🔺: "단순 적재 Routine Load, 조인·집계 Flink"는 맞았지만 트레이드오프(Flink 클러스터 운영·checkpoint 지연 / Routine Load 변환 제한) 누락(weak).

## 관련 노트

- [S7 적재 개요](s07-loading.md)
- [S8 Routine Load](s08-routine-load.md)
- [S11 CDC 생태계·트랜잭션](s11-cdc-ecosystem-transaction.md)

## 출처

- https://docs.starrocks.io/docs/loading/BrokerLoad/
- https://docs.starrocks.io/docs/loading/objectstorage/s3/
- https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/pipe/CREATE_PIPE/
- https://docs.starrocks.io/docs/loading/Flink-connector-starrocks/
- https://docs.starrocks.io/docs/loading/spark/Spark-connector-starrocks/
- https://docs.starrocks.io/docs/loading/loading_introduction/
