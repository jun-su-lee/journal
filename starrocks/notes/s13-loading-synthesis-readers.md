---
title: S13 적재 종합·Spark/Flink 커넥터 읽기·Arrow Flight 실전
unit: S13
learned: 2026-12-06
updated: 2026-12-06
---

# S13 적재 종합 · Spark/Flink 커넥터 읽기 · Arrow Flight 실전

## 개요

적재 파트(S7~S12)를 "소스 → 방법" 한 장 지도로 묶고, 꺼내는 갈래에 **Spark·Flink 커넥터 읽기**를 더한다. Arrow Flight SQL은 클라이언트 코드에서 속도가 갈리는 지점을 본다. 학습자료: [S13 학습자료](../lessons/S13-loading-synthesis-readers.md)

## 그림으로 보기

```mermaid
flowchart TD
  Q{"데이터가 어디 있나?"}
  Q -->|"Kafka"| K{"조인·복잡한 ETL 필요?"}
  K -->|"아니오"| RL["Routine Load / Kafka 커넥터"]
  K -->|"예"| FK["Flink로 가공 → Flink 커넥터"]
  Q -->|"S3·HDFS 파일"| O{"한 번? 계속 쌓임?"}
  O -->|"한 번, 소~중간"| FI["INSERT INTO SELECT FROM FILES()"]
  O -->|"한 번, 아주 큼"| BL["Broker Load"]
  O -->|"계속 새 파일"| PP["Pipe"]
  Q -->|"로컬 파일·앱 HTTP"| SL["Stream Load"]
  Q -->|"Iceberg·Hive 테이블"| CT["카탈로그 + INSERT INTO SELECT"]
```

```mermaid
sequenceDiagram
  participant S as Spark/Flink
  participant FE as FE
  participant BE as BE 여러 대
  S->>FE: 계획 요청 (+ filter.query / WHERE)
  FE-->>S: 읽을 tablet 목록 (프루닝 반영)
  par 병렬
    S->>BE: tablet 읽기
    BE-->>S: Arrow 배치
  end
```

## 1. 적재 방법 한 장 지도

**한 줄 정의**: 적재는 pull(FILES·Broker Load·Pipe·Routine Load)과 push(Stream Load·Flink/Spark/Kafka 커넥터)로 나뉘고, 소스 × 한 번/계속 × 크기로 고른다.

**비유**: 택배를 내가 가지러 가기 vs 기사님이 문 앞에 놓기.

| 상황 | 방법 |
|---|---|
| S3에 새 파일이 계속 쌓임 | Pipe (v3.2+) |
| S3 파일 한 번, 소~중간 | INSERT INTO SELECT FROM FILES() |
| 아주 큰 파일 한 번 | Broker Load |
| Kafka 단순 적재 | Routine Load / Kafka 커넥터 |
| Kafka + 여러 테이블 조인·ETL | Flink 가공 → Flink 커넥터 |
| 로컬 파일·앱 | Stream Load (10GB 이하) |

**함정**: "Kafka면 무조건 Routine Load"가 아니다. Routine Load는 컬럼 매핑·간단 필터·파생 컬럼까지만.

**실무 연결**: Snowpipe ↔ Pipe, `COPY INTO` ↔ FILES()/Broker Load, Debezium → MSK ↔ Routine Load → Primary Key 테이블.

**내가 헷갈렸던 점**
- (없음 — 12-06 자료 Q1·Q2 ✅)

## 2. Spark 커넥터로 읽기

**한 줄 정의**: FE에서 계획(tablet 목록)을 받고 **여러 BE에서 병렬로 직접** 읽는다. tablet 묶음 1개 = Spark 파티션 1개.

**비유**: 도서관 안내데스크(FE)에서 서가 목록만 받고 여러 명이 서가(BE)로 흩어져 동시에 가져옴.

| 속성 | 기본값 | 의미 |
|---|---|---|
| `starrocks.filter.query` | – | **StarRocks 쪽에서 먼저 거를 조건** → 파티션·버킷 프루닝, prefix index |
| `starrocks.filter.query.in.max.count` | 100 | IN 값이 이보다 많으면 pushdown 안 하고 Spark에서 필터 |
| `starrocks.request.tablet.size` | Integer.MAX_VALUE | 작게 → Spark 병렬↑, StarRocks 부담↑ |
| `starrocks.batch.size` | 4096 | BE에서 한 번에 읽는 최대 행 |
| `starrocks.fe.jdbc.url` | – | 커넥터 1.1.0+ 필수 |

**함정**: BE `be_port`(9060)까지 Spark에서 열려 있어야 함. 1.1.1+ MySQL JDBC 드라이버 미번들. HLL·BITMAP 읽기 미지원.

**실무 연결**: Iceberg를 Spark로 읽을 땐 서버 없이 Parquet를 직접 읽지만, StarRocks 커넥터는 **BE 프로세스가 스캔** → 클러스터 부하와 경쟁 → filter.query로 읽는 양을 줄이는 게 핵심.

**내가 헷갈렸던 점**
- 12-06 저녁 자료 Q4 ❌: filter.query를 "Spark에서 다 읽은 뒤 필터"로 고름 → **StarRocks가 먼저 거른다**(계획 단계로 pushdown, 프루닝·prefix index). 예외는 IN 값이 100개 초과일 때만 Spark 쪽 필터. 변형 ✅.

## 3. Flink 커넥터로 읽기 (짧게)

**한 줄 정의**: bounded(한 번에 대량) 읽기. FE 계획 → 여러 BE 병렬(Flink 기본 JDBC 커넥터는 FE 하나로 느림).

| 제약 | 내용 |
|---|---|
| WHERE | StarRocks로 pushdown |
| LIMIT | 미지원 |
| checkpoint | **미지원** → 실패하면 일관성 보장 X, 작업을 다시 만들어야 함 |
| `scan.max-retries` | 기본 1 |

**함정**: "Failed to get next from be" → BE `scan_context_gc_interval_min`(기본 5분) 늘리기.

**실무 연결**: 쓰기(S9) = Stream Load 트랜잭션 + checkpoint로 exactly-once(대가: checkpoint 주기만큼 지연). 읽기 = checkpoint 없음. **방향에 따라 보장이 다르다.**

**내가 헷갈렸던 점**
- 12-06 저녁 자료 Q6 ❌: 읽기 실패 시 "checkpoint에서 재개"를 고름. 변형 1 ❌: "쓰기·읽기 둘 다 exactly-once"를 고름. 변형 2 ✅(실패 시 처음부터).
  - 암기: **쓰기만 checkpoint, 읽기는 처음부터.**

## 4. Arrow Flight SQL 실전

**한 줄 정의**: 결과를 Arrow 컬럼형 그대로 gRPC로 전송. 문서 벤치마크 기준 원시 전송 3~9배, pandas까지 19~97배 빠름.

**비유**: 표를 한 칸씩 불러주기(MySQL 프로토콜) vs 열 단위 상자 통째로 건네기.

| 상황 | 이렇게 | 피할 것 |
|---|---|---|
| 클라이언트 | ADBC / FlightSqlClient로 raw Arrow 배치 | JDBC 드라이버(BI용일 때만) |
| JDBC 쓸 때 | `getObject` + 캐스팅 | `getString` |
| 배치 순회 | `getVector()` 배치당 한 번 | 행마다 조회 |
| Parquet 저장 | PyArrow 또는 서버에서 INSERT INTO FILES | Java WriteSupport 손 구현 |

**함정**: 이득은 숫자 컬럼이 많을 때 최대, VARCHAR 위주면 작음.

**실무 연결**: Snowflake Python 커넥터 `fetch_pandas_all()`도 Arrow 기반.

**내가 헷갈렸던 점**
- (없음 — 12-06 자료 Q7 ✅: 컬럼형 그대로 받아 셀마다 Python 객체를 안 만듦)

## 관련 노트

- [S7 적재·Stream Load](s07-loading.md) · [S8 Routine Load](s08-routine-load.md) · [S9 Broker Load·Pipe·커넥터](s09-broker-pipe-connectors.md) · [S12 내보내기·strict mode·JSON](s12-unload-strict-json.md)

## 출처

- [Loading options](https://docs.starrocks.io/docs/loading/loading_introduction/loading_introduction/)
- [Read data from StarRocks using Spark connector](https://docs.starrocks.io/docs/unloading/Spark_connector/)
- [Read data from StarRocks using Flink connector](https://docs.starrocks.io/docs/unloading/Flink_connector/)
- [Arrow Flight SQL Best Practices](https://docs.starrocks.io/docs/unloading/arrow_flight_best_practices/)
