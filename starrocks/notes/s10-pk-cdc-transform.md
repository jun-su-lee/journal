---
title: StarRocks Primary Key 테이블 CDC·적재 중 변환 개념 노트
unit: S10
learned: 2026-12-02
updated: 2026-12-05
---

# S10 Primary Key 테이블로 CDC + 적재 중 변환

## 개요

Primary Key 테이블에서는 **적재 자체가 MERGE**다. 적재할 때 가짜 필드 `__op`로 행마다 UPSERT(0)/DELETE(1)를 정하고, `partial_update`로 일부 컬럼만 바꾸고, `merge_condition`으로 늦게 온 옛 데이터가 최신을 덮지 않게 막는다. 여기에 Stream Load·Broker Load·Routine Load가 공통으로 지원하는 **가벼운 변환**(컬럼 매핑·WHERE·파생 컬럼)을 더하면 Debezium → Kafka → StarRocks 경로를 별도 엔진 없이 꾸릴 수 있다. 문서 기준: 12-02 조회(최신 문서). **[추론]** = 문서에 직접 없는 해석.

## 그림으로 보기

```mermaid
flowchart LR
  D["Debezium 이벤트<br/>op = c/u/r/d"] --> M["적재 COLUMNS/columns<br/>op → __op 매핑"]
  M -->|"__op = 0"| U{"merge_condition<br/>들어온 값 >= 기존?"}
  M -->|"__op = 1"| DEL["DELETE<br/>(조건 미적용)"]
  U -->|"예"| UP["UPSERT<br/>(partial_update면 보낸 컬럼만)"]
  U -->|"아니오"| SK["skip"]
  UP --> T["PK 테이블"]
  DEL --> T
```

## 1. __op: upsert / delete

**한 줄 정의**: 적재 때만 쓰는 가짜 필드(테이블 컬럼 아님)로 행마다 UPSERT·DELETE를 지정한다.

**비유**: Snowflake MERGE를 적재가 대신 해 주는 셈. Iceberg equality delete처럼 "키로 지우기".

**동작 원리**
- 미지정 = 전부 UPSERT.
- 섞인 데이터: 0/1 값을 가진 컬럼을 `__op`에 매핑. 삭제만 있는 파일은 `__op='delete'`.
- 설정 위치: Stream Load `columns` 헤더 / Broker Load `SET` / Routine Load `COLUMNS`.
- 바뀌는 행에 PK가 반드시 포함돼야 함.

| Debezium op | 의미 | __op |
|---|---|---|
| c | create | 0 (UPSERT) |
| u | update | 0 |
| r | 스냅샷 read | 0 |
| d | delete | 1 (DELETE) |

**함정**
- `__op`를 빼먹으면 delete 이벤트도 upsert로 들어간다(실패가 아님).

**실무 연결**
- MySQL/MongoDB Debezium 토픽 → Routine Load `COLUMNS`에서 op를 0/1로 매핑하는 식을 둔다.

**내가 헷갈렸던 점**
- `__op` 값 매핑은 여러 번 출제 → 12-05 연속 2회 정답으로 weak 해제.

## 2. Partial update (부분 업데이트)

**한 줄 정의**: 보낸 컬럼만 갱신하고 나머지는 기존 값을 유지한다.

**비유**: 주문 테이블에서 결제 시스템이 `payment_status`만 고치는 것(12-02 예시).

**동작 원리**
- `partial_update=true`(Stream Load 헤더, Broker/Routine Load PROPERTIES) + 바꿀 컬럼만 나열(PK 포함).
- 키가 테이블에 **없으면 새 행 insert**, 안 보낸 컬럼은 default.
- 모드: row(기본) / column(`partial_update_mode=column`).
- INSERT에 컬럼 목록을 주면 partial update(v3.3.1+, S7 기록).

| 모드 | 언제 | 비고 |
|---|---|---|
| row (기본) | 실시간·소량 행, 여러 컬럼 | Routine Load는 **row만** |
| column | 많은 행의 몇 컬럼 배치 업데이트 | 예: 5천만 행의 segment 컬럼 |

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| partial_update | false | |
| partial_update_mode | row | Routine Load는 row만 |

**함정**
- 생성 이벤트보다 수정 이벤트가 먼저 오거나 삭제된 키에 늦은 수정이 오면 "일부 컬럼만 있는 반쪽 행"이 생김 [위험 해석은 추론].

**실무 연결**
- Debezium은 보통 전체 after 이미지를 주므로 partial은 필요 없을 때가 많다. 여러 소스가 같은 행의 다른 컬럼을 채울 때 유용.

**내가 헷갈렸던 점**
- 12-02 아침 Q3 ❌: Routine Load에서 column 모드가 "되고 기본값"이라고 골랐다 → Routine Load는 row만, 기본도 row(weak). 변형(대량 배치 → column) 정답.

## 3. Conditional update (merge_condition)

**한 줄 정의**: 지정한 비-PK 컬럼의 값이 기존 이상일 때만 반영해 순서 뒤바뀐 데이터가 최신을 덮지 않게 한다.

**비유**: Kafka 컨슈머에서 "버전 번호가 더 크면만 적용"하는 멱등 처리.

**동작 원리**
- `merge_condition=<PK 아닌 컬럼>`(v2.5+).
- 들어온 값 **≥** 기존 → 반영(같으면 반영), 작으면 skip.
- 제약: 한 배치에 조건 컬럼 **하나**, **DELETE에는 조건 미적용**.
- 지원: Stream Load·Routine Load·Broker Load. INSERT는 v3.5.8 / v4.0.1 / v4.1.0+.

**함정**
- 오래된 DELETE가 늦게 도착 → 조건 무시하고 그대로 삭제 → 최신 행이 사라질 수 있음.
- 조건 컬럼으로 PK(id)를 지정 → 불가.
- updated_at은 앱이 안 채우면 신뢰 못 함 → Debezium `source.ts_ms`나 binlog 위치를 담은 컬럼이 낫다.

**실무 연결**
- MSK 재처리·파티션 재배치로 옛 이벤트가 늦게 올 때 방어. Kafka connector(at-least-once) 재전송과도 짝(S11).

**내가 헷갈렸던 점**
- 12-02 아침 Q5 ❌(모름): DELETE엔 조건 미적용, 조건 컬럼은 비-PK·배치당 하나(weak). 변형(늦은 delete → 그대로 삭제)과 12-05 보충 Q11 정답(연속 1회).

## 4. 조합 제약

**한 줄 정의**: partial + conditional 동시 사용에는 버전·모드 제약이 있다.

| 조합 | 지원 |
|---|---|
| partial + conditional | v3.1.3+ |
| column 모드 partial + conditional (shared-nothing) | 실패 |
| 같은 조합 (shared-data) | v4.1.1부터 |
| Spark Load → PK 테이블 | 미지원 |

**함정**
- 버전 확인 없이 조합부터 설계.

**내가 헷갈렸던 점**
- (없음)

## 5. 적재 중 변환

**한 줄 정의**: 적재 문장 안에서 컬럼 매핑·필터·파생 컬럼을 처리한다.

**비유**: Kafka Connect SMT·dbt staging 모델의 가벼운 버전.

**동작 원리**
- 컬럼 건너뛰기·순서 매핑: 파일 컬럼에 임시 이름을 주고 테이블 컬럼으로 매핑. 매핑 안 된 파일 컬럼은 무시.
- WHERE 필터, 파생 컬럼(예: `dt = date(event_ts)`).
- 파일 경로에서 파티션 값 추출: `COLUMNS FROM PATH AS`(Broker Load, HDFS 전용).

| 도구 | 위치 |
|---|---|
| Stream Load | `columns`·`where` 헤더 |
| Broker Load | 컬럼 목록 + WHERE + SET |
| Routine Load | COLUMNS + WHERE |
| Spark Load | 미지원 |

**함정**
- 적재 후 매일 DELETE로 테스트 이벤트를 지우기 → 적재 때 WHERE로 거르는 게 맞다.
- 조인·집계 같은 무거운 변환은 여기서 못 한다 → Flink 또는 INSERT SELECT.

**실무 연결**
- `is_test=1` 버리기, 이벤트 시각으로 날짜 파티션 컬럼 만들기를 Routine Load 하나로.

**내가 헷갈렸던 점**
- (없음)

## 관련 노트

- [S3 테이블 타입](s03-table-types.md)
- [S6 테이블 설계 종합](s06-table-design.md)
- [S8 Routine Load](s08-routine-load.md)
- [S11 CDC 생태계·트랜잭션](s11-cdc-ecosystem-transaction.md)

## 출처

- https://docs.starrocks.io/docs/loading/Load_to_Primary_Key_tables.md
- https://docs.starrocks.io/docs/loading/Etl_in_loading.md
