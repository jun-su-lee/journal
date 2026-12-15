# S17 · 비동기 MV 심화 — 파티션 새로고침 · 외부 카탈로그 · 파티션 TTL

**오늘 목표**

1. 파티션 MV가 원본 테이블 파티션과 어떻게 "줄을 맞추는지" 안다
2. 바뀐 파티션만 새로고침하는 흐름과 `partition_refresh_number`를 안다
3. 외부 카탈로그(Iceberg·Hive) 위 MV의 새로고침 제약, 파티션 TTL과 `force_mv`를 안다

**지난 단원과 연결**: S16a에서 "파티션 없는 MV는 원본이 조금만 바뀌어도 **전체** 새로고침"이라고 했다. S16b에서는 MV에 없는 범위를 원본에서 채우는 **Union 리라이트**를 봤다. 오늘은 그 둘을 이어서 **파티션 단위로 새로고침하고, 최근 파티션만 MV에 남기는** 방법이다.

## 큰 그림

```mermaid
flowchart LR
  subgraph SRC["원본 테이블 (일 단위 파티션)"]
    P1["12-13"]
    P2["12-14"]
    P3["12-15 ✏️ 변경"]
  end
  subgraph MV["파티션 MV"]
    M1["12-13"]
    M2["12-14"]
    M3["12-15 🔄 이것만 새로고침"]
  end
  P1 --- M1
  P2 --- M2
  P3 -->|"데이터 버전이 바뀜"| M3
  OLD["TTL 밖 오래된 파티션"] -.->|"자동 삭제"| X["🗑️"]
```

| 한 줄 요약 | |
|---|---|
| 전제 | **파티션 테이블** 위에만 파티션 MV를 만들 수 있다 |
| 새로고침 단위 | 원본 파티션의 **데이터 버전**이 바뀐 파티션만 |
| 쿼리 리라이트 | 최신인 MV 파티션은 MV에서, 낡았거나 없는 파티션은 원본에서(Union) |
| 보존 범위 | `partition_ttl`(v3.1.5+) 또는 `partition_retention_condition`(v3.5+) |

---

## 1. 파티션 MV — 원본 파티션과 줄 맞추기

**한 줄 정의**: 파티션 MV = `PARTITION BY`로 MV 파티션을 원본 테이블의 파티션 키에 **대응시켜** 만든 비동기 MV.

**비유**: 원본이 "일기장(하루 한 장)"이면 MV는 "요약 노트". 하루 한 장씩 맞춰도 되고(1:1), 한 달치를 한 장에 묶어도 된다(Rollup). 그래야 어느 날 일기가 바뀌었을 때 **어느 요약 장을 고칠지** 바로 안다.

| 맞추는 방식 | MV의 `PARTITION BY` | 버전 |
|---|---|---|
| 1:1 | 원본 파티션 컬럼 그대로 (`dt`) | — |
| 문자열 날짜 원본 | `str2date(dt, '%Y-%m-%d')` | — |
| 더 크게 묶기(Rollup) | `date_trunc('month', dt)` — 일 파티션 → 월 파티션 MV | — |
| 사용자 정의 간격 | SELECT에서 `time_slice(...)` 별칭 → `date_trunc`로 파티션 | — |
| 여러 원본 테이블 | 조인·UNION한 원본들의 파티션 키가 같은 타입이면 정렬 | v3.3+ |
| 여러 파티션 컬럼 | `PARTITION BY (col1, col2, ...)` | v3.5+ |

```sql
-- 일 단위 파티션 원본 → 월 단위 파티션 MV (보여주기용)
CREATE MATERIALIZED VIEW sales_by_month
REFRESH SCHEDULE EVERY (INTERVAL 1 HOUR)
PARTITION BY date_trunc('month', dt)
AS SELECT dt, store_id, SUM(amount) AS amt FROM sales GROUP BY dt, store_id;
```

| 원본 쪽 조건 (내부 테이블) | |
|---|---|
| 파티션 방식 | Range · List · Expression 파티션 |
| 파티션 키 타입 | INT · DATE · DATETIME · STRING |
| 테이블 타입 | Duplicate · Aggregate · Unique · Primary Key 전부 |

!!! warning "함정"
    - **파티션 없는 원본 테이블 위에는 파티션 MV를 못 만든다.** 큰 팩트 테이블이 파티션이 없으면 MV도 결국 전체 새로고침.
    - 내부 테이블 원본은 이웃 파티션의 범위가 **연속**이어야 한다(구멍 있는 Range 파티션 X).
    - MV 파티션은 원본보다 **잘게** 나눌 수 없다. 묶는 방향(일→월)만 된다.

!!! tip "실무 비교"
    | | 파티션 단위 증분 |
    |---|---|
    | Snowflake MV | 파티션 개념 없이 백그라운드 자동 유지 |
    | Snowflake Dynamic Table | 변경 추적으로 증분(INCREMENTAL) 또는 FULL |
    | dbt `incremental` 모델 | `is_incremental()` 필터·`insert_overwrite`를 **직접** 작성 |
    | StarRocks 파티션 MV | 파티션 대응만 선언하면 **DB가** 바뀐 파티션을 찾아 다시 계산 |

## 2. 파티션 단위 새로고침

**한 줄 정의**: 새로고침이 시작되면 원본 파티션마다 **데이터 버전**을 비교해, 바뀐 파티션에 대응하는 MV 파티션만 다시 계산한다(`INSERT OVERWRITE` 파티션 단위).

```mermaid
sequenceDiagram
  participant T as 원본 테이블
  participant FE as FE(새로고침 태스크)
  participant MV as 파티션 MV
  T->>T: 12-15 파티션에 적재 (버전 7→8)
  FE->>T: 파티션별 데이터 버전 확인
  Note over FE: 12-13·12-14는 그대로 → 건너뜀<br/>12-15만 바뀜
  FE->>MV: 12-15 파티션만 INSERT OVERWRITE
  Note over FE: 바꿀 파티션이 많으면<br/>partition_refresh_number개씩 나눠서
```

| 새로고침 방식 | 파티션 MV에서 동작 |
|---|---|
| `ON_CHANGE` (예전 표기 `ASYNC`) | 원본 적재가 트리거 → 바뀐 파티션만. 원본이 전부 내부 테이블·MV일 때만 |
| `SCHEDULE ... EVERY (INTERVAL ...)` (예전 표기 `ASYNC ... EVERY`) | 주기마다 → 바뀐 파티션만(안 바뀌면 건너뜀) |
| `MANUAL` | `REFRESH MATERIALIZED VIEW mv PARTITION START (...) END (...)`로 범위 지정. `FORCE`면 안 바뀌어도 다시 계산, `WITH SYNC MODE`면 끝날 때까지 기다림 |

| 속성 | 기본값 | 뜻 |
|---|---|---|
| `partition_refresh_number` | **1** (v3.3+, 이전 -1) | 새로고침 한 번에 처리할 최대 파티션 수. 넘으면 **배치로 나눠** 오래된 파티션부터 차례로. 한 배치가 실패하면 다음 배치는 안 만든다. -1 = 나누지 않음 |
| `partition_refresh_strategy` | `adaptive` (v4.1+), 이전 `strict` | `adaptive` = 원본 파티션 데이터 양을 보고 배치 크기를 자동 조절, `strict` = `partition_refresh_number`를 그대로 |
| `auto_refresh_partitions_limit` | -1 | 새로고침 때 **최근 N개** 파티션만 다시 계산(나머지는 낡은 채로 둘 수 있음) |
| `excluded_trigger_tables` | 빈 값 | 이 원본 테이블의 적재는 새로고침을 **트리거하지 않음**(작은 차원 테이블이 자주 바뀔 때). 다른 테이블이 트리거하면 그때 같이 반영 |

!!! warning "함정"
    - 처음 만들 때(IMMEDIATE) 큰 원본이면 파티션 수만큼 배치가 돈다. `partition_refresh_number`가 1이면 "하나씩 천천히", 대신 자원은 덜 튄다.
    - 파티션 키와 상관없는 **차원 테이블**이 바뀌면 어느 MV 파티션을 고칠지 알 수 없어 넓게 새로고침될 수 있다 → 자주 바뀌는 차원 테이블은 `excluded_trigger_tables` 후보.
    - 쿼리 리라이트는 **최신 MV 파티션만** 쓰고, 낡은 파티션 범위는 원본에서 읽어 Union으로 보충한다(S16b 4절 Union 리라이트와 같은 원리).

!!! tip "실무 비교 — Iceberg 기여자 관점"
    Iceberg의 `INSERT OVERWRITE`(dynamic partition overwrite)와 비슷하게 **파티션 통째로 바꿔 끼운다**. 차이는 "어느 파티션을 덮을지"를 StarRocks가 원본 파티션 버전 비교로 **스스로** 정한다는 것.

## 3. 외부 카탈로그 위 MV (Iceberg · Hive · Paimon · Hudi · JDBC)

**한 줄 정의**: 데이터 레이크 테이블을 원본으로 한 비동기 MV. 레이크 데이터를 StarRocks 내부 테이블 형태로 미리 계산해 두고, 레이크 테이블에 날린 쿼리를 MV로 리라이트한다.

**비유**: 멀리 있는 창고(S3의 Iceberg)에서 매번 물건을 꺼내지 말고, 자주 찾는 것만 **매장 진열대**(MV)에 옮겨 둔다. 다만 창고는 "물건이 바뀌었다"고 매장에 **전화해 주지 않는다** → 매장이 주기적으로 확인하러 가야 한다.

| 카탈로그 | 파티션 변경 감지(바뀐 파티션만 새로고침) |
|---|---|
| Hive | 됨 (메타데이터 캐시 주기 갱신 — FE `enable_background_refresh_connector_metadata`, 기본 10분 간격) |
| Iceberg | 됨 (v3.1.4+) |
| Paimon | 됨 (v3.2.1+) |
| JDBC | MySQL Range 파티션 테이블만 (v3.1.4+) |
| Hudi | **안 됨 → 매번 전체 새로고침** |

| 핵심 규칙 | |
|---|---|
| 새로고침 방식 | **`ON_CHANGE`(원본 변경 트리거) 불가 — 만들면 실패** → `SCHEDULE`(주기)·`MANUAL`만 |
| Iceberg partition transform | `identity`·`year`·`month`·`day`·`hour` → MV 파티션으로 따라감(v3.2.3+). 여러 컬럼 매핑에서 `day(ts)` ↔ `date_trunc('day', ts)` (v3.5+). **`bucket`·`truncate`는 불가** |
| 다단계 파티션 | 최상위 단계만 MV 파티션에 쓸 수 있음(`yyyyMMdd/hour`면 `yyyyMMdd`만) |
| 리라이트 | `force_external_table_query_rewrite` 기본 true(v3.2+), 단 **강한 일관성은 보장 안 함** |
| 증분 새로고침 | `refresh_mode = INCREMENTAL`(v4.1+) — Iceberg **append-only** 테이블만. 기본 `PCT` = 파티션 단위 |

```sql
-- Iceberg days(ts) 파티션 테이블 위 MV (보여주기용)
CREATE MATERIALIZED VIEW ice_mv
PARTITION BY (date_trunc('day', ts))
REFRESH SCHEDULE EVERY (INTERVAL 30 MINUTE)
AS SELECT * FROM iceberg_catalog.db.events;
```

!!! warning "함정"
    - "Iceberg 테이블에 쓰기가 들어오면 MV가 바로 따라오겠지" → 아니다. 주기 새로고침 간격만큼 낡는다. 기본 `checked`면 그 사이 쿼리는 낡은 파티션을 원본(Iceberg)에서 읽는다.
    - Iceberg를 `bucket(16, id)`로만 파티션했으면 파티션 MV로 대응시킬 수 없다 → 파티션 없는 MV(전체 새로고침)가 된다.

!!! tip "실무 비교 — Owl 스택"
    | | MySQL/Mongo → Debezium → MSK → **Iceberg** → ? |
    |---|---|
    | Snowflake | Iceberg 외부 테이블/카탈로그 연동 위에서 다시 적재·모델링(dbt) |
    | StarRocks | Iceberg 카탈로그를 그대로 조회 + 뜨거운 집계는 **파티션 MV**로 내부에 캐시. Iceberg `day(ts)` 파티션이면 MV가 그 날짜 파티션만 다시 계산 |

## 4. 파티션 TTL과 `force_mv` — 최근 것만 MV에

**한 줄 정의**: 파티션 TTL = MV에 **최근 파티션만 남기고** 오래된 MV 파티션은 자동 삭제하는 것(부분 물리화, partial materialization). 원본 테이블 데이터는 건드리지 않는다.

**비유**: 진열대에는 이번 달 신상품만 두고, 지난 시즌 물건은 진열대에서 치운다(창고에는 그대로 있음). 손님이 지난 시즌 물건을 찾으면 **창고(원본)**로 안내한다.

| 속성 | 버전 | 뜻 |
|---|---|---|
| `partition_ttl_number` | 이전부터 | 최근 N개 MV 파티션만 보존(기본 -1 = 전부) |
| `partition_ttl` | v3.1.5+ (권장) | 시간 범위로 보존. 예: `'2 MONTH'` |
| `partition_retention_condition` | v3.5+ | 파티션 컬럼과 상수로 된 식. 예: `'dt >= CURRENT_DATE() - INTERVAL 3 MONTH'` (List 파티션도 가능) |

```mermaid
flowchart TD
  Q["쿼리 (원본 테이블 대상)"] --> R{"요청 범위"}
  R -->|"TTL 안 · MV 파티션 최신"| M["MV에서 읽음"]
  R -->|"TTL 밖 (MV에서 지워짐)"| B["원본에서 읽음"]
  R -->|"일부는 안, 일부는 밖"| U["MV + 원본 Union 보충"]
```

**`query_rewrite_consistency = force_mv`** (v3.5+, `partition_retention_condition`과 짝)

| 상황 | `checked`(기본) | `force_mv` |
|---|---|---|
| TTL 안 파티션, 원본이 바뀌었는데 MV 아직 새로고침 전 | 그 파티션은 원본에서 읽음 | **그래도 MV로 답함**(신선도 조금 포기, 성능 안정) |
| TTL 밖 범위 | 원본에서 | MV와 원본을 **Union으로 보충** |
| `partition_retention_condition` 없이 `force_mv` | — | 원본이 바뀌어도 **항상 MV** 사용 |

!!! warning "함정"
    - TTL은 **MV 파티션**을 지운다. 원본 테이블의 오래된 파티션을 지우고 싶으면 원본 쪽 파티션 관리(동적 파티션 등)가 따로 필요하다.
    - `force_mv`는 "빠르고 안정적인 응답 > 몇 분의 신선도"인 대시보드용. 정산·정합성 쿼리에는 쓰지 않는다.

!!! tip "실무 비교"
    | | 최근 데이터만 가속 |
    |---|---|
    | Snowflake | 클러스터링·검색 최적화로 테이블 전체 가속, "최근만 MV" 개념은 없음 |
    | Iceberg | 스냅샷 만료(`expire_snapshots`)는 **이력**을 지우는 것이지 최근 파티션만 남기는 기능이 아님 |
    | StarRocks | MV에 최근 N개월만 두고, 오래된 범위는 원본으로 자동 라우팅 |

## 한눈에 요약

1. 파티션 MV는 **파티션 테이블 위에만**. 1:1, `date_trunc` Rollup(일→월), 여러 테이블(v3.3+)·여러 컬럼(v3.5+)으로 원본 파티션에 대응시킨다.
2. 새로고침은 원본 파티션 **데이터 버전 비교** → 바뀐 파티션만. `partition_refresh_number`(v3.3+ 기본 1)개씩 배치로.
3. 외부 카탈로그 MV는 `ON_CHANGE` X → **`SCHEDULE`·`MANUAL`**만. Hive·Iceberg(v3.1.4+)·Paimon은 파티션 감지, Hudi는 전체. Iceberg `bucket`·`truncate` transform은 대응 불가.
4. 파티션 TTL(`partition_ttl`, `partition_retention_condition`)은 **MV 파티션**만 지우고, TTL 밖 쿼리는 원본으로 간다.
5. `force_mv`(v3.5+)는 TTL 안이면 낡아도 MV로, 밖이면 MV+원본 Union.

## 출처

- [Create a partitioned materialized view](https://docs.starrocks.io/docs/using_starrocks/async_mv/use_cases/create_partitioned_materialized_view/)
- [Data lake query acceleration with materialized views](https://docs.starrocks.io/docs/using_starrocks/async_mv/use_cases/data_lake_query_acceleration_with_materialized_views/)
- [CREATE MATERIALIZED VIEW — properties](https://docs.starrocks.io/docs/sql-reference/sql-statements/materialized_view/CREATE_MATERIALIZED_VIEW/) (`partition_refresh_number`, `partition_refresh_strategy`, `partition_ttl`, `partition_retention_condition`, `query_rewrite_consistency`, `excluded_trigger_tables`, `refresh_mode`)
- (지난 자료) [S16b · 자동 쿼리 리라이트](S16b-mv-query-rewrite.md)

문제는 대화에서 풀어요.
