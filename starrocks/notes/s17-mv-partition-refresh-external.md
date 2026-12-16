---
title: S17 비동기 MV 심화 — 파티션 새로고침·외부 카탈로그·파티션 TTL
unit: S17
learned: 2026-12-17
updated: 2026-12-17
---

# S17 비동기 MV 심화 — 파티션 새로고침·외부 카탈로그·파티션 TTL

## 개요

파티션 MV는 MV 파티션을 원본 파티션에 대응시켜, **바뀐 파티션만** 다시 계산하고 **최근 파티션만** MV에 남긴다. 외부 카탈로그(Iceberg 등) 위 MV는 변경 알림이 없어서 주기·수동 새로고침만 된다. 학습자료: [S17 학습자료](../lessons/S17-mv-partition-refresh-external.md)

## 그림으로 보기

```mermaid
flowchart LR
  subgraph SRC["원본 (일 파티션)"]
    P1["12-14"]
    P2["12-15 ✏️"]
  end
  subgraph MV["파티션 MV"]
    M1["12-14"]
    M2["12-15 🔄"]
  end
  P1 --- M1
  P2 -->|"데이터 버전 바뀜 → 이 파티션만"| M2
  OLD["TTL 밖 MV 파티션"] -.->|"자동 삭제(원본은 그대로)"| X["🗑️"]
```

## 1. 파티션 MV — 원본과 줄 맞추기

- 한 줄 정의: `PARTITION BY`로 MV 파티션을 원본 파티션 키에 대응시킨 비동기 MV. **파티션 테이블 위에만** 만들 수 있다.
- 비유: 일기장(하루 한 장)과 요약 노트 — 하루 한 장씩도, 한 달치 한 장도 OK. 어느 장을 고칠지 바로 안다.

| 방식 | PARTITION BY | 버전 |
|---|---|---|
| 1:1 | `dt` | — |
| 문자열 날짜 | `str2date(dt, '%Y-%m-%d')` | — |
| 더 크게 묶기 | `date_trunc('month', dt)` (일→월) | — |
| 여러 원본 테이블 | 파티션 키 타입이 같으면 정렬 | v3.3+ |
| 여러 파티션 컬럼 | `PARTITION BY (c1, c2)` | v3.5+ |

- 함정: 원본보다 **잘게** 나눌 수 없다. 내부 테이블 원본은 Range 파티션이 연속이어야 한다.

## 2. 파티션 단위 새로고침

- 새로고침 때 원본 파티션별 **데이터 버전**을 비교 → 바뀐 파티션에 대응하는 MV 파티션만 `INSERT OVERWRITE`.

| 속성 | 기본값 | 뜻 |
|---|---|---|
| `partition_refresh_number` | 1 (v3.3+, 이전 -1) | **한 번에 처리할 최대 파티션 수**. 넘으면 오래된 파티션부터 배치로 차례로. 한 배치 실패 시 다음 배치 안 만듦. 동시 실행 수가 아님 |
| `partition_refresh_strategy` | `adaptive`(v4.1+), 이전 `strict` | 데이터 양 보고 배치 크기 자동 조절 |
| `auto_refresh_partitions_limit` | -1 | 최근 N개 파티션만 새로고침 |
| `excluded_trigger_tables` | 빈 값 | 이 테이블 적재는 새로고침 트리거 안 함(자주 바뀌는 차원 테이블) |

- 실무 연결: Iceberg dynamic partition overwrite와 비슷 — 차이는 덮을 파티션을 DB가 버전 비교로 스스로 고른다는 것. dbt incremental은 직접 필터를 써야 함.

## 3. 외부 카탈로그 위 MV

| 카탈로그 | 바뀐 파티션만 새로고침 |
|---|---|
| Hive | 됨(메타데이터 캐시 주기 갱신) |
| Iceberg | 됨(v3.1.4+) |
| Paimon | 됨(v3.2.1+) |
| JDBC | MySQL Range 파티션만(v3.1.4+) |
| Hudi | 안 됨 → 전체 새로고침 |

- **`ON_CHANGE` 불가**(외부 시스템이 변경을 알려 주지 않음) → `SCHEDULE`·`MANUAL`만.
- Iceberg transform: identity·year·month·day·hour는 대응(v3.2.3+), **bucket·truncate 불가**.
- `refresh_mode = INCREMENTAL`(v4.1+)은 Iceberg append-only만.

## 4. 파티션 TTL과 force_mv

| 속성 | 버전 | 뜻 |
|---|---|---|
| `partition_ttl_number` | 이전부터 | 최근 N개 MV 파티션만 |
| `partition_ttl` | v3.1.5+ | 시간 범위(`'3 MONTH'`) |
| `partition_retention_condition` | v3.5+ | 파티션 컬럼 식 |

- TTL은 **MV 파티션만** 지운다(부분 물리화). 원본은 그대로.
- `force_mv`(v3.5+): TTL 안은 낡아도 MV로 답하고, TTL 밖은 MV + 원본 **Union 보충**. 대시보드용, 정산에는 X.

## 내가 헷갈렸던 점

- (12-17 Q3 ❌) `partition_refresh_number`를 "동시에 도는 새로고침 태스크 수"로 고름. 정답: 한 번에 처리할 최대 파티션 수(배치 크기). 변형 V1 ✅(365개·값 30 → 오래된 것부터 30개씩 약 13번).

## 관련 노트

- [S16a 동기·비동기 MV](s16a-mv-sync-async.md) · [S16b 쿼리 리라이트(Union·일관성)](s16b-mv-query-rewrite.md) · [S4 파티션·버킷](s04-partition-bucket-sortkey.md)

## 출처

- https://docs.starrocks.io/docs/using_starrocks/async_mv/use_cases/create_partitioned_materialized_view/
- https://docs.starrocks.io/docs/using_starrocks/async_mv/use_cases/data_lake_query_acceleration_with_materialized_views/
- https://docs.starrocks.io/docs/sql-reference/sql-statements/materialized_view/CREATE_MATERIALIZED_VIEW/
