---
title: S16a 동기 MV(Rollup)·비동기 MV
unit: S16a
learned: 2026-12-13
updated: 2026-12-13
---

# S16a 동기 MV(Rollup) · 비동기 MV (+ Rejected records)

## 개요

미리 계산해 두고 다시 계산하지 않는 두 가지 MV. 동기 MV는 원본 테이블 하나에 붙는 미리 집계한 인덱스, 비동기 MV는 새로고침 때만 다시 계산하는 진짜 테이블. 자동 쿼리 리라이트는 S16b. 학습자료: [S16 학습자료](../lessons/S16-materialized-views-rewrite.md) (1~3절 + 보충)

## 그림으로 보기

```mermaid
flowchart LR
  subgraph SYNC["동기 MV (Rollup)"]
    L["적재 1건"] --> T["원본 테이블"]
    L --> R["Rollup 인덱스"]
  end
  subgraph ASYNC["비동기 MV"]
    B1["내부 테이블"] & B2["Iceberg 등 외부 테이블"] --> J["JOIN·집계 SQL"]
    J -->|"새로고침 때만<br/>(INSERT OVERWRITE task)"| M["물리 테이블"]
  end
```

## 1. 동기 MV vs 비동기 MV

**한 줄 정의**: 동기 MV = 원본 적재와 같은 트랜잭션에서 갱신되는 인덱스 / 비동기 MV = 정해진 때 새로고침되는 물리 테이블(v2.4+).

**비유**: 동기 MV는 영수증을 받을 때마다 바로 적는 합계 장부, 비동기 MV는 정해진 시간에 다시 정리하는 보고서.

| | 동기 MV | 비동기 MV |
|---|---|---|
| 갱신 | 적재와 같은 트랜잭션(항상 최신) | ON_CHANGE / SCHEDULE / MANUAL |
| 원본 | 내부 테이블 1개(Duplicate·Aggregate) | 여러 테이블·외부 카탈로그(v2.5)·MV(중첩, v2.5)·뷰(v3.1) |
| JOIN | 불가 | 가능 |
| 직접 조회 | `[_SYNC_MV_]` 필요 | 그냥 SELECT |

**동기 MV 제약**: JOIN 불가, `SUM(a+b)`(함수 1개 ← 컬럼 2개) 불가, `SUM(a), MIN(a)`(컬럼 1개 → 함수 2개) 불가, GROUP BY 없는 집계 불가. count(distinct) → `bitmap_union(to_bitmap(x))`, ndv → `hll_union(hll_hash(x))`.

**함정**: 동기 MV n개면 적재가 테이블 n+1개에 쓰는 만큼 느려짐. MV가 쓰는 컬럼은 바로 DROP COLUMN 불가.

**실무 연결**: Snowflake MV(단일 테이블, 백그라운드 유지)와 비슷하지만 StarRocks 동기 MV는 적재 트랜잭션 안. 비동기 MV는 dbt table 모델·Snowflake Dynamic Table과 목적이 비슷하고, 차이는 자동 쿼리 리라이트(S16b).

**내가 헷갈렸던 점**
- (12-13 자료 Q3 모름) 비동기 MV만 되는 것 = 조인·외부 카탈로그·중첩. "적재 때 같이 갱신돼 항상 최신"은 동기 MV 쪽. 변형(중첩 MV) ✅
- (12-13) "한 컬럼에 집계 함수 여러 개"가 행 아니냐고 질문 → 컬럼 맞음. 동기 MV는 Aggregate 테이블처럼 값 컬럼마다 집계 방식이 하나(이유는 추정, 문서엔 없음).

## 2. 비동기 MV 새로고침

**한 줄 정의**: "언제 처음 채우나"(IMMEDIATE 기본 / DEFERRED) × "그 다음엔"(ON_CHANGE / SCHEDULE / MANUAL) 두 축.

| 방식 | 쓰임 | 메모 |
|---|---|---|
| ON_CHANGE | 내부 테이블 변경 즉시 반영 | 외부 카탈로그면 생성 실패 |
| SCHEDULE … EVERY | 주기 배치 | EVERY 기본 10 MINUTE, 외부 카탈로그 OK |
| MANUAL | Airflow 등이 호출 | `WITH SYNC MODE`(v3.1+) |

| 그 밖에 | 내용 |
|---|---|
| 필수 | DISTRIBUTED BY · REFRESH 중 최소 하나 |
| 정체 | INSERT OVERWRITE task → information_schema.tasks / task_runs |
| 자원 | resource group default_mv_wg |
| 중첩 | 제한 없음, 3단 이하 권장 |

**함정**: MANUAL만 지정해도 기본 IMMEDIATE라 만들 때 1회 새로고침 → 무거우면 DEFERRED. 파티션 없는 MV는 전체 새로고침(파티션 MV는 S17).

## 보충 · Rejected records

**한 줄 정의**: max_filter_ratio로 걸러진 행을 `_statistics_.rejected_records`에 남겨 보고 고쳐 다시 넣는 기능(Kafka Connect DLQ와 같은 역할).

| 켜는 법(기본 꺼짐) | |
|---|---|
| BE | `enable_rejected_record_sync = true` |
| 세션·작업 속성 | `log_rejected_record_num` = 양수 또는 -1 |
| 보존 | 일 파티션, 기본 7일(FE `rejected_records_retained_days`) |

지원 버전은 문서에 없어 단정하지 않음.

## 관련 노트

- [S3 테이블 타입](s03-table-types.md) · [S7 적재](s07-loading.md) · [S12 strict mode](s12-unload-strict-json.md) · [S14 실행 계획](s14-query-plan-profile-cbo.md)

## 출처

- [Synchronous materialized view](https://docs.starrocks.io/docs/using_starrocks/Materialized_view-single_table/)
- [Asynchronous materialized views](https://docs.starrocks.io/docs/using_starrocks/async_mv/Materialized_view/)
- [Rejected records](https://docs.starrocks.io/docs/loading/loading_introduction/rejected_records/)
