---
title: S14 쿼리 실행 구조·EXPLAIN·Query Profile·CBO 통계
unit: S14
learned: 2026-12-09
updated: 2026-12-09
---

# S14 쿼리 실행 구조 · EXPLAIN · Query Profile · CBO 통계

## 개요

쿼리가 FE에서 계획되고 BE에서 실행되는 구조, 계획을 미리 보는 EXPLAIN, 실제 실행 기록인 Query Profile, 계획 품질을 좌우하는 CBO 통계, 지표 → 처방 레시피. 학습자료: [S14 학습자료](../lessons/S14-query-plan-profile-cbo.md)

## 그림으로 보기

```mermaid
flowchart LR
  SQL["SQL"] --> P["Planning (FE)<br/>CBO가 통계로 비용 추정"]
  P --> S["Scheduling (FE)<br/>Fragment를 BE에 배분"]
  S --> E["Execution (BE)<br/>Pipeline 엔진"]
  P -. "미리 보기" .-> EX["EXPLAIN / EXPLAIN COSTS"]
  E -. "실행 기록" .-> PR["Query Profile / EXPLAIN ANALYZE"]
```

## 1. 실행 흐름과 계획의 층

**한 줄 정의**: Fragment(EXCHANGE 경계로 자른 계획 조각) → FragmentInstance(BE별 복사본) → Pipeline → PipelineDriver(코어별 복사본) → Operator.

**비유**: 설계팀(FE)이 공정도를 공장(BE)별로 나눠 보내고 각 공장의 라인(코어)이 동시에 돌린다.

| 층 | 뜻 | 기본 Profile |
|---|---|---|
| Fragment | EXCHANGE(데이터 이동) 경계로 자른 계획 조각 | 보임 |
| FragmentInstance | BE마다 도는 Fragment 복사본 | 합쳐짐 |
| Pipeline | 연산자 사슬 | 보임 |
| PipelineDriver | 코어마다 도는 Pipeline 복사본 | 합쳐짐 |
| Operator | SCAN·JOIN·AGG 등 | 보임 |

| 설정 | 기본값 | 뜻 |
|---|---|---|
| `pipeline_profile_level` | 1 | 1 = 3층(Fragment→Pipeline→Operator)으로 합침, 2 = 원래 구조 |

**함정**: "Fragment = BE 하나"가 아니다. BE별 복사본은 FragmentInstance.

**실무 연결**: Spark의 Stage(shuffle 경계) ↔ Fragment(EXCHANGE 경계), Task ↔ FragmentInstance/Driver.

**내가 헷갈렸던 점**
- 12-09 S1 ❌: Fragment 경계를 "BE 노드 하나마다"로 고름 → 정답은 EXCHANGE 지점. 변형(BE별 복사본 = FragmentInstance) ✅.

## 2. EXPLAIN

**한 줄 정의**: 실행 없이 FE가 만든 예상 계획을 보여준다. 아래(잎)에서 위(뿌리)로 읽는다.

**비유**: 출발 전 내비 예상 경로.

| 명령 | 보여주는 것 | 실행? |
|---|---|---|
| `EXPLAIN LOGICAL` | 단순 계획 + 예상 비용 | 아니오 |
| `EXPLAIN` / `VERBOSE` | 물리 계획 / 상세 | 아니오 |
| `EXPLAIN COSTS` | 연산자별 예상 비용·행 수 → 통계 문제 진단 | 아니오 |
| `EXPLAIN ANALYZE` | 실제 실행 + 실제 지표 | **예** (SELECT 결과 버림, 내부 테이블 INSERT는 abort → 데이터 안 들어감) |

| 계획에서 볼 것 | 의미 |
|---|---|
| `partitionRatio 3/365` | 파티션 프루닝 |
| `tabletRatio 192/192` | 버킷 프루닝 없음 |
| `predicate` | SCAN까지 내려간 조건 |
| `EXCHANGE(BROADCAST/SHUFFLE)` | 조인 데이터 이동(S15) |

**함정**: EXPLAIN의 행 수는 통계 기반 예상. EXPLAIN ANALYZE는 이름과 달리 진짜 실행한다(1시간 쿼리면 1시간).

**실무 연결**: Spark `df.explain("cost")` ≈ `EXPLAIN COSTS`.

**내가 헷갈렸던 점**
- 12-09 S3 ❌, 변형 V2 ❌: INSERT에 EXPLAIN ANALYZE → "실행 안 하고 예상만"(S3), "EXPLAIN만으로 실제 지표"(V2)를 고름. 정답: **EXPLAIN ANALYZE는 실제로 실행해 지표를 보여주고, 내부 테이블 INSERT는 트랜잭션을 abort해 데이터가 남지 않는다.** 그냥 EXPLAIN은 실행하지 않으므로 실제 지표가 없다. (weak)

## 3. CBO와 통계 수집

**한 줄 정의**: CBO는 통계로 비용을 추정해 가장 싼 물리 계획을 고른다.

**비유**: 교통 정보(통계)로 경로를 고르는 택시 기사.

| 통계 | 자동? | 비고 |
|---|---|---|
| 기본(row_count, ndv, null, min/max) | 내부 테이블 자동 | 10분마다 확인(`statistic_collect_interval_sec`), 건강도 < 0.8이면 수집, 큰 테이블 12시간 간격 |
| 히스토그램(v2.4+) | 수동 | 쏠리고 자주 필터하는 컬럼 |
| 다중 컬럼 NDV(v3.5+) | 수동 | 연관된 컬럼 조합 |
| 외부 테이블(v3.2+) | 백그라운드 기본 없음 | `CREATE ANALYZE` 또는 v3.4+ 쿼리 트리거, StarRocks `_statistics_`에만 저장 |

**함정**: 대량 적재 직후 큰 테이블 통계는 몇 시간 낡아 있을 수 있다.

**실무 연결**: Iceberg 매니페스트 통계를 StarRocks가 갱신하지 않는다 — 통계는 StarRocks 쪽에만.

**내가 헷갈렸던 점**
- (없음 — 12-09 S5·S6 ✅)

## 4. Query Profile

**한 줄 정의**: 실제 실행 기록(시간·행 수·메모리·연산자 지표).

| 설정 | 기본값 | 뜻 |
|---|---|---|
| `enable_profile` | false | 모든 쿼리 기록(운영 전역 상시 비추) |
| `big_query_profile_threshold` | 30s(v3.3.12·v3.4.2·v3.5.0+) | 느린 쿼리만 기록 |
| `runtime_profile_report_interval` | 10초 | 실행 중 보고 |

꺼내기: `SHOW PROFILELIST` → `ANALYZE PROFILE FROM '<id>'`, `get_query_profile()`, FE 웹 UI.

**실무 연결**: Snowflake Query Profile의 Most Expensive Nodes ≈ ANALYZE PROFILE의 빨강/분홍.

**내가 헷갈렸던 점**
- 12-09 저녁 Q3 ❌: BE별 Instance를 펼쳐 보려는데 `enable_profile`을 고름 → `enable_profile`·`big_query_profile_threshold`는 **남길지**, `pipeline_profile_level`(1 합침 / 2 펼침)은 **어떻게 보여줄지**. 변형 V1 ✅.

## 5. 지표와 튜닝 레시피

**한 줄 정의**: 전체 메모리·spill → 가장 느린 연산자 → 신호 지표 → 처방.

| 지표 | 경험칙/해석 |
|---|---|
| `QueryPeakMemoryUsagePerNode` | 80% 미만 |
| `QuerySpillBytes` | 1GB 미만 |
| `RawRowsRead` ≫ `RowsRead` + `PushdownPredicates` 0 | pushdown 실패 → 단순 비교·인덱스 |
| BE별 연산자 시간 편차 큼 | skew |
| BROADCAST인데 `BytesSent` 거대 | 통계 의심 → ANALYZE 먼저 |

**함정**: 평균만 보면 skew를 놓친다.

**내가 헷갈렸던 점**
- 12-09 저녁 Q4·V2 모름: Pipeline 시간 3분할 — **ActiveTime 큼 = 범인(계산 중)**, **PendingTime 큼 = 앞·뒤를 기다리는 피해자**(입력 없음·출력 꽉 참·선행 조건), **ScheduleTime = 코어 대기**. JOIN Active 큼 + 뒤 AGGREGATE Pending 큼 → 병목은 JOIN.

## 관련 노트

- [S4 파티션·버킷·정렬 키](s04-partition-bucket-sortkey.md)
- [S5 타입·인덱스](s05-types-indexes.md)

## 출처

- https://docs.starrocks.io/docs/best_practices/query_tuning/query_plan_intro/
- https://docs.starrocks.io/docs/best_practices/query_tuning/query_planning/
- https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_overview/
- https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_text_based_analysis/
- https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_operator_metrics/
- https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_tuning_recipes/
- https://docs.starrocks.io/docs/using_starrocks/Cost_based_optimizer/
