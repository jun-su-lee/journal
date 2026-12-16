---
title: S16b 비동기 MV 자동 쿼리 리라이트
unit: S16b
learned: 2026-12-15
updated: 2026-12-17
---

# S16b 비동기 MV 자동 쿼리 리라이트

## 개요

원본 테이블에 날린 쿼리를 옵티마이저(CBO)가 MV를 읽는 쿼리로 자동으로 바꾸는 기능. 관문은 둘 — **모양(SPJG)** 과 **신선도(`query_rewrite_consistency`)**. 학습자료: [S16b 학습자료](../lessons/S16b-mv-query-rewrite.md)

## 그림으로 보기

```mermaid
flowchart TD
  Q["원본 테이블 쿼리"] --> S{"모양: MV로 같은 답?"}
  S -->|"아니오"| B["원본으로 실행"]
  S -->|"예 (그대로·Rollup·Join·Union)"| F{"신선도 (checked 기본)"}
  F -->|"낡음"| B
  F -->|"최신 / staleness 안 / loose"| M["MV로 실행 (EXPLAIN TABLE: MV 이름)"]
```

## 1. 리라이트 기본 — SPJG와 확인

- **한 줄 정의**: SPJG = Select·Project·Join·Group by 모양을 쿼리와 MV에서 맞춰 보는 기본 알고리즘. Text-based 리라이트(v3.3+)는 구문 트리가 같으면 바꿈.
- **비유**: 손님은 몰라도 점원이 최신 합계 장부로 답한다.
- **확인**: `EXPLAIN` → 스캔 노드 `TABLE:` 에 MV 이름. 전체 스위치 `enable_materialized_view_rewrite`(기본 true).
- **안 되는 경우**: 비결정 함수·윈도 함수 쿼리, MV 정의에 LIMIT·ORDER BY·UNION 등, JDBC 카탈로그 MV.

## 2. Aggregation Rollup

| 쿼리 함수 | MV에 둘 것 |
|---|---|
| sum·count·min·max | 같은 함수 |
| avg | **sum + count** |
| count(distinct) | bitmap_union |
| ndv·approx_count_distinct | hll_union |

- 잘게 집계한 MV → 크게 집계한 쿼리 OK, 반대(MV에 없는 차원 추가)는 X.
- **함정**: 평균의 평균 ≠ 평균. 고유 수는 더하면 중복.

## 3. Join·Union 리라이트

| 유형 | 관계 | 조건 |
|---|---|---|
| Query Delta Join | 쿼리 테이블 > MV | MV 읽고 나머지만 조인 |
| View Delta Join | 쿼리 테이블 < MV | 빠지는 조인이 1:1 → unique/foreign_key_constraints |
| Predicate Union | MV가 WHERE로 일부만 | 나머지는 원본에서 UNION |
| Partition Union | 새로고침 안 된 파티션 | 원본에서 보충 |

## 4. 신선도 — `query_rewrite_consistency` (v3.2+)

| 값 | 동작 |
|---|---|
| `checked`(기본) | 원본과 일치하는 MV만 → 낡으면 원본으로 |
| `loose` | 검사 없이 리라이트 |
| `disable` | 리라이트 안 씀 |
| `force_mv`(v3.5+) | 파티션 TTL과 함께(S17) |

- `mv_rewrite_staleness_second`(MV 속성): 원본 최신 변경 시각과 MV 마지막 새로고침 간격이 이 초 이하면 낡아도 리라이트. 현재 시각과 비교하지 않음.
- 쿼리가 MV 새로고침을 일으키지는 않는다.

## 실무 연결

- Snowflake MV도 자동 사용, Dynamic Table·dbt 모델은 직접 조회해야 함.
- Union 리라이트 + 파티션 TTL = 핫 데이터는 MV, 콜드는 원본(Iceberg 위 최근 몇 달 MV).

## 내가 헷갈렸던 점

- (12-15 Q2 ❌) checked + staleness 없음 + 원본 새 적재 → "낡은 MV 그대로 씀"을 고름. 정답: MV 탈락 → 원본 실행. 낡은 MV를 쓰려면 staleness_second 또는 loose. 변형 V1 ✅(staleness 600).
- (12-15 Q3 ❌) avg Rollup에 avg를 그대로 둔다고 고름. 정답: sum + count. 변형 V2 ✅(max는 다시 max로 Rollup 가능).
- (12-17 Q7 모름) checked 상태에서 원본이 바뀐 직후 쿼리 → 정답: MV 탈락 → 원본 실행(쿼리가 새로고침을 일으키지 않음). 변형 V2 ✅(5분 지연 허용 = mv_rewrite_staleness_second=300).
- (12-17 Q8 ❌) 고유 수 Rollup에 COUNT(DISTINCT)를 그대로 둔다고 고름. 정답: bitmap_union(to_bitmap(user_id)) — 고유 수끼리는 더할 수 없음. 변형 V3 ✅.

## 관련 노트

- [S16a 동기·비동기 MV](s16a-mv-sync-async.md) · [S15 조인 전략(테이블 프루닝 UK/FK)](s15-join-strategies-runtime-filter-hints.md) · [S14 실행 계획](s14-query-plan-profile-cbo.md)

## 출처

- https://docs.starrocks.io/docs/using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views/
- https://docs.starrocks.io/docs/sql-reference/sql-statements/materialized_view/CREATE_MATERIALIZED_VIEW/
