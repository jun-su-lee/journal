# S16b · 비동기 MV 자동 쿼리 리라이트

**오늘 목표**

1. 옵티마이저가 원본 테이블 쿼리를 MV로 바꿔 읽는 두 관문(모양·신선도)을 안다
2. Aggregation Rollup·Join·Union 리라이트가 "어떤 MV로 어떤 쿼리를" 받아 주는지 구분한다
3. `query_rewrite_consistency`·`mv_rewrite_staleness_second`로 신선도 허용 폭을 정하는 법을 안다

**지난 단원과 연결**: S16a에서 비동기 MV를 *만들고 새로고침*했다. 오늘은 사용자가 MV 이름을 몰라도 **원본 테이블에 날린 쿼리가 MV를 타게 되는** 과정이다.

## 큰 그림

```mermaid
flowchart TD
  Q["사용자 쿼리<br/>(원본 테이블 대상)"] --> S{"관문 1. 모양<br/>MV로 같은 답을 만들 수 있나?"}
  S -->|"아니오"| B["원본 테이블로 실행"]
  S -->|"예 (그대로·Rollup·Join·Union)"| F{"관문 2. 신선도<br/>query_rewrite_consistency"}
  F -->|"낡음 (checked)"| B
  F -->|"최신 / 허용 범위 안 / loose"| M["MV로 실행<br/>EXPLAIN의 TABLE: MV 이름"]
```

| 한 줄 요약 | |
|---|---|
| 누가 바꾸나 | 옵티마이저(CBO)가 계획 단계에서 자동으로. SQL은 그대로 |
| 기본 알고리즘 | **SPJG** = Select·Project·Join·Group by 모양의 MV를 쿼리와 맞춰 봄 |
| 확인 | `EXPLAIN` → `OlapScanNode`의 `TABLE:` 에 MV 이름이 보이면 리라이트됨 |
| 전체 스위치 | 세션 변수 `enable_materialized_view_rewrite`(기본 true) |

---

## 1. 리라이트의 기본 — SPJG와 확인 방법

**한 줄 정의**: Query Rewrite(쿼리 리라이트) = 원본 테이블 쿼리를 "미리 계산해 둔 MV를 읽는 쿼리"로 옵티마이저가 투명하게 바꾸는 것.

**비유**: 손님이 "영수증을 다 더해 주세요"라고 해도, 점원이 **최신 합계 장부**를 갖고 있으면 장부를 보고 답한다. 손님은 장부의 존재를 몰라도 된다.

| 리라이트 종류 | 무엇을 비교 | 버전 |
|---|---|---|
| SPJG 리라이트(기본) | 쿼리와 MV의 Scan·Join·Filter·Group by **의미**를 맞춰 봄 | 비동기 MV 기본 기능 |
| View 기반 MV 리라이트 | 뷰 위에 만든 MV로 그 뷰를 조회하는 쿼리를 받음 | v3.1+, 복잡한 중첩 뷰 개선 v3.3+ |
| Text-based 리라이트 | 쿼리(또는 서브쿼리)와 MV 정의의 **구문 트리**가 같으면 바꿈. Window·LIMIT·UNION·CTE도 OK | v3.3+, 기본 켜짐 |

**리라이트가 안 되는 경우 (문서 Limitations)**

- 쿼리에 비결정 함수(`rand`·`random`·`uuid`·`sleep`)나 윈도 함수
- MV 정의에 `LIMIT`·`ORDER BY`·`UNION`·`EXCEPT`·`INTERSECT`·`GROUPING SETS`·`WITH CUBE/ROLLUP`
- JDBC 카탈로그 위 MV
- 외부 카탈로그 MV는 리라이트는 되지만 강한 일관성 보장 X

```sql
-- 확인은 EXPLAIN 한 번
EXPLAIN SELECT order_id, SUM(goods.price) FROM order_list JOIN goods ON ... GROUP BY order_id;
--   0:OlapScanNode
--      TABLE: order_mv      ← 원본이 아니라 MV를 읽는다 = 리라이트 성공
```

!!! warning "함정"
    "MV를 만들었는데 안 빨라졌다" → 먼저 EXPLAIN. 원인은 거의 둘이다: ① 모양이 안 맞음(MV에 없는 컬럼·MV보다 더 잘게 GROUP BY) ② MV가 낡아서 신선도 관문에서 탈락(4절).

!!! tip "실무 비교"
    | | 원본 쿼리를 MV로 자동 전환? |
    |---|---|
    | Snowflake MV | 예(옵티마이저가 MV 사용 가능) |
    | Snowflake Dynamic Table · dbt 모델 | 아니오 — 그 테이블 이름으로 직접 조회해야 함 |
    | StarRocks 비동기 MV | 예(SPJG·Text-based) |

## 2. Aggregation 리라이트 — 잘게 집계한 MV로 크게 집계

**한 줄 정의**: Aggregation Rollup = `GROUP BY a, b`로 만든 MV를 다시 묶어 `GROUP BY a` 쿼리에 답하는 것.

**비유**: "매장×날짜별 매출 장부"가 있으면 "매장별 매출"은 장부의 날짜 줄을 더하기만 하면 된다. 반대로 "매장×날짜×시간별"은 장부에 시간이 없어서 못 만든다.

```mermaid
flowchart LR
  MV["MV<br/>GROUP BY store, day<br/>SUM(amount)"] -->|"day 줄을 다시 SUM"| OK["쿼리 GROUP BY store ✅"]
  MV -.->|"MV에 hour 없음"| NO["쿼리 GROUP BY store, day, hour ❌<br/>→ 원본으로"]
```

다시 합칠 수 있는 함수만 Rollup이 된다. 문서의 대응표(요약):

| 쿼리에 쓴 함수 | MV에 넣어 둬야 하는 함수 |
|---|---|
| `sum` / `count` / `min` / `max` | 같은 함수 |
| `avg` | **`sum`과 `count`** (평균끼리는 다시 평균 낼 수 없음) |
| `count(distinct)`·`bitmap_union_count` | `bitmap_union` |
| `ndv`·`approx_count_distinct` | `hll_union` |
| `percentile_approx` | `percentile_union` |

!!! warning "함정"
    MV에 `count(distinct user_id)`를 넣으면 **같은 GROUP BY 쿼리만** 받는다. 더 크게 묶는 Rollup을 원하면 MV에 `bitmap_union(to_bitmap(user_id))`를 넣어야 한다(날짜별 고유 사용자 수를 더하면 중복이 생기기 때문).

!!! tip "실무 비교"
    dbt에서 일별 집계 모델 위에 월별 모델을 만들 때 "고유 사용자 수는 일별 값을 더하면 안 된다"는 같은 문제를 겪는다. StarRocks는 bitmap/HLL 상태를 MV에 저장해서 이 문제를 푼다(Snowflake의 `HLL_ACCUMULATE`/`HLL_COMBINE`과 같은 발상).

## 3. Join·Union 리라이트 — 조인과 범위가 달라도 받아 주기

**Join 리라이트** — 쿼리와 MV의 조인 테이블 집합이 달라도 되는 경우:

| 유형 | 테이블 관계 | 예 | 조건 |
|---|---|---|---|
| 그대로 | 쿼리 = MV | A⋈B = A⋈B | — |
| **Query Delta Join** | 쿼리가 MV보다 **많음** | MV: A⋈B / 쿼리: A⋈B⋈C | MV를 읽고 C만 추가로 조인 |
| **View Delta Join** | 쿼리가 MV보다 **적음** | MV: 팩트⋈차원 전부(넓은 테이블) / 쿼리: 팩트⋈차원1 | MV에만 있는 조인이 행 수를 안 바꾸는 1:1 조인이어야 → `unique_constraints`·`foreign_key_constraints` 속성으로 알려 줌 |
| Join Derivability | 조인 **종류**가 다름 | MV: LEFT JOIN / 쿼리: INNER JOIN | MV 결과에서 걸러 쿼리 결과를 만들 수 있을 때 |

**Union 리라이트** — MV가 쿼리 범위의 **일부만** 갖고 있을 때, 있는 부분은 MV에서·없는 부분은 원본에서 읽어 UNION으로 합친다.

```mermaid
flowchart LR
  Q["쿼리: 전체 범위"] --> MV["MV<br/>(WHERE k &lt; 300 부분)"]
  Q --> BASE["원본<br/>(k &gt;= 300 나머지)"]
  MV --> U["UNION 후 집계"]
  BASE --> U
```

| 종류 | MV가 가진 범위 | 원본에서 보충하는 것 |
|---|---|---|
| Predicate Union | MV 정의의 WHERE 범위 | WHERE 밖 데이터 |
| Partition Union | 새로고침된 파티션 | MV에 아직 없는 새 파티션 |

스위치: 세션 변수 `enable_materialized_view_union_rewrite`(기본 true). 중첩 MV는 `nested_mv_rewrite_max_level`(기본 3)단까지 리라이트에 쓴다.

!!! warning "함정"
    View Delta Join에서 "MV에만 있는 조인"이 행을 늘리거나 줄이면(1:N, 매칭 없는 INNER) 결과가 달라지므로 리라이트되지 않는다. 그래서 PK/FK 관계를 제약 속성으로 알려 줘야 한다 — S15 조인 테이블 프루닝에서 UK/FK가 필요했던 것과 같은 이유.

!!! tip "실무 비교"
    Union 리라이트 + MV 파티션 TTL = "최근(핫) 데이터는 MV, 오래된(콜드) 데이터는 원본" 분리. Iceberg 위에 최근 3개월만 MV로 두는 설계가 대표적이다(S17에서 자세히).

## 4. 신선도 관문 — `query_rewrite_consistency`

**한 줄 정의**: 모양이 맞아도 MV가 원본보다 낡았으면 쓸지 말지를 정하는 MV 속성(v3.2+).

**비유**: 장부가 어제 마감 이후 영수증을 반영 못 했으면, 꼼꼼한 점원(`checked`)은 장부를 안 쓰고 영수증을 직접 더한다. 바쁜 점원(`loose`)은 그냥 장부를 본다.

| 값 | 동작 |
|---|---|
| `checked` (**기본**) | MV가 원본과 일치할 때만 리라이트 → 결과가 원본 쿼리와 같음(내부 테이블 기준 강한 일관성). `mv_rewrite_staleness_second`가 있으면 허용 범위 안이면 OK |
| `loose` | 신선도 검사 없이 리라이트 |
| `disable` | 이 MV는 자동 리라이트에 안 씀 |
| `force_mv` (v3.5+) | 파티션 TTL(`partition_retention_condition`)과 함께 쓰는 모드 — S17 |

```mermaid
sequenceDiagram
  participant T as 원본 테이블
  participant MV as MV
  participant O as 옵티마이저
  MV->>MV: 10:00 전체 새로고침
  T->>T: 10:20 새 데이터 적재
  O->>O: 10:30 쿼리 도착 (checked)
  Note over O: staleness 없음 → MV 낡음 → 원본으로
  Note over O: staleness_second=3600 → 간격 20분 ≤ 1시간 → MV로
```

| 관련 손잡이 | 기본값 | 뜻 |
|---|---|---|
| MV 속성 `mv_rewrite_staleness_second` (v3.0+) | 없음 | **원본 최신 변경 시각**과 MV의 마지막 전체 새로고침 사이 간격이 이 초 이하면 낡아도 리라이트 |
| MV 속성 `enable_query_rewrite` (v3.3+) | `default` | `false`면 이 MV는 리라이트 제외(MV가 너무 많아 옵티마이저가 느릴 때) |
| MV 속성 `force_external_table_query_rewrite` | true (v3.2+) | 외부 카탈로그 MV의 리라이트 허용 |

!!! warning "함정"
    - `mv_rewrite_staleness_second`는 "현재 시각"과 비교하지 않는다. 원본이 안 바뀌었으면 며칠이 지나도 신선한 것으로 본다.
    - 일부 파티션만 새로고침(`REFRESH ... PARTITION START ... END`, `auto_refresh_partitions_limit`)은 신선도 기준점을 갱신하지 않는다.
    - MV 새로고침이 불량 행을 버리게 돼 있으면(`session.insert_max_filter_ratio` > 0 등) 리라이트된 쿼리 결과에서도 그 행이 빠진다 → 완전성이 중요하면 `enable_query_rewrite = false`.

!!! tip "실무 비교"
    | | 신선도 |
    |---|---|
    | Snowflake MV | 항상 최신 결과(유지가 뒤처지면 원본으로 보충) |
    | Snowflake Dynamic Table | `TARGET_LAG`만큼 늦을 수 있음 — 사용자가 직접 조회 |
    | StarRocks MV | `checked`면 낡은 MV는 안 씀, `staleness_second`로 허용 폭, `loose`면 검사 없음 |

## 한눈에 요약

1. 리라이트 = 옵티마이저가 원본 쿼리를 MV 쿼리로 자동 변환. 관문은 **모양(SPJG)** → **신선도**.
2. Aggregation Rollup: 잘게 집계한 MV → 크게 집계한 쿼리 OK, 반대는 X. `avg`는 MV에 `sum`+`count`, 고유 수는 `bitmap_union`/`hll_union`.
3. Join: 쿼리가 더 많으면 Query Delta, 더 적으면 View Delta(1:1 조인·UK/FK 제약 필요).
4. Union: MV에 없는 범위·파티션은 원본에서 읽어 UNION으로 보충.
5. `query_rewrite_consistency` 기본 `checked` = 낡은 MV는 안 씀, `mv_rewrite_staleness_second`로 허용 폭. 확인은 EXPLAIN의 `TABLE:`.

## 출처

- [Query rewrite with materialized views](https://docs.starrocks.io/docs/using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views/)
- [CREATE MATERIALIZED VIEW — properties](https://docs.starrocks.io/docs/sql-reference/sql-statements/materialized_view/CREATE_MATERIALIZED_VIEW/)
- [Feature support of asynchronous materialized views](https://docs.starrocks.io/docs/using_starrocks/async_mv/feature-support-asynchronous-materialized-views/)
- (지난 자료) [S16 · 동기 MV · 비동기 MV](S16-materialized-views-rewrite.md)

문제는 대화에서 풀어요.
