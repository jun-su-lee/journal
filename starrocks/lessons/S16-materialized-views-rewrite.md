# S16 · 동기 MV(Rollup) · 비동기 MV · 자동 쿼리 리라이트

**오늘 목표**

1. **동기 MV**(Rollup)와 **비동기 MV**가 "언제 갱신되나 · 무엇으로 만들 수 있나 · 어디에 저장되나"에서 어떻게 다른지 표로 구분한다.
2. 비동기 MV의 새로고침 3가지(ON_CHANGE · SCHEDULE · MANUAL)와 "언제 처음 채우나"(IMMEDIATE · DEFERRED)를 안다.
3. **자동 쿼리 리라이트**: 사용자가 원본 테이블에 쿼리해도 옵티마이저가 MV로 바꿔 읽는 원리와, MV가 **낡았을 때 쓰지 않는 규칙**을 안다.

!!! note "분량 조정 (12-13)"
    이 페이지는 둘로 나눠 배운다. **S16a = 1~3절 + 보충**(지금 문제), **S16b = 4절 자동 쿼리 리라이트**(다음 아침 따로 짧은 자료로 다시 설명). 4절은 지금 건너뛰어도 된다.

> 지난 단원과의 연결: S15까지는 "조인·스캔을 **빨리** 하는 법"이었다. 오늘은 "아예 **미리 계산해 두고** 다시 계산하지 않는 법"이다. MV를 썼는지는 S14에서 배운 EXPLAIN의 스캔 노드에서 확인한다.

## 큰 그림

```mermaid
flowchart LR
  subgraph SYNC["동기 MV (Rollup)"]
    L1["적재 (Stream Load 등)"] --> B1["원본 테이블 sales"]
    L1 -->|"같은 트랜잭션에서 함께 기록"| R1["Rollup 인덱스<br/>store_id별 SUM"]
  end
  subgraph ASYNC["비동기 MV"]
    B2["orders"] & B3["goods"] & B4["Iceberg 테이블"] -->|"새로고침 작업<br/>(INSERT OVERWRITE)"| M2["MV = 진짜 물리 테이블"]
  end
  Q["사용자 쿼리<br/>(원본 테이블에 SELECT)"] --> O{"옵티마이저:<br/>MV로 대신 답할 수 있나?<br/>MV가 최신인가?"}
  O -->|예| R1
  O -->|예| M2
  O -->|아니오| B1
```

| | 동기 MV (Rollup) | 비동기 MV |
|---|---|---|
| 정체 | 원본 테이블에 딸린 **특수 인덱스** | 별도의 **물리 테이블** |
| 원본 | **테이블 1개**(default catalog, Duplicate·Aggregate 테이블) | 여러 테이블 조인 OK, 외부 카탈로그(Iceberg·Hive 등), 다른 MV·View 위에도 |
| 갱신 시점 | **적재할 때 같이**(항상 최신) | 새로고침할 때만(그 사이엔 낡을 수 있음) |
| 집계 함수 | 제한적(SUM·MIN·MAX·COUNT·bitmap_union·hll_union) | 모든 집계 함수 |
| 직접 SELECT | 힌트 `[_SYNC_MV_]` 있어야 | 일반 테이블처럼 가능 |
| 쿼리 리라이트 | 됨 | 됨(SPJG 형태) |
| 지원 버전 | 오래전부터. WHERE는 v3.1.8+, shared-data는 v3.4.0+ | v2.4+ |

---

## 1. Materialized View(MV)란

**한 줄 정의**: Materialized View(구체화된 뷰) = **쿼리 결과를 미리 계산해 저장해 둔 것**. 일반 View는 이름 붙인 SQL일 뿐(매번 다시 계산), MV는 결과 자체를 들고 있다.

**비유**: 가게 사장이 매일 "매장별 오늘 매출 합계"를 묻는다.

- View = 매번 영수증 더미를 처음부터 다 더함
- MV = 영수증이 들어올 때마다(또는 1시간마다) **합계 장부**를 따로 적어 둠 → 물어보면 장부만 봄

```mermaid
flowchart LR
  A["영수증 1억 장<br/>(원본 테이블)"] -->|"매번 SUM"| V["View: 느림"]
  A -->|"미리 SUM 해 둠"| M["MV: 매장 300줄"]
  M --> F["쿼리: 300줄만 읽음 → 빠름"]
```

**왜 원본 테이블을 그대로 두고 MV를 따로 두나**: 원본은 상세 분석용으로 남겨 두고, 자주 하는 무거운 계산(집계·조인)만 결과를 저장한다. 대가는 **저장 공간**과 **갱신 비용**.

---

## 2. 동기 MV (Rollup)

**한 줄 정의**: 원본 테이블 **하나**에 붙는 "미리 집계한 인덱스". 원본에 데이터가 들어오는 **그 적재 안에서 같이** 갱신된다(Rollup = 예전 이름).

**예시로 보기** — 매장별 매출 합계:

```sql
-- 원본: sales_records(record_id, seller_id, store_id, sale_date, sale_amt)
CREATE MATERIALIZED VIEW store_amt AS
SELECT store_id, SUM(sale_amt)
FROM sales_records
GROUP BY store_id;
```

```mermaid
sequenceDiagram
  participant L as 적재(Stream Load)
  participant T as sales_records(원본)
  participant R as store_amt(Rollup)
  L->>T: 행 1000개 기록
  L->>R: 같은 행을 store_id별로 미리 합쳐 기록
  Note over T,R: 둘 다 끝나야 적재 1건 성공(트랜잭션 1개)
  participant U as 사용자
  U->>T: SELECT store_id, SUM(sale_amt) ... GROUP BY store_id
  Note over U,R: 옵티마이저가 자동으로 store_amt를 읽음<br/>EXPLAIN: rollup: store_amt
```

| 특징 | 내용 |
|---|---|
| 갱신 | 자동·동기. 손으로 새로고침할 일 없음 → **항상 최신** |
| 원본 테이블 타입 | Duplicate Key 테이블, Aggregate 테이블 (문서 기준) |
| 만들기 | `CREATE MATERIALIZED VIEW` 실행은 "작업 제출"일 뿐 → `SHOW ALTER MATERIALIZED VIEW`에서 `State: FINISHED` 확인 |
| 한 번에 하나 | 앞의 동기 MV 생성이 끝나야 다음 것을 만들 수 있음 |
| 직접 조회 | `SELECT * FROM store_amt [_SYNC_MV_];` (괄호까지 필수) |
| 확인 | `DESC sales_records ALL;` → 원본과 딸린 MV 스키마가 함께 나옴 |

**만들 수 없는 것 (문서의 제약)**

| 안 됨 | 예 |
|---|---|
| JOIN | `FROM a JOIN b` |
| 함수 **하나**에 컬럼 **여러 개**를 넣기 | `SUM(a + b)` — SUM 하나가 a, b 두 컬럼을 받음 |
| 같은 컬럼 **하나**에 함수 **여러 개** 걸기 | `SELECT k, SUM(a), MIN(a) … GROUP BY k` — 컬럼 a에 SUM과 MIN 둘 다 |
| 집계하는데 GROUP BY 없음 | `SELECT SUM(a) FROM t` |

> "컬럼"이 맞다(행 아님). 집계 함수는 **여러 행**을 한 값으로 묶지만, 함수에 **넣는 대상**은 컬럼이다. 위 두 줄은 서로 거울 관계: `SUM(a+b)` = 함수 1개 ← 컬럼 2개, `SUM(a), MIN(a)` = 컬럼 1개 → 함수 2개. 다른 컬럼에 각각 거는 `SUM(a), MIN(b)`는 괜찮다.
>
> 왜 안 되나(추정, 문서에 이유는 없음): 동기 MV는 Aggregate 테이블처럼 저장돼 **값 컬럼마다 집계 방식이 하나**로 정해진다. a를 SUM으로 저장하면 같은 a를 MIN으로도 저장할 자리가 없다.

**집계 함수 대응** — 쿼리의 함수가 왼쪽이면 MV는 오른쪽 함수로 만들어 둔다:

| 쿼리에 쓴 함수 | MV에 쓸 함수 |
|---|---|
| sum / min / max / count | 같은 것 |
| `count(distinct x)`, bitmap_union_count | `bitmap_union(to_bitmap(x))` |
| `ndv`, `approx_count_distinct`, hll_union_agg | `hll_union(hll_hash(x))` |

> 예: 광고별 정확한 UV(`count(distinct user_id)`) → MV를 `bitmap_union(to_bitmap(user_id))`로 만들면 쿼리는 그대로 두어도 MV로 리라이트된다.

**또 다른 쓰임: 정렬 키 하나 더** — 원본 정렬 키가 (k1, k2)인데 `WHERE k3 = x`가 잦으면 `SELECT k3, k2, k1 FROM t`로 MV를 만들어 k3가 앞에 오는 복사본을 둔다(S4 정렬 키·prefix index 복습).

!!! warning "함정"
    - 동기 MV가 n개면 적재는 **테이블 n+1개에 쓰는 것**과 비슷하게 느려진다. "많이 만들수록 좋다"가 아니다.
    - 동기 MV가 쓰는 컬럼은 원본에서 바로 `DROP COLUMN` 못 한다 → MV를 먼저 지워야 한다.
    - "MV"라는 이름이지만 별도 테이블이 아니라 **인덱스**라서 그냥 `SELECT * FROM store_amt`는 안 된다.

!!! tip "실무 비교"
    | | 비슷한 것 | 차이 |
    |---|---|---|
    | Snowflake | Materialized View(단일 테이블, 백그라운드 자동 유지) | Snowflake MV도 조인 불가·단일 테이블. 다만 Snowflake는 비동기 백그라운드 유지, StarRocks 동기 MV는 적재 트랜잭션 안에서 |
    | S3 Aggregate 테이블 | 적재 때 미리 합침 | Aggregate 테이블은 **원본 자체**가 합쳐짐(상세 행 없음). 동기 MV는 상세 원본 + 합친 복사본 둘 다 |

---

## 3. 비동기 MV

**한 줄 정의**: 쿼리 결과를 담은 **진짜 물리 테이블**. 정해진 때(새로고침)에만 다시 계산한다. 조인·외부 카탈로그·중첩 MV가 다 된다(v2.4+).

**예시로 보기** — 주문별 합계(두 테이블 조인):

```sql
CREATE MATERIALIZED VIEW order_mv
DISTRIBUTED BY HASH(order_id)
REFRESH SCHEDULE START('2022-09-01 10:00:00') EVERY (INTERVAL 1 DAY)
AS SELECT o.order_id, SUM(g.price) AS total
FROM order_list o JOIN goods g ON g.item_id1 = o.item_id2
GROUP BY o.order_id;
```

### 새로고침 = "언제 처음" × "그 다음엔 어떻게"

```mermaid
flowchart TD
  C["CREATE MATERIALIZED VIEW"] --> W{"언제 처음 채우나"}
  W -->|"IMMEDIATE (기본)"| N["만들자마자 새로고침 1회<br/>(자원 사용 주의)"]
  W -->|DEFERRED| D["비어 있는 채로 둠"]
  N & D --> S{"그 다음 갱신 방식"}
  S -->|ON_CHANGE| A["원본 테이블이 바뀔 때마다 자동<br/>(내부 테이블만 — 외부 카탈로그면 생성 실패)"]
  S -->|"SCHEDULE ... EVERY"| B["주기마다<br/>(EVERY 기본 10 MINUTE)"]
  S -->|MANUAL| M["REFRESH MATERIALIZED VIEW 를<br/>직접 실행할 때만"]
```

| 방식 | 언제 쓰나 | 메모 |
|---|---|---|
| `ON_CHANGE` | 내부 테이블 기반, 원본 변경을 바로 반영하고 싶을 때 | 예전 문법 `ASYNC`(EVERY 없이)도 받아 줌 |
| `SCHEDULE ... EVERY (INTERVAL n ...)` | 일·시간 배치 마트 | 예전 문법 `ASYNC ... EVERY`도 받아 줌. 외부 카탈로그 MV는 이것 또는 MANUAL만 |
| `MANUAL` | Airflow 등 바깥 스케줄러가 적재 끝나고 호출 | `REFRESH MATERIALIZED VIEW order_mv WITH SYNC MODE;`(v3.1+)면 끝날 때까지 기다림 |

> 문서(main) 표기는 `ON_CHANGE`·`SCHEDULE`이고 `ASYNC`는 이전 호환용이다. 이 이름이 바뀐 정확한 버전은 문서에 적혀 있지 않아 단정하지 않는다.

| 그 밖에 알아 둘 것 | 내용 |
|---|---|
| 만들 때 필수 | `DISTRIBUTED BY`와 `REFRESH` 중 **최소 하나** |
| 새로고침 정체 | 내부적으로 `INSERT OVERWRITE` 작업(task) → `information_schema.tasks` / `task_runs`에서 상태 확인 |
| 새로고침 자원 | 기본 resource group `default_mv_wg`(cpu_core_limit 1, mem_limit 0.8)에서 돎 |
| 중첩 MV | MV 위에 MV 가능(v2.5+). 단계 제한은 없지만 운영은 **3단 이하** 권장 |
| 직접 조회 | 그냥 `SELECT * FROM order_mv` 가능 — 단, 새로고침 전이면 **원본과 결과가 다를 수 있음** |
| 큰 MV | 원본이 파티션 테이블이면 MV도 파티션으로 만들어 **바뀐 파티션만** 새로고침 → 다음 단원(S17) |
| 비활성화 | 원본 테이블 스키마 변경 등으로 inactive가 되면 `ALTER MATERIALIZED VIEW ... ACTIVE` |

!!! warning "함정"
    - 기본 `IMMEDIATE`라서 큰 MV를 만들면 **만드는 순간** 무거운 계산이 돈다. 업무 시간이면 `DEFERRED`로 만들고 나중에 새로고침.
    - 파티션 없는 MV는 원본이 조금만 바뀌어도 **전체 새로고침**. 큰 원본엔 파티션 MV가 기본.
    - 정의에 `rand()`·`uuid()` 같은 무작위 함수는 못 쓴다.

!!! tip "실무 비교 — Owl 스택 기준"
    | | 비슷한 것 | 차이 |
    |---|---|---|
    | dbt | `materialized='table'` 모델 + 스케줄 | 비동기 MV는 SQL 정의·새로고침 스케줄·의존 관계를 **DB가 관리**. 그리고 결정적 차이: **쿼리 리라이트**(4절) — dbt 테이블은 사용자가 그 테이블 이름으로 쿼리해야 쓰인다 |
    | Snowflake | Dynamic Table(TARGET_LAG로 주기 갱신, 조인 가능) | 목적이 가장 비슷. Snowflake Dynamic Table은 쿼리 리라이트가 없고, StarRocks 비동기 MV는 원본 쿼리를 자동으로 바꿔 준다 |
    | Iceberg 위 가속 | Iceberg 테이블 위에 비동기 MV(SCHEDULE/MANUAL) | 레이크 원본은 그대로 두고 StarRocks 안에 결과만 캐시 → S17·S21에서 자세히 |

---

## 4. 자동 쿼리 리라이트 (Query Rewrite)

!!! note "S16b에서 다시 배움"
    이 절은 다음 아침 S16b 자료에서 짧게 다시 설명한다. 지금은 읽지 않아도 된다.

**한 줄 정의**: 사용자는 **원본 테이블**에 쿼리하는데, 옵티마이저가 "이 MV로 같은 답을 낼 수 있다"고 판단하면 몰래 MV를 읽도록 계획을 바꾸는 것. 쿼리를 고칠 필요가 없다(투명한 가속).

**비유**: 손님이 "영수증 다 더해 주세요"라고 해도, 점원이 **최신 합계 장부**가 있으면 장부를 보고 답한다. 장부가 오래됐으면(어제 이후 영수증이 들어옴) 장부를 쓰지 않고 영수증을 직접 더한다.

```mermaid
flowchart TD
  Q["SELECT order_id, SUM(price)<br/>FROM order_list JOIN goods ...<br/>GROUP BY order_id"] --> M{"1) 모양이 맞나?<br/>(MV로 같은 답을 만들 수 있나)"}
  M -->|아니오| BASE["원본 테이블로 실행"]
  M -->|예| F{"2) MV가 신선한가?<br/>query_rewrite_consistency"}
  F -->|"낡음 (checked 기본)"| BASE
  F -->|"최신 또는 허용 범위 안"| MV["MV로 실행<br/>EXPLAIN: TABLE: order_mv"]
```

### 4-1. "모양이 맞나" — SPJG

비동기 MV 리라이트의 기본은 **SPJG** = Scan · Project(컬럼 고르기) · Join · Group by(+Filter) 로만 된 MV(v2.5+). 대표 유형:

| 유형 | MV | 리라이트되는 쿼리 | 요점 |
|---|---|---|---|
| 그대로 일치 | `GROUP BY a, b` 의 SUM | 같은 쿼리 | 가장 쉬움 |
| **Aggregation Rollup** | `GROUP BY a, b` 의 SUM | `GROUP BY a` 의 SUM | 잘게 집계한 MV를 **더 크게** 다시 합칠 수 있음(반대는 불가) |
| Join 리라이트 | A JOIN B | 같은 조인 + 추가 필터 | 조인을 다시 안 함 |
| **Union 리라이트** | `WHERE k < 300` 만 담은 MV | WHERE 없는 전체 쿼리 | MV에 있는 부분은 MV에서, 나머지는 원본에서 읽어 UNION |
| Text-based (v3.3+) | 아무 형태(Window·LIMIT·UNION 포함) | **SQL 구조가 똑같은** 쿼리 | 구문 트리를 비교. 기본 켜짐 |

**Aggregation Rollup 예시로 보기**

```text
MV:     매장 × 날짜별 매출 합계   (store, day, SUM)
쿼리:   매장별 매출 합계          (store, SUM)
→ MV의 (store, day) 줄들을 store로 한 번 더 SUM 하면 끝. 원본 1억 행 대신 MV 수만 행.
쿼리:   매장 × 날짜 × 시간별 합계 → MV에 시간이 없으니 불가 → 원본으로
```

**리라이트 안 되는 것 (문서 제약)**

- 쿼리에 `rand()`·`uuid()` 같은 비결정 함수, 윈도 함수(SPJG 기준)
- MV 정의에 LIMIT · ORDER BY · UNION · GROUPING SETS / CUBE / ROLLUP 이 있으면 SPJG 리라이트에 못 씀
- JDBC 카탈로그 위 MV

### 4-2. "신선한가" — 일관성 규칙

**내부 테이블** 기반 MV는 기본적으로 **강한 일관성**: MV가 원본보다 낡았으면 후보에서 빼고 원본을 읽는다 → MV를 써도 결과가 원본 쿼리와 같다. **외부 카탈로그** MV는 StarRocks가 원본 변화를 알 수 없어 강한 일관성을 보장하지 않는다.

| MV 속성 `query_rewrite_consistency` (v3.2+) | 동작 |
|---|---|
| `checked` (기본) | 신선할 때만 리라이트. `mv_rewrite_staleness_second`가 있으면 그 허용 범위 안이면 OK |
| `loose` | 신선도 검사 없이 리라이트 |
| `disable` | 이 MV는 자동 리라이트에 안 씀 |
| `force_mv` (v3.5+) | 파티션 TTL과 함께 쓰는 특수 모드(S17) |

| 관련 손잡이 | 기본값 | 뜻 |
|---|---|---|
| MV 속성 `mv_rewrite_staleness_second` (v3.0+) | 없음 | 마지막 **전체** 새로고침과 원본 최신 변경 사이 간격이 이 초 이하면 낡아도 리라이트 허용 |
| 세션 변수 `enable_materialized_view_rewrite` | true (v2.5+) | 비동기 MV 리라이트 전체 스위치 |
| 세션 변수 `enable_materialized_view_union_rewrite` | true | Union 리라이트 |
| 세션 변수 `nested_mv_rewrite_max_level` | 3 | 몇 단 중첩 MV까지 리라이트에 쓸지 |
| MV 속성 `enable_query_rewrite` (v3.3+) | default | `false`면 이 MV는 리라이트 제외(MV가 많아 옵티마이저가 느릴 때) |

**확인**: `EXPLAIN` 결과 스캔 노드의 `TABLE:` (비동기 MV) 또는 `rollup:` (동기 MV)에 **MV 이름**이 보이면 리라이트된 것.

!!! warning "함정"
    - "MV를 만들었는데 안 빨라졌다" → 대부분 ① 모양이 안 맞음(MV에 없는 컬럼·더 잘게 GROUP BY) ② MV가 낡아서(`checked`) 후보 탈락. EXPLAIN부터 본다.
    - `mv_rewrite_staleness_second`는 "현재 시각"이 아니라 **원본 최신 변경 시각**과 비교한다. 원본이 안 바뀌었으면 며칠이 지나도 신선한 것으로 본다. 부분(일부 파티션) 새로고침은 기준점을 갱신하지 않는다.
    - MV 새로고침이 불량 행을 버리도록 설정돼 있으면(`session.insert_max_filter_ratio` > 0 등) 리라이트된 쿼리 결과에서도 그 행이 빠진다 → 완전성이 중요하면 그 MV는 `enable_query_rewrite = false`.

!!! tip "실무 비교"
    | | 리라이트 | 신선도 |
    |---|---|---|
    | Snowflake MV | 있음(옵티마이저가 MV 사용 가능) | 항상 최신 결과 보장(MV 유지가 뒤처지면 원본으로 보충) |
    | Snowflake Dynamic Table / dbt 테이블 | 없음 — 이름으로 직접 조회 | TARGET_LAG / 스케줄 |
    | StarRocks 비동기 MV | 있음(SPJG·Text) | `checked`면 낡은 MV 안 씀, `staleness_second`로 허용 폭 조절 |

---

## 보충 · Rejected records (불량 행 저장소)

> 보충 대기열에서 가져온 내용. S7(적재)·S12(strict mode) 복습과 연결된다.

**한 줄 정의**: `max_filter_ratio` > 0으로 **걸러진 행**을 시스템 테이블 `_statistics_.rejected_records`에 남겨, 나중에 보고 고쳐서 다시 넣게 하는 기능.

```mermaid
flowchart LR
  S["Stream / Routine / Broker Load,<br/>INSERT (FILES() 포함)"] -->|정상 행| T["대상 테이블"]
  S -->|"걸러진 행<br/>(형변환 실패·strict 필터·NOT NULL 위반 등)"| R["_statistics_.rejected_records<br/>raw_record(JSON), error_code, load_label ..."]
  R -->|"고쳐서 INSERT ... SELECT"| T
```

| 켜는 법 (기본 꺼짐) | |
|---|---|
| ① BE 설정 | `enable_rejected_record_sync = true` |
| ② 세션 또는 작업 속성 | `log_rejected_record_num` = 양수(상한) 또는 `-1`(무제한) |
| 보존 | 일 단위 파티션, 기본 7일(FE `rejected_records_retained_days`) |

- 조회는 `created_at`(파티션 키)로 먼저 좁힌다. Routine Load면 `source_info`에 topic·partition·offset이 남는다.
- 지원 버전은 문서에 적혀 있지 않아 단정하지 않는다.

!!! tip "실무 비교"
    Kafka Connect의 **DLQ(Dead Letter Queue)** 토픽과 같은 역할 — 실패 레코드를 버리지 않고 따로 쌓아 두고 재처리한다.

---

## 한눈에 요약

1. MV = 쿼리 결과를 미리 저장. 동기 MV(Rollup)는 **원본 1개에 딸린 인덱스**로 적재 때 같이 갱신(항상 최신, 조인 불가, 집계 함수 제한).
2. 비동기 MV는 **물리 테이블**: 조인·외부 카탈로그·중첩 가능, 새로고침은 IMMEDIATE/DEFERRED × ON_CHANGE/SCHEDULE/MANUAL.
3. 동기 MV가 많으면 적재가 느려지고, 비동기 MV는 새로고침 비용·신선도가 대가다.
4. 쿼리 리라이트 = 원본에 쿼리해도 옵티마이저가 MV로 바꿔 읽음. 잘게 집계한 MV로 크게 집계한 쿼리를 답할 수 있다(Aggregation Rollup).
5. 기본 `checked`: 낡은 MV는 리라이트에 안 씀(내부 테이블 강한 일관성). 허용하려면 `mv_rewrite_staleness_second`·`loose`. EXPLAIN의 `TABLE:`/`rollup:`으로 확인.

## 출처

- [Synchronous materialized view](https://docs.starrocks.io/docs/using_starrocks/Materialized_view-single_table/)
- [Asynchronous materialized views](https://docs.starrocks.io/docs/using_starrocks/async_mv/Materialized_view/)
- [Query rewrite with materialized views](https://docs.starrocks.io/docs/using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views/)
- [CREATE MATERIALIZED VIEW](https://docs.starrocks.io/docs/sql-reference/sql-statements/materialized_view/CREATE_MATERIALIZED_VIEW/) (refresh_scheme, `query_rewrite_consistency`, `mv_rewrite_staleness_second`, `enable_query_rewrite`, `resource_group`)
- [Rejected records](https://docs.starrocks.io/docs/loading/loading_introduction/rejected_records/)

문서는 GitHub `StarRocks/starrocks` main 브랜치의 `docs/en` 원본을 읽었다(2026-12-11).

---

문제는 대화에서 풀어요.
