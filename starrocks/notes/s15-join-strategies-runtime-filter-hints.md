---
title: S15 조인 전략·Runtime Filter·Query Hint·Skew Join·테이블 프루닝
unit: S15
learned: 2026-12-11
updated: 2026-12-11
---

# S15 조인 전략 · Runtime Filter · Query Hint · Skew Join · 테이블 프루닝 (+ Hybrid row-column)

## 개요

분산 조인 4가지가 무엇을 옮기는지, Runtime Filter로 스캔을 미리 줄이는 원리, 옵티마이저가 틀렸을 때 쓰는 손잡이(Join Hint, Skew Join V2, 조인 테이블 프루닝), 보충으로 PK 점조회용 Hybrid row-column 테이블. 학습자료: [S15 학습자료](../lessons/S15-join-strategies-runtime-filter-hints.md)

## 그림으로 보기

```mermaid
flowchart TD
  Q["A JOIN B ON A.k = B.k"] --> C{"CBO 비용 비교"}
  C -->|"같은 CG + 조인 키 = 버킷 키"| CO["Colocate · 이동 0"]
  C -->|"한쪽 버킷 키 = 조인 키"| BS["Bucket Shuffle · 다른 쪽만 이동"]
  C -->|"오른쪽 아주 작음"| BR["Broadcast · 작은 테이블 × BE 수"]
  C -->|"일반"| SH["Shuffle · 양쪽 재분배"]
  CO & BS & BR & SH --> RF["Runtime Filter<br/>Build 키 → Probe 스캔"]
  H["Join Hint · Skew Hint"] -.-> C
```

## 1. 분산 조인 4가지

**한 줄 정의**: 같은 키의 행이 같은 BE에 모여야 조인된다. 4가지는 "무엇을 얼마나 옮기나"의 차이.

**비유**: 두 반 생일 짝짓기 — 둘 다 교실 이동(Shuffle) / 작은 반 명단 복사(Broadcast) / 큰 반은 이미 자리, 작은 반만 이동(Bucket Shuffle) / 처음부터 같은 규칙으로 앉음(Colocate).

| 방식 | 조건 | 옮기는 것 | EXPLAIN |
|---|---|---|---|
| Colocate | 같은 CG, 조인 키 = 버킷 키 | 없음 | `colocate: true` |
| Bucket Shuffle | 한쪽 버킷 키 = 조인 키 | 다른 쪽만 | `BUCKET_SHUFFLE` |
| Broadcast | 오른쪽 매우 작음 | 작은 테이블 × BE 수 | `EXCHANGE(BROADCAST)` |
| Shuffle | 일반 | 양쪽 모두 | `EXCHANGE(SHUFFLE)` |

| 설정 | 기본값 | 뜻 |
|---|---|---|
| `broadcast_row_limit` | 15,000,000 (v3.2+) | 넘으면 Broadcast 후보 제외 |
| `disable_join_reorder` | false | true면 조인 순서 고정 |

**함정**: 통계가 낡아 큰 테이블을 Broadcast → `BytesSent` 폭증. 처방: ANALYZE, `[SHUFFLE]`, `broadcast_row_limit` 낮추기.

**실무 연결**: Spark Broadcast Hash Join / Sort-Merge, Bucketed table join. Replicated Join(RF = BE 수일 때 로컬 복제본 사용)은 예전 변수 `cbo_enable_replicated_join`이고 현재 폐기(항상 false).

**내가 헷갈렸던 점**
- (12-11) RF 3·BE 3이어도 FE는 tablet마다 복제본 하나만 골라 일을 나눔(각 BE 1/3). orders가 order_id 버킷이면 같은 user_id가 여러 tablet에 흩어져 있어 조인 키로 모으려면 이동 필요. 조인 키 ≠ PK·버킷 키·정렬 키.
- (12-11) Hash Join: 오른쪽 = Build(해시 테이블, 메모리), 왼쪽 = Probe(한 행씩 조회). SQL에 쓴 순서는 CBO가 Join Reorder로 바꿈.
- (12-10) "RF 3·BE 3이면 셔플이 없지 않나?" → 아이디어는 Replicated Join, 지금은 안 씀. 이동 없는 조인을 보장받는 정식 방법은 Colocate.

## 2. Colocate Join

**한 줄 정의**: 여러 테이블을 같은 Colocation Group에 넣어 같은 버킷 번호가 항상 같은 BE 묶음에 놓이게 함.

**비유**: Kafka Streams 조인의 co-partitioning(같은 파티션 수·같은 키).

| 같아야 함 (CGS) | 달라도 됨 |
|---|---|
| 버킷 키 타입·개수·순서, 버킷 수, 복제 수 | 버킷 컬럼 이름, 파티션 수, DB(v2.5.4+) |

| 상태 | 뜻 | 조인 |
|---|---|---|
| Stable | 복제본 이동 없음 | Colocate |
| Unstable | 장애 복구·균형 조정으로 버킷 복제본 이동 중 | 일반 조인으로 떨어짐 (`group is not stable`) |

**함정**: CGS를 어기는 ADD PARTITION·복제 수 변경은 거부. BE 증감 중엔 Unstable → 조인이 갑자기 느려짐. FE `disable_colocate_balance`(기본 false).

**내가 헷갈렸던 점**
- (12-11 자료 Q3 모름) not stable 이유 = 복제본 이동 중. 예: BE2 장애 → 0번 버킷을 BE4로 복사하는 동안 orders 0번과 users 0번이 같은 BE에 있다고 보장 못 함.
- (12-13 복습 Q13 ❌) 복제본 수 3 vs 1이면 colocate 가능하다고 고름 → 복제 수도 CGS에 포함(N번 버킷의 모든 복제본이 같은 BE 집합에 있어야 하므로). 달라도 되는 건 파티션 수·버킷 컬럼 이름. 변형 ✅
  - 왜? 그룹에 '버킷 번호 → BE 목록' 배치표가 하나뿐이고, 한 칸의 BE 개수 = 복제 수. 예: orders 복제 3(BE1·2·3), users 복제 1(BE1) → FE가 orders 0번을 BE2 복제본으로 고르면 users 0번이 BE2에 없어 이동 필요 / BE1 장애 시 users 0번만 재복제돼 버킷 위치가 갈라짐(Unstable).

## 3. Runtime Filter

**한 줄 정의**: Hash Join의 오른쪽(Build) 키 집합으로 Bloom/IN 필터를 만들어 왼쪽(Probe) 테이블 스캔 단계로 내려보내 미리 거르는 것.

**비유**: 초대 명단이 나오면 입구에서 명단에 없는 사람을 돌려보낸다.

| 종류 | 쓰임 | 설정 |
|---|---|---|
| Local RF | Broadcast Join | `runtime_join_filter_push_down_limit` 1,024,000행 넘으면 Bloom Local RF 안 만듦 |
| Global RF | Shuffle Join | `enable_global_runtime_filter` 기본 true |
| 다중 컬럼 GRF | 등가 조건 여럿 | `enable_multicolumn_global_runtime_filter` 기본 false |

**함정**: 비등가 조건·양쪽 타입 다름(INT vs VARCHAR)이면 필터가 안 내려감 → `JoinRuntimeFilterEvaluate` ≈ 0 + 전체 스캔.

**실무 연결**: Spark Dynamic Partition Pruning, Trino dynamic filtering.

**내가 헷갈렸던 점**
- (12-11 자료 Q4 모름) 방향 = 작은 쪽(Build) → 큰 쪽(Probe) 스캔. 예: users KR 1,000명 id로 orders 10억 행 스캔을 미리 거름.

## 4. Query Hint

**한 줄 정의**: `/*+ ... */` 또는 조인 옆 대괄호로 그 쿼리에만 거는 지시.

| 종류 | 모양 |
|---|---|
| 시스템 변수 | `/*+ SET_VAR(query_timeout=500) */` |
| 사용자 변수 (v3.2.4+) | `/*+ SET_USER_VARIABLE(@a = (...)) */` |
| Join | `[BROADCAST]` `[SHUFFLE]` `[BUCKET]` `[COLOCATE]` `[UNREORDER]` |

**함정**: Join 힌트를 쓰면 Join Reorder를 안 함 → 작은 테이블을 직접 오른쪽에. `[COLOCATE]`·`[BUCKET]`은 배치가 안 맞으면 무시될 수 있음(EXPLAIN 확인). CTE 안 SET_VAR는 효과 없음.

**실무 연결**: Spark `/*+ BROADCAST(t) */`. Snowflake는 조인 힌트 없음.

**내가 헷갈렸던 점**
- (12-11 자료 Q5 ❌ "통계 수집 안 함" 고름) 힌트가 끄는 건 Join Reorder. `FROM small JOIN [BROADCAST] big`이면 big을 복사하게 됨.

## 5. Skew Join V2

**한 줄 정의**: 쏠린 키 값의 행만 Broadcast Join, 나머지는 Shuffle Join으로 처리하고 UNION.

**비유**: 단체 손님 한 팀만 여러 계산대로 나눠 보냄.

| 항목 | 내용 |
|---|---|
| 켜기 | `enable_optimize_skew_join_v1`(기본 true) 끄고 `enable_optimize_skew_join_v2` 켜기 |
| 문법 | `JOIN [skew\|o.customer_id(1001, 1002)] c` |
| 지원 | INNER, LEFT, LEFT SEMI, LEFT ANTI / 쏠린 큰 테이블이 왼쪽 |
| 확인 | `EXPLAIN VERBOSE`의 `SplitCastDataSink`, UNION |

**함정**: 한 Fragment의 ProbeRows만 큼 = skew. BE를 늘려도 그 한 BE는 계속 느림. 통계 기반 자동 감지는 버전에 따라 다름(v4.1 개선 언급) — 단정하지 않음.

**실무 연결**: Spark AQE skew join, salting, Kafka 핫 키 파티션.

**내가 헷갈렸던 점**
- (12-11 자료 Q6 모름) 예: customer_id=1001이 4천만 행 → Shuffle이면 BE 한 대로 몰림. V2는 큰 쪽 1001 행은 제자리, 작은 쪽 1001 행만 모든 BE로 복사.

## 6. 조인 테이블 프루닝 (v3.1+)

**한 줄 정의**: 결과 행 수가 유지되는 조인에서 B 컬럼을 안 쓰면 B를 조인에서 제거.

| 조건 | 내용 |
|---|---|
| 켜기 | `enable_rbo_table_prune`, `enable_cbo_table_prune` (기본 꺼짐) |
| LEFT/RIGHT JOIN | 제거될 테이블에 UK 또는 PK 제약 |
| INNER JOIN | + FK 제약 |
| 대상 | 내부 테이블만(외부 테이블 X) |

**함정**: Duplicate Key 테이블의 `unique_constraints`는 검증 안 됨 → 실제 중복 있으면 틀린 답.

**실무 연결**: Snowflake `RELY` 제약 + join elimination. dbt 넓은 마트 뷰.

**내가 헷갈렸던 점**
- (12-11 자료 Q7 ❌ "B가 작아야" 고름) 필요한 건 크기가 아니라 유일성 보장. users.id가 중복이면 LEFT JOIN 결과 행 수가 늘어 제거 불가.
- (12-11 변형 V3 ❌) Duplicate Key 테이블에 제약 없음 + 변수 켬 → **안 빠짐**. B 컬럼 안 씀은 필요조건일 뿐, 옵티마이저는 데이터가 아니라 제약 선언만 본다.

## 보충 · Hybrid row-column 테이블

**한 줄 정의**: 컬럼 저장 + 행 전체를 담은 숨은 `__row` 컬럼으로 PK 점조회 가속(v3.2.3+, Beta).

| 항목 | 내용 |
|---|---|
| 만들기 | FE `enable_experimental_rowstore = true` → `"store_type" = "column_with_row"` |
| 테이블 | PK 테이블만, shared-data 미지원 |
| Short Circuit | WHERE에 PK 컬럼 전부 + `=`/`IN`, `enable_short_circuit` |
| 확인 | `Short Circuit Scan: true` |

**함정**: 범위 조건·PK 일부·PK 아닌 컬럼만 → 일반 스캔. 저장 비용 증가.

**내가 헷갈렸던 점**
- (12-11 자료 Q8 모름) `id IN (1,2,3)` ✅, `id > 100` ❌, `name = 'kim'` ❌.
- (12-12 저녁 ❌) 복합 PK `(user_id, ts)`에서 `user_id = 1`만 주면 ❌ — 앞부분만이면 여러 행이라 콕 집기 불가(MySQL 복합 PK const 조회와 같음). 두 컬럼 모두 `=`/`IN`이어야 ✅.

## 관련 노트

- [S4 파티션·버킷·정렬 키](s04-partition-bucket-sortkey.md)
- [S14 실행 계획·Profile·CBO](s14-query-plan-profile-cbo.md)

## 출처

- [Colocate Join](https://docs.starrocks.io/docs/using_starrocks/Colocate_join/)
- [Query Hint](https://docs.starrocks.io/docs/best_practices/query_tuning/query_hint/)
- [Skew Join V2](https://docs.starrocks.io/docs/using_starrocks/skew_join_v2/)
- [Accelerate Cardinality-Preserving Joins](https://docs.starrocks.io/docs/using_starrocks/accelerate-cardinality-preserving-joins/)
- [Query Profile tuning recipes](https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_tuning_recipes/)
- [System variables](https://docs.starrocks.io/docs/sql-reference/System_variable/)
- [Hybrid row-column storage](https://docs.starrocks.io/docs/table_design/hybrid_table/)
