# S15 · 조인 전략 · Runtime Filter · Query Hint · Skew Join · 테이블 프루닝

**오늘 목표**

1. 분산 조인 4가지(Shuffle · Broadcast · Bucket Shuffle · Colocate)가 **무엇을 네트워크로 보내는지** 그림으로 구분한다.
2. Runtime Filter가 조인 오른쪽(Build) 결과로 왼쪽(Probe) 스캔을 **미리 줄이는** 원리를 안다.
3. 옵티마이저가 틀렸을 때 쓰는 손잡이 — Join Hint, Skew Join V2, 조인 테이블 프루닝 — 의 조건과 대가를 안다.

> 지난 단원과의 연결: S14에서 EXPLAIN의 `EXCHANGE`가 **데이터 이동 지점**(Fragment 경계)이라고 배웠다. 오늘은 조인 때 그 EXCHANGE가 **BROADCAST인지 SHUFFLE인지, 아예 없는지(Colocate)** 를 읽는다. S4의 버킷 키가 여기서 성능으로 돌아온다.

## 큰 그림

```mermaid
flowchart TD
  Q["A JOIN B ON A.k = B.k"] --> C{"CBO가 비용 비교<br/>(통계·버킷 키·크기)"}
  C -->|"A·B가 같은 Colocation Group<br/>+ 조인 키 = 버킷 키"| CO["Colocate<br/>이동 0"]
  C -->|"한쪽 버킷 키 = 조인 키"| BS["Bucket Shuffle<br/>다른 쪽만 이동"]
  C -->|"오른쪽이 아주 작음"| BR["Broadcast<br/>작은 테이블을 모든 BE에 복사"]
  C -->|"그 밖의 일반 경우"| SH["Shuffle<br/>양쪽 모두 키 해시로 재분배"]
  CO & BS & BR & SH --> RF["Runtime Filter<br/>Build 결과 → Probe 스캔 미리 거름"]
  H["Join Hint · Skew Hint<br/>(사람이 개입)"] -.-> C
```

| 상황 | 손잡이 |
|---|---|
| 조인 방식 자체가 틀림 | Join Hint `[BROADCAST]` `[SHUFFLE]` `[BUCKET]` `[COLOCATE]` |
| 키 값 몇 개에 데이터가 쏠림 | Skew Join V2 (skew 힌트) |
| 쓰지도 않는 테이블까지 조인 | 조인 테이블 프루닝(제약 조건 + 세션 변수) |
| 자주 같은 키로 조인 | 테이블 설계 단계에서 Colocate |

---

## 1. 분산 조인 4가지

**한 줄 정의**: 같은 키 값을 가진 행이 **같은 BE에 모여야** 조인할 수 있다. 4가지 방식은 "무엇을 얼마나 옮겨서 모으나"의 차이다.

**비유**: 두 반 학생을 생일로 짝짓기. ① 양쪽 다 생일별 교실로 이동(Shuffle) ② 작은 반 명단을 모든 교실에 복사(Broadcast) ③ 큰 반은 이미 생일별 교실에 앉아 있어 작은 반만 찾아감(Bucket Shuffle) ④ 처음부터 두 반이 같은 규칙으로 앉아 있어 아무도 안 움직임(Colocate).

```mermaid
flowchart LR
  subgraph Shuffle
    A1["A 전체"] -->|해시 재분배| X1(("BE들"))
    B1["B 전체"] -->|해시 재분배| X1
  end
  subgraph Broadcast
    B2["B(작음)"] -->|모든 BE에 복사| X2(("BE들"))
    A2["A"] -.->|안 움직임| X2
  end
  subgraph BucketShuffle["Bucket Shuffle"]
    B3["B"] -->|A의 버킷 규칙대로| X3(("BE들"))
    A3["A(버킷 키=조인 키)"] -.->|안 움직임| X3
  end
  subgraph Colocate
    A4["A"] -.-> X4(("BE들"))
    B4["B"] -.-> X4
  end
```

| 방식 | 옵티마이저가 고르는 조건 | 네트워크로 보내는 것 | EXPLAIN에서 |
|---|---|---|---|
| Colocate | 두 테이블이 같은 Colocation Group, 조인 키 = 버킷 키 | 없음 | HASH JOIN에 `colocate: true` |
| Bucket Shuffle | **한쪽** 테이블의 버킷 키 = 조인 키 | 다른 한쪽만 1번 | `BUCKET_SHUFFLE` |
| Broadcast | 오른쪽(Build)이 매우 작음 | 작은 테이블 × BE 수 | `EXCHANGE(BROADCAST)` |
| Shuffle | 일반적인 경우 | 양쪽 모두 | `EXCHANGE(SHUFFLE)`, `PARTITIONED` |

**주요 세션 변수**

| 변수 | 기본값 | 뜻 |
|---|---|---|
| `broadcast_row_limit` | 15,000,000 (v3.2+) | 오른쪽 테이블 행 수가 이보다 크면 Broadcast 후보에서 제외 |
| `disable_join_reorder` | false | true면 조인 순서를 CBO가 바꾸지 않음 |

!!! warning "함정"
    Broadcast는 작은 테이블을 **BE 수만큼 복사**한다. "작은 줄 알았던 테이블"이 실제론 크면(통계가 낡음) Profile의 `BytesSent`가 폭증한다. 처방: 통계 갱신(S14 `ANALYZE TABLE`) 또는 `[SHUFFLE]` 힌트, `broadcast_row_limit` 낮추기.

!!! question "자주 묻는 것: 복제 수 3 · BE 3대면 모든 BE에 B 전체가 있으니, A는 나눠 읽고 B는 각자 로컬 복제본을 쓰면 이동이 없지 않나? (12-10 질문, 정정함)"
    **아이디어 자체는 맞고, 그게 예전의 "Replicated Join"이다.** 각 BE가 A의 자기 몫 tablet만 읽고, B는 자기 디스크에 있는 전체 복제본으로 해시 테이블을 만들면 네트워크 이동 없이 조인된다 — 네트워크 없는 Broadcast Join.

    | 확인한 것 | 내용 |
    |---|---|
    | 예전 세션 변수 | `cbo_enable_replicated_join` |
    | 현재(main) | 폐기 변수 목록(DEPRECATED_VARIABLES)에 있고, 옵티마이저가 읽는 값이 **항상 false**로 고정 → 지금 버전에선 안 쓴다 |
    | 문서 | 시스템 변수 문서에 "Replicated Join" 이름만 한 번 남아 있음, 설명 없음 |

    왜 기본 전략이 못 되는지(문서에 적힌 이유는 없음, 아래는 추론):

    1. **RF = BE 수일 때만 성립.** BE를 4대로 늘리는 순간 어떤 BE엔 B의 일부 tablet이 없다 → 계획이 클러스터 크기에 묶인다.
    2. **복제본 버전이 늘 같지 않다.** 복구·적재 중인 복제본은 최신 버전이 아닐 수 있다. 쿼리는 tablet마다 쓸 수 있는 복제본을 고르는데, "모든 BE의 B 복제본이 같은 버전"을 보장해야 한다.
    3. **B가 크면 이득이 작다.** 이동만 없을 뿐 BE마다 B 전체를 스캔·해시 테이블로 만든다(Broadcast와 같은 메모리). B가 큰 테이블 대 큰 테이블 조인이면 Shuffle이 BE당 1/3만 들고 있어 더 싸다.

    - 이동 없는 조인을 **보장받는** 정식 방법은 Colocate(버킷 규칙을 맞춤)다.
    - shared-data에선 데이터가 오브젝트 스토리지에 있고 CN은 캐시만 가지므로 이 전제가 없다.

!!! tip "실무 비교"
    | | StarRocks | Spark | Snowflake |
    |---|---|---|---|
    | 작은 테이블 복사 | Broadcast Join | Broadcast Hash Join (`autoBroadcastJoinThreshold`) | 내부 자동(사용자 제어 거의 없음) |
    | 양쪽 재분배 | Shuffle Join | Sort-Merge / Shuffle Hash Join | 내부 자동 |
    | 미리 같은 배치 | Colocate | Bucketed table join (버킷 수·키 같아야) | 없음(클러스터링 키는 프루닝용) |

---

## 2. Colocate Join — 설계로 얻는 "이동 0"

**한 줄 정의**: 여러 테이블을 같은 **Colocation Group(CG)** 에 넣어, 같은 버킷 번호의 데이터가 항상 **같은 BE 묶음**에 놓이게 하는 것. 그러면 버킷 키로 조인할 때 각 BE가 자기 데이터끼리만 조인한다.

**비유**: Kafka에서 두 토픽을 **같은 파티션 수·같은 키**로 만들어 co-partitioning 하는 것(Kafka Streams 조인 조건)과 같은 발상.

```mermaid
flowchart TD
  G["Colocation Group 'g1'<br/>(CGS: 버킷 키 타입·순서, 버킷 수, 복제 수)"]
  G --> T1["orders<br/>HASH(user_id) BUCKETS 8"]
  G --> T2["users<br/>HASH(id) BUCKETS 8"]
  T1 & T2 --> M["Bucket 0 → BE1,BE2,BE3<br/>Bucket 1 → BE2,BE3,BE4 ...<br/>두 테이블이 같은 배치"]
```

| 같아야 하는 것 (CGS) | 달라도 되는 것 |
|---|---|
| 버킷 키의 **타입·개수·순서** | 버킷 컬럼 **이름** |
| 버킷 수 | 파티션 수·파티션 키 |
| 복제(replica) 수 | 다른 DB(v2.5.4+, 같은 `colocate_with` 이름) |

```sql
-- 보여주기용
CREATE TABLE orders (...) DISTRIBUTED BY HASH(user_id) BUCKETS 8
PROPERTIES ("colocate_with" = "g1");
SHOW PROC '/colocation_group';   -- IsStable 확인
```

**Stable / Unstable**

| 상태 | 뜻 | 조인 |
|---|---|---|
| Stable | 복제본 이동 없음 | Colocate 동작 |
| Unstable | BE 장애 복구·균형 조정으로 버킷 복제본 이동 중 | **일반 조인으로 떨어짐**(EXPLAIN: `colocate: false, reason: group is not stable`) |

- 균형 조정은 **버킷 단위**로 통째로 옮기고, 크기가 아니라 **복제본 개수**만 맞춘다 → 디스크가 서로 다른 BE(이기종 배포)에선 치우칠 수 있다.
- 자동 균형을 잠깐 막으려면 FE 설정 `disable_colocate_balance`(기본 false).

!!! warning "함정"
    CG에 들어간 테이블은 `ADD PARTITION`이나 복제 수 변경이 CGS를 어기면 **거부**된다. 그리고 BE를 늘리거나 줄이는 동안엔 Unstable → 조인이 갑자기 느려질 수 있다.

!!! tip "실무 비교"
    Snowflake에는 이런 "물리 배치 맞추기"가 없다(마이크로 파티션 + 클러스터링 키는 **건너뛰기**용). Iceberg의 bucket partition transform을 같은 버킷 수로 맞추면 Spark의 storage-partitioned join(SPJ)으로 shuffle을 없앨 수 있는데, 발상이 같다.

---

## 3. Runtime Filter — 조인 결과로 스캔을 미리 거르기

**한 줄 정의**: Hash Join이 오른쪽(Build) 테이블로 해시 테이블을 만들 때 그 **키 집합으로 필터(Bloom 또는 IN)** 를 만들어, 왼쪽(Probe) 테이블 **스캔 단계까지 밀어 넣는** 것. 실행 중에 생기는 필터라서 "runtime".

**비유**: 초대 명단(Build)이 나오면 입구(Scan)에서 명단에 없는 사람은 아예 들여보내지 않는다. 다 들어온 뒤 홀(Join)에서 가려내는 것보다 싸다.

```mermaid
sequenceDiagram
  participant SB as Scan B (작은 쪽)
  participant J as Hash Join
  participant SA as Scan A (큰 쪽)
  SB->>J: B 행 전달 → 해시 테이블 Build
  J-->>SA: Runtime Filter (B 키의 Bloom / IN)
  SA->>SA: 읽으면서 필터에 없는 키는 버림
  SA->>J: 살아남은 행만 Probe
```

| 종류 | 어디서 쓰이나 | 설정 |
|---|---|---|
| Local RF | Broadcast Join (같은 BE 안에서 전달) | 해시 테이블이 `runtime_join_filter_push_down_limit`(기본 1,024,000행)보다 크면 Bloom Local RF를 안 만듦 |
| Global RF (GRF) | Shuffle Join (여러 BE의 조각을 모아 합친 필터) | `enable_global_runtime_filter` 기본 **true** |
| 다중 컬럼 GRF | 등가 조건이 여러 개인 조인 | `enable_multicolumn_global_runtime_filter` 기본 false |

**Profile로 확인**: Join 연산자의 `RuntimeFilterNum`, `RuntimeFilterBuildTime`, `JoinRuntimeFilterEvaluate`·`JoinRuntimeFilterInputRows/OutputRows`.

!!! warning "함정"
    `JoinRuntimeFilterEvaluate`가 거의 0인데 왼쪽 테이블을 **전체 스캔**하고 있다면 필터가 안 내려간 것. 흔한 원인: 조인 조건이 순수 등가(`=`)가 아님, **양쪽 컬럼 타입이 다름**(예: INT vs VARCHAR). 처방: 등가 조건으로 다시 쓰고 타입을 맞춘다.

!!! tip "실무 비교"
    Spark의 **Dynamic Partition Pruning**·runtime bloom filter, Trino의 dynamic filtering과 같은 계열. Iceberg 외부 테이블에서도 RF가 파일 min/max와 만나 파일을 건너뛴다(S21에서 다시).

---

## 4. Query Hint — 한 문장에만 거는 지시

**한 줄 정의**: SQL 주석 모양(`/*+ ... */`)이나 조인 옆 대괄호로 옵티마이저에게 "이렇게 해"라고 알려 주는 것. **그 쿼리에만** 적용된다(세션 전체 X).

| 종류 | 모양 | 쓰임 |
|---|---|---|
| 시스템 변수 힌트 | `SELECT /*+ SET_VAR(query_timeout=500) */ ...` | 이 문장에서만 변수 변경 |
| 사용자 변수 힌트 (v3.2.4+) | `SELECT /*+ SET_USER_VARIABLE(@a = (SELECT max(x) FROM t)) */ ...` | 스칼라 서브쿼리를 변수로 한 번 계산 |
| Join 힌트 | `a JOIN [BROADCAST] b`, `[SHUFFLE]`, `[BUCKET]`, `[COLOCATE]`, `[UNREORDER]` | 조인 방식 지정 / 순서 고정 |

```sql
-- 보여주기용
SELECT k1 FROM t1 JOIN [SHUFFLE] t2 ON t1.k1 = t2.k2;
EXPLAIN SELECT ... ;   -- 힌트대로 됐는지 반드시 확인
```

!!! warning "함정"
    1. Join 힌트를 쓰면 **Join Reorder를 하지 않는다** → 작은 테이블을 **오른쪽**에 직접 둬야 한다.
    2. `[COLOCATE]`·`[BUCKET]`은 데이터 배치가 조건을 만족할 때만 먹힌다. 안 맞으면 힌트가 조용히 무시될 수 있으니 EXPLAIN으로 확인.
    3. CTE 안의 SELECT에 건 `SET_VAR`는 문장이 성공해도 **효과가 없다** → 바깥 메인 쿼리에 건다.

!!! tip "실무 비교"
    Spark SQL의 `/*+ BROADCAST(t) */`, `/*+ SHUFFLE_HASH(t) */`와 거의 같다. Snowflake는 조인 힌트를 공식 지원하지 않는다. dbt 모델에선 SQL 안에 힌트를 그대로 쓰면 된다.

---

## 5. Skew Join V2 — 쏠린 값만 따로 Broadcast

**한 줄 정의**: 조인 키의 **특정 값 몇 개**(예: customer_id=1001)에 데이터가 몰려 한 BE만 바쁠 때, 그 값들만 Broadcast로 처리하고 나머지는 Shuffle로 처리해 **합치는** 방식.

**비유**: 단체 손님 한 팀이 한 계산대에 몰리면, 그 팀만 모든 계산대로 나눠 보내고 나머지 손님은 평소대로 줄 선다.

```mermaid
flowchart LR
  A["왼쪽 큰 테이블 A<br/>(쏠림 있음)"] --> SP{"SplitCastDataSink<br/>skew 값인가?"}
  SP -->|"아니오"| SH["Shuffle Join<br/>(A·B 모두 해시 재분배)"]
  SP -->|"예 (1001 등)"| BC["Broadcast Join<br/>(B의 해당 행을 모든 BE로)"]
  SH --> U["UNION"]
  BC --> U
```

| 항목 | 내용 |
|---|---|
| 켜기 | `enable_optimize_skew_join_v1` **기본 true**, V2 `enable_optimize_skew_join_v2` 기본 false → V1을 끄고 V2를 켠다(둘은 **동시에 하나만**) |
| 문법 | 아래 SQL 예시 (대괄호 생략 금지) |
| 지원 조인 | INNER, LEFT, LEFT SEMI, LEFT ANTI |
| 조건 | **쏠린 큰 테이블이 왼쪽**이어야 함, 기본 타입(INT·BIGINT·문자열·DATE·DATETIME) |
| 부작용 | skew 힌트를 쓰면 그 조인은 **순서를 바꾸지 않음** |
| 확인 | `EXPLAIN VERBOSE`에서 `SplitCastDataSink`, `BROADCAST`+`SHUFFLE`, `UNION` |

```sql
-- 보여주기용
SET enable_optimize_skew_join_v1 = false;
SET enable_optimize_skew_join_v2 = true;
SELECT o.order_id, c.name
FROM orders o JOIN [skew|o.customer_id(1001, 1002)] customers c
  ON o.customer_id = c.customer_id;
```

- 문서 본문은 "현재 통계 기반 자동 재작성은 없고 **힌트로만**"이라고 한다. 다만 v4.1 릴리스 노트에 "통계 기반 skew 감지로 Skew Join v2 재작성 개선"이 있다 → **버전마다 다를 수 있어 단정하지 않는다.**
- 쏠린 값 찾기: `SELECT key, count(*) ... GROUP BY key ORDER BY 2 DESC LIMIT 10`. 값을 너무 많이 넣으면 Broadcast 비용이 커진다.

!!! warning "함정"
    Profile에서 한 Fragment의 `ProbeRows`만 유독 크면 skew다(S14: 최대 ≫ 최소). 이걸 "조인이 느리다"로만 보고 BE를 늘려도 **그 한 BE**는 여전히 느리다.

!!! tip "실무 비교"
    Spark AQE의 skew join 처리(큰 파티션을 쪼갬)나 수동 **salting**(`key || mod(id,16)`)과 같은 문제를 푼다. Kafka에서 핫 키가 한 파티션에 몰리는 문제와 같은 모양 — 거기선 키 설계로, 여기선 쏠린 값만 broadcast로 푼다.

---

## 6. 조인 테이블 프루닝 — 안 쓰는 테이블은 조인에서 빼기 (v3.1+)

**한 줄 정의**: 결과 행 수가 한쪽 테이블(A)과 똑같이 유지되는 조인(cardinality-preserving)에서, **B의 컬럼을 하나도 안 쓰면 B를 조인에서 아예 제거**하는 최적화.

**비유**: 넓은 "전부 조인해 둔 뷰"에서 A의 컬럼만 골라 달라고 하면, 사서가 B 책장은 아예 안 가 보는 것.

```mermaid
flowchart LR
  V["평평한 뷰 v =<br/>A LEFT JOIN B ON A.fk=B.pk<br/>LEFT JOIN C ..."] --> Q["SELECT A.x FROM v"]
  Q --> P{"B가 pk 유일 보장?<br/>B 컬럼 안 씀?"}
  P -->|"예"| R["A만 스캔 (B 제거)"]
  P -->|"아니오"| F["전부 조인"]
```

| 조건 | 내용 |
|---|---|
| 켜기 | `enable_rbo_table_prune`, `enable_cbo_table_prune` (기본 **꺼짐**), PK 테이블 UPDATE용 `enable_table_prune_on_update` |
| LEFT/RIGHT JOIN | 제거될 테이블에 **Unique Key 또는 Primary Key 제약** |
| INNER JOIN | 위 + **Foreign Key 제약**(`foreign_key_constraints`)도 필요 |
| Duplicate Key 테이블 | `"unique_constraints" = "..."`를 직접 지정 — **StarRocks가 검사하지 않음**(옵티마이저 힌트일 뿐) |
| 대상 | 내부(OLAP)·클라우드 네이티브 테이블. **외부 테이블은 제거 안 됨** |
| 쓰는 곳 | CTE, 논리 뷰, 서브쿼리 / 별·눈송이 스키마 |

!!! warning "함정"
    Duplicate Key 테이블에 `unique_constraints`를 걸어 놓고 실제로는 중복이 있으면, 프루닝 결과가 **틀린 답**이 될 수 있다(제약은 검증되지 않는 약속). FK도 마찬가지.

!!! tip "실무 비교"
    Snowflake도 PK/FK/UNIQUE 제약을 **강제하지 않고**, `RELY` 속성을 주면 옵티마이저가 조인 제거(join elimination)에 쓴다 — 같은 발상. dbt로 "넓은 마트 뷰"를 만들 때 이 기능이 있으면 뷰를 쪼개지 않아도 된다.

---

## 보충 · Hybrid row-column 테이블 (점조회) — S3·S5 범위에서 빠졌던 것

**한 줄 정의**: 컬럼 저장에 더해 행 전체를 인코딩한 숨은 컬럼 `__row`를 같이 저장해, **PK로 한 행을 찾는 점조회**를 빠르게 하는 저장 방식(v3.2.3+, **Beta**).

**비유**: 열 단위 장부(분석용) 옆에 "한 사람당 카드 한 장" 서랍(점조회용)을 하나 더 둔다 — 저장 공간은 더 든다.

```mermaid
flowchart LR
  Q["SELECT * FROM users WHERE id = 1"] --> C{"WHERE에 PK 컬럼 전부<br/>+ 연산자 = 또는 IN?"}
  C -->|"예 + enable_short_circuit"| S["Short Circuit<br/>__row에서 바로 한 행"]
  C -->|"아니오"| N["일반 컬럼 스캔 경로"]
```

| 항목 | 내용 |
|---|---|
| 만들기 | FE 설정 `enable_experimental_rowstore = true` → `PROPERTIES ("store_type" = "column_with_row")` |
| 테이블 타입 | **Primary Key 테이블만** |
| `__row` 크기 | 행당 1MB 이하 |
| 점조회 조건 | WHERE에 **PK 컬럼 전부** 포함, 연산자 `=` / `IN` (PK 외 컬럼이 더 있어도 됨), 세션 변수 `enable_short_circuit` |
| 확인 | EXPLAIN에 `Short Circuit Scan: true` |
| 제한 | **shared-data 클러스터 미지원**, Prepared Statement와 잘 맞음 |
| 잘 맞는 곳 | PK 고동시성 점조회, 컬럼 적은 테이블의 전체 컬럼 조회, 여러 컬럼·적은 행 부분 업데이트 |

!!! warning "함정"
    `WHERE id > 100` 같은 범위 조건이나 PK 일부만 쓰면 Short Circuit을 안 탄다. 그리고 행 저장이 추가로 붙으니 **저장 비용이 늘어난다.**

!!! tip "실무 비교"
    MySQL(InnoDB)처럼 "PK로 한 행"을 서빙하려는 요구를 OLAP 엔진 안에서 푸는 것. Snowflake의 Hybrid Tables(Unistore)와 목적이 비슷하다.

---

## 한눈에 요약

1. 조인 방식 = "무엇을 옮기나": Colocate(0) < Bucket Shuffle(한쪽) < Broadcast(작은 테이블 × BE 수) / Shuffle(양쪽).
2. Colocate는 CG의 버킷 키 타입·순서·버킷 수·복제 수가 같아야 하고, Unstable이면 일반 조인으로 떨어진다.
3. Runtime Filter: Build 키로 Probe 스캔을 미리 거름. Local RF = Broadcast, Global RF = Shuffle(기본 켜짐). 타입 불일치·비등가 조건이면 안 내려간다.
4. Join Hint를 쓰면 Join Reorder가 꺼진다 → 작은 테이블을 오른쪽에. Skew Join V2는 쏠린 값만 Broadcast + 나머지 Shuffle(V1 끄고 V2 켜기, 큰 테이블 왼쪽).
5. 테이블 프루닝(v3.1+, 기본 꺼짐)은 PK/UK(+INNER면 FK) 제약이 있어야 하고, 제약은 검증되지 않는다. Hybrid 테이블은 PK 테이블 전용 점조회 가속(shared-data 미지원).

## 출처

- [Colocate Join](https://docs.starrocks.io/docs/using_starrocks/Colocate_join/)
- [Query Hint](https://docs.starrocks.io/docs/best_practices/query_tuning/query_hint/)
- [Skew Join V2](https://docs.starrocks.io/docs/using_starrocks/skew_join_v2/)
- [Accelerate Cardinality-Preserving Joins (table pruning)](https://docs.starrocks.io/docs/using_starrocks/accelerate-cardinality-preserving-joins/)
- [Query Profile tuning recipes — Join](https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_tuning_recipes/)
- [Query Profile operator metrics](https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_operator_metrics/)
- [Query planning](https://docs.starrocks.io/docs/best_practices/query_tuning/query_planning/)
- [System variables](https://docs.starrocks.io/docs/sql-reference/System_variable/) (`broadcast_row_limit`, `enable_global_runtime_filter`, `runtime_join_filter_push_down_limit`, `enable_optimize_skew_join_v1`, `disable_join_reorder`)
- [Hybrid row-column storage](https://docs.starrocks.io/docs/table_design/hybrid_table/)
- [Release notes v4.1](https://docs.starrocks.io/docs/release_notes/release-4.1/) (Skew Join v2 통계 기반 감지 개선)

문서는 GitHub `StarRocks/starrocks` main 브랜치의 `docs/en` 원본을 읽었다(2026-12-10).

---

문제는 대화에서 풀어요.
