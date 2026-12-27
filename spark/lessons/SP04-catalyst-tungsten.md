# SP4 · Catalyst와 Tungsten — 내 쿼리가 실행 코드가 되기까지

책: 3장 *Apache Spark's Structured APIs* — Spark SQL and the Underlying Engine(The Catalyst Optimizer: Analysis · Logical optimization · Physical planning · Code generation) · 보충: 공식 문서 EXPLAIN, Performance Tuning(Leveraging Statistics), Web UI(SQL 탭)

🎬 [영상](https://claude.ai/artifact/NgGdA4ho73jTTSN7bE7TUB) · 🃏 [그림카드](https://claude.ai/artifact/SC7FNfgn5ArWPMvxxHGCbT) — claude.ai에서 열려요

**오늘 목표**

1. 쿼리가 **분석 → 논리 최적화 → 물리 계획 → 코드 생성** 4단계를 거친다는 것과, 각 단계가 `EXPLAIN EXTENDED`의 어느 블록에 해당하는지 짚을 수 있다.
2. 대표 최적화 규칙(필터 내리기·컬럼 가지치기·상수 접기·제약 추론)과 물리 연산자(`FileScan`, `BroadcastHashJoin`, `Exchange`, `HashAggregate`)를 계획에서 찾아 읽을 수 있다.
3. **Whole-Stage Codegen**(`*(n)` 표시)과 **Tungsten**(이진 행 `UnsafeRow`·메모리 관리)이 무엇을 줄여 주는지, 코드 생성이 어디서 끊기는지 말할 수 있다.

> 지난 단원과의 연결: SP3에서 "DataFrame은 Spark가 **읽을 수 있는** 표현식이라 최적화된다"고 했죠. 오늘은 그 최적화를 실제로 하는 엔진, **Catalyst**의 내부를 열어 봅니다. 아래 `EXPLAIN` 출력은 전부 **PySpark 4.3.0**(로컬)으로 직접 뽑은 것입니다.

**새 용어 한 줄 정의**

| 용어 | 쉬운 정의 |
|---|---|
| Catalyst | Spark SQL의 **쿼리 옵티마이저**. 쿼리를 트리로 바꾸고 규칙을 적용해 더 나은 트리로 고친다 |
| 논리 계획(logical plan) | "**무엇을**" 할지만 적은 트리(조인한다, 거른다). 어떻게 할지는 아직 없음 |
| 물리 계획(physical plan) | "**어떻게**" 할지 정한 트리(브로드캐스트 해시 조인으로, 해시 집계로) |
| 규칙(Rule) | 트리를 받아 트리를 돌려주는 변환 함수. 예: 필터를 아래로 내리는 규칙 |
| 카탈로그(catalog) | 테이블·컬럼·함수 이름과 타입을 알려 주는 **이름 사전**(Hive 메타스토어, Iceberg 카탈로그 등) |
| 코드 생성(codegen) | 계획 여러 단계를 **자바 코드 한 덩어리**로 만들어 실행 시점에 컴파일하는 것 |
| Tungsten | 메모리·CPU 효율을 높이는 실행 엔진 개선 묶음. 이진 행 형식, 직접 메모리 관리, 코드 생성 |
| JIT | Just-In-Time 컴파일. JVM이 자주 도는 바이트코드를 기계어로 바꿔 빠르게 만드는 것 |

## 큰 그림

```mermaid
flowchart TB
  IN["SQL 문자열 / DataFrame 코드"] --> P["① 파싱<br/>Unresolved 논리 계획"]
  P -->|"카탈로그 조회"| A["② 분석<br/>Analyzed 논리 계획<br/>(이름·타입 확정)"]
  A -->|"규칙 기반 + (옵션) 비용 기반"| O["③ 논리 최적화<br/>Optimized 논리 계획"]
  O -->|"전략으로 후보 생성 → 선택"| PH["④ 물리 계획<br/>SparkPlan (조인·집계 방식 확정)"]
  PH -->|"Exchange 삽입 · 코드 생성 묶기"| CG["⑤ Whole-Stage Codegen<br/>자바 소스 → Janino 컴파일 → JVM 바이트코드"]
  CG --> RDD["RDD[InternalRow] 태스크로 실행<br/>(Tungsten: UnsafeRow · 관리 메모리)"]
  AQE["AQE (4.x 기본 on)<br/>셔플 끝날 때마다 실제 통계로 재계획"] -.-> PH
```

| `EXPLAIN EXTENDED` 블록 | Catalyst 단계 |
|---|---|
| `== Parsed Logical Plan ==` | ① 파싱 결과(이름 미해석, `'` 표시) |
| `== Analyzed Logical Plan ==` | ② 분석 결과(맨 위에 결과 스키마, 컬럼에 `#id`) |
| `== Optimized Logical Plan ==` | ③ 최적화 규칙 적용 후 |
| `== Physical Plan ==` | ④ 물리 계획 + ⑤ 코드 생성 묶음(`*(n)`) |

**오늘 계속 쓰는 예제** — 매출(`sales`: id, dept, amt, memo) × 부서(`depts`: dept, name, 10행)

```python
s = spark.read.parquet("sales"); d = spark.read.parquet("depts")
q = (s.join(d, "dept")
       .filter(F.col("amt") > F.lit(100) + F.lit(50))
       .groupBy("name").agg(F.sum("amt").alias("total")))
q.explain("extended")
```

---

## 1. 트리와 규칙 — Catalyst가 일하는 방식

**한 줄 정의**: Catalyst는 쿼리를 **트리**(노드 = 연산자·표현식)로 표현하고, **규칙(Rule)** 을 패턴 매칭으로 적용해 트리를 바꾼다. 규칙들은 **배치(batch)** 로 묶여 트리가 더 안 바뀔 때까지(고정점) 반복 적용된다.

**비유**: 원고 교정. 원고(트리)를 교정자 여러 명(규칙)이 차례로 돌려 본다. "중복 표현 삭제", "문장 순서 바꾸기" 같은 담당이 있고, 한 바퀴 돌았는데 고칠 게 남았으면 **더 안 고쳐질 때까지** 다시 돈다.

```mermaid
flowchart LR
  T1["Filter(amt > 100+50)<br/>└ Join<br/>&nbsp;&nbsp;&nbsp;├ sales<br/>&nbsp;&nbsp;&nbsp;└ depts"] -->|"ConstantFolding"| T2["Filter(amt > 150)<br/>└ Join ..."]
  T2 -->|"PushDownPredicates"| T3["Join<br/>├ Filter(amt > 150)<br/>│ └ sales<br/>└ depts"]
  T3 -->|"ColumnPruning"| T4["Join<br/>├ Project[dept, amt]<br/>│ └ Filter ...<br/>└ depts"]
```

| 구성 | 하는 일 |
|---|---|
| `TreeNode` | 논리 계획·물리 계획·표현식 모두 같은 트리 구조. `transform`으로 노드를 바꿈 |
| `Rule[LogicalPlan]` | 패턴(예: "Join 위의 Filter")을 찾으면 새 트리를 돌려줌, 아니면 그대로 |
| Batch | 규칙 묶음 + 반복 전략(한 번만 / 고정점까지) |
| 고정점(fixed point) | 한 바퀴 돌아도 트리가 안 바뀌는 상태 |

!!! tip "직접 보는 법"
    `spark.conf.set("spark.sql.planChangeLog.level", "WARN")` 후 `df.explain()`을 부르면 드라이버 로그에 `=== Applying Rule ...PushDownPredicates ===`처럼 **실제로 트리를 바꾼 규칙**과 전/후 트리가 찍힌다. 예제 쿼리에서는 `ResolveReferences` → … → `PushDownPredicates`, `ColumnPruning`, `CollapseProject`, `ConstantFolding`, `InferFiltersFromConstraints`가 찍혔다.

!!! warning "함정"
    규칙은 "항상 이득"이라고 가정하고 적용된다(규칙 기반). 데이터 크기를 보고 고르는 건 **물리 계획의 조인 선택**과 (켜져 있으면) **CBO**, 그리고 실행 중 **AQE**다. "Catalyst가 데이터 보고 다 알아서 한다"는 오해.

---

## 2. 분석(Analysis) — 이름과 타입을 확정한다

**한 줄 정의**: 파서가 만든 **미해석(Unresolved)** 계획의 테이블·컬럼·함수 이름을 **카탈로그**로 찾아 확정하고, 타입을 맞추는 단계. 없는 컬럼이면 여기서 `AnalysisException`.

**비유**: 주문서의 "아메리카노 큰 거"를 POS 메뉴판(카탈로그)에서 찾아 "Americano / Venti / 4,500원"이라는 **정식 품목 코드**로 바꾸는 일. 메뉴판에 없으면 주문 접수 단계에서 바로 거절.

**실제 출력(요약)**

```text
== Parsed Logical Plan ==
'Aggregate ['name], ['name, 'sum('amt) AS total#26]      ← ' = 아직 해석 안 된 이름
+- Filter (amt#20L > cast((100 + 50) as bigint))
   +- Project [dept#19L, id#18L, amt#20L, memo#21, name#23]
      +- Join Inner, (dept#19L = dept#22L)
         :- Relation [id#18L,dept#19L,amt#20L,memo#21] parquet
         +- Relation [dept#22L,name#23] parquet

== Analyzed Logical Plan ==
name: string, total: bigint                              ← 결과 스키마 확정
Aggregate [name#12], [name#12, sum(amt#9L) AS total#15L]
```

| 표시 | 의미 |
|---|---|
| `'name`, `'sum` | 작은따옴표 = **Unresolved**(아직 무엇인지 모름) |
| `amt#20L` | `#20` = **표현식 ID**(같은 이름이어도 서로 다른 컬럼 구분), `L` = long(bigint) |
| `cast((100 + 50) as bigint)` | 타입 강제 변환(Type Coercion) 규칙이 끼워 넣은 캐스트 |
| 맨 위 `name: string, total: bigint` | 분석이 끝나면 결과 스키마가 확정된다 |

!!! note "왜 Parsed에 이미 일부가 해석돼 있나"
    PySpark DataFrame API는 `s.join(d, "dept")`처럼 메서드를 부를 때마다 **즉시 분석**(eager analysis)을 해 두기 때문에, 순수 SQL 문자열만큼 `'`가 많이 보이지 않는다. 맨 위 집계만 아직 `'` 상태다. SQL `EXPLAIN EXTENDED SELECT ...`로 보면 `'UnresolvedRelation`부터 보인다.

!!! tip "실무 연결"
    Iceberg 테이블을 `spark.table("cat.db.orders")`로 읽으면, 분석 단계에서 **Iceberg 카탈로그**가 현재 스냅샷의 스키마를 돌려준다. 스키마 진화(컬럼 추가)를 한 직후 "컬럼이 없다"는 에러가 나면, 세션이 캐시한 테이블 메타데이터(카탈로그 캐시)가 옛 스냅샷을 보고 있는지부터 의심한다.

---

## 3. 논리 최적화 — 규칙으로 계획을 다듬는다

**한 줄 정의**: 분석된 논리 계획에 **의미를 바꾸지 않는** 최적화 규칙들을 적용해, 읽는 데이터와 계산량을 줄인 계획을 만든다.

**비유**: 이사 짐 싸기 전에 "버릴 물건 먼저 빼기(필터 먼저)", "안 쓰는 서랍은 통째로 두고 가기(컬럼 가지치기)", "계산기로 미리 합계 내 두기(상수 접기)".

**Analyzed → Optimized (실제 출력)**

```text
== Optimized Logical Plan ==
Aggregate [name#12], [name#12, sum(amt#9L) AS total#15L]
+- Project [amt#9L, name#12]
   +- Join Inner, (dept#8L = dept#11L)
      :- Project [dept#8L, amt#9L]                                         ← memo·id 버림
      :  +- Filter ((isnotnull(amt#9L) AND (amt#9L > 150)) AND isnotnull(dept#8L))  ← 조인 아래로
      :     +- Relation [id#7L,dept#8L,amt#9L,memo#10] parquet
      +- Filter isnotnull(dept#11L)                                        ← 추론된 필터
         +- Relation [dept#11L,name#12] parquet
```

| 규칙 | 전 → 후 | 효과 |
|---|---|---|
| `ConstantFolding` | `100 + 50` → `150` | 행마다 덧셈 안 함 |
| `PushDownPredicates` | 조인 **위** Filter → 조인 **아래**(sales 쪽) | 조인에 들어가는 행 감소 |
| `ColumnPruning` | 4컬럼 → `dept, amt`만 | 스캔·셔플 바이트 감소 |
| `InferFiltersFromConstraints` | 내부 조인 키 `dept = dept` → 양쪽에 `isnotnull(dept)` | NULL 키는 어차피 매칭 안 되므로 미리 제거 |
| `CollapseProject` | 연속 Project 두 개 → 하나 | 노드 수 감소 |

**규칙 기반 vs 비용 기반(CBO)**

| | 규칙 기반(RBO) | 비용 기반(CBO) |
|---|---|---|
| 판단 근거 | "이건 항상 이득" | **통계**(행 수·NDV·min/max·히스토그램)로 비용 추정 |
| 예 | 필터 내리기, 컬럼 가지치기 | 다중 조인 **순서 재배치**(`spark.sql.cbo.joinReorder.enabled`) |
| 기본 | 항상 켜짐 | `spark.sql.cbo.enabled` = **false** |
| 필요 조건 | 없음 | `ANALYZE TABLE ... COMPUTE STATISTICS [FOR COLUMNS ...]`로 통계 수집 |

`EXPLAIN COST`로 각 노드의 추정치를 볼 수 있다(통계 없으면 `sizeInBytes`만):

```text
== Optimized Logical Plan ==
Aggregate [...], Statistics(sizeInBytes=361.7 MiB)
+- Join Inner, (dept#8L = dept#11L), Statistics(sizeInBytes=522.4 MiB)   ← 행 수 모르면 곱으로 과대추정
   :- Project [dept#8L, amt#9L], Statistics(sizeInBytes=364.1 KiB)
   +- Filter isnotnull(dept#11L), Statistics(sizeInBytes=1469.0 B)
```

!!! warning "함정"
    통계가 없으면 조인 결과 크기를 **양쪽 크기의 곱**처럼 크게 잡는다(위 522 MiB — 실제 데이터는 수백 KB). 이 과대·과소 추정이 잘못된 조인 전략의 흔한 원인이다. 그래서 4.x에서는 실행 중 **실제** 크기로 다시 고르는 AQE가 사실상 안전망 역할을 한다.

!!! tip "튜닝 포인트"
    증상: 작은 차원 테이블과 조인하는데 `SortMergeJoin`이 나온다 → 확인: `EXPLAIN COST`의 그 쪽 `sizeInBytes`, `DESCRIBE EXTENDED`의 통계 → 조치: `ANALYZE TABLE` 실행, 또는 `broadcast()` 힌트, AQE가 켜져 있는지 확인.

---

## 4. 물리 계획 — "어떻게"를 고른다

**한 줄 정의**: 최적화된 논리 계획의 각 노드를 **전략(Strategy)** 들이 실제 실행 연산자(`SparkPlan`)로 바꾼다. 조인 방식·집계 방식이 여기서 정해지고, 데이터 분포 요구를 맞추려고 **`Exchange`(셔플)** 가 끼워진다.

**비유**: "서울→부산 이동"(논리)을 "KTX로, 8시 출발"(물리)로 정하는 일. 짐이 작으면 택배(브로드캐스트), 크면 이삿짐 트럭(셔플 조인).

**실제 물리 계획 (AQE 끔, 읽는 순서는 아래 → 위)**

```text
*(3) HashAggregate(keys=[name#5], functions=[sum(amt#2L)])                 ⑥ 최종 집계
+- Exchange hashpartitioning(name#5, 200), ENSURE_REQUIREMENTS             ⑤ 셔플(스테이지 경계)
   +- *(2) HashAggregate(keys=[name#5], functions=[partial_sum(amt#2L)])   ④ 부분 집계
      +- *(2) Project [amt#2L, name#5]
         +- *(2) BroadcastHashJoin [dept#1L], [dept#4L], Inner, BuildRight  ③ 조인
            :- *(2) Filter ((isnotnull(amt#2L) AND (amt#2L > 150)) AND ...)
            :  +- *(2) ColumnarToRow
            :     +- FileScan parquet [dept#1L,amt#2L] ...                  ① 큰 쪽 스캔
            :        PushedFilters: [IsNotNull(amt), GreaterThan(amt,150), IsNotNull(dept)]
            :        ReadSchema: struct<dept:bigint,amt:bigint>
            +- BroadcastExchange HashedRelationBroadcastMode(...)          ② 작은 쪽을 해시 테이블로 방송
               +- *(1) Filter isnotnull(dept#4L)
                  +- *(1) ColumnarToRow
                     +- FileScan parquet [dept#4L,name#5] ...
```

| 물리 연산자 | 뜻 | 어디서 왔나 |
|---|---|---|
| `FileScan parquet` | 파일 읽기. `PushedFilters`(소스로 내린 조건), `ReadSchema`(읽는 컬럼) | 논리 최적화의 필터 내리기·컬럼 가지치기 결과가 여기 반영 |
| `ColumnarToRow` | Parquet 벡터화 리더의 **컬럼 배치**를 행으로 변환 | `Batched: true`일 때 |
| `BroadcastHashJoin ... BuildRight` | 오른쪽(작은 쪽)으로 해시 테이블을 만들어 모든 익스큐터에 보냄 | 작은 쪽 추정 크기 ≤ `spark.sql.autoBroadcastJoinThreshold`(기본 10MB) |
| `HashAggregate (partial_sum)` → `Exchange` → `HashAggregate (sum)` | **부분 집계 → 셔플 → 최종 집계** 2단계 | SP3에서 본 맵 사이드 부분 집계 |
| `Exchange hashpartitioning(name, 200)` | 키 해시로 200개 파티션에 재분배 | `EnsureRequirements`가 "집계는 같은 키가 한곳에" 요구를 맞추려 삽입. 200 = `spark.sql.shuffle.partitions` |

```mermaid
flowchart TB
  subgraph S1["스테이지 A (codegen 1)"]
    D["depts 스캔 → Filter"] --> BX["BroadcastExchange<br/>(드라이버 거쳐 전 익스큐터로)"]
  end
  subgraph S2["스테이지 B (codegen 2)"]
    SC["sales 스캔 → Filter → Project"] --> J["BroadcastHashJoin"] --> PA["partial_sum"]
  end
  BX --> J
  PA -->|"Exchange = 셔플 경계"| S3
  subgraph S3["스테이지 C (codegen 3)"]
    F["최종 sum"]
  end
```

!!! warning "함정"
    `Exchange`는 **물리 계획에만** 있다. 논리 계획에는 셔플이라는 개념이 없다. "셔플이 몇 번 일어나나?"는 반드시 **Physical Plan의 `Exchange` 개수**로 센다(`BroadcastExchange`는 셔플이 아니라 방송).

!!! note "책(3.0) → 현재(4.x)"
    AQE가 **3.2부터 기본 on**이라, 지금 `explain()`의 맨 위에는 `AdaptiveSparkPlan isFinalPlan=false`가 붙고 `*(n)` 표시가 아직 없다(실행 전 초기 계획). 액션을 한 번 실행한 뒤 다시 `explain()`하면 `isFinalPlan=true`와 함께 `== Final Plan ==`(실제 실행된 계획: `ShuffleQueryStage`, `BroadcastQueryStage`, `AQEShuffleRead coalesced` 등)과 `== Initial Plan ==`이 같이 나온다. AQE 자체는 SP13에서 깊게 본다.

    ```text
    AdaptiveSparkPlan isFinalPlan=true
    +- == Final Plan ==
       ResultQueryStage 2
       +- *(3) HashAggregate(keys=[name#23], functions=[sum(amt#20L)])
          +- AQEShuffleRead coalesced            ← 200개 셔플 파티션을 실제 크기 보고 합침
             +- ShuffleQueryStage 1
                +- Exchange hashpartitioning(name#23, 200), ...
    ```

---

## 5. Whole-Stage Codegen — 여러 연산자를 반복문 하나로

**한 줄 정의**: 셔플 경계 사이의 연산자들(스캔→필터→프로젝트→조인→부분 집계)을 **자바 함수 하나**로 합쳐 생성·컴파일하는 기법. 물리 계획에서 **`*(n)`** 이 붙은 연산자들이 같은 생성 코드(codegen id `n`) 안에 들어간다.

**비유**: 공장 라인. 예전 방식(Volcano 반복자)은 공정마다 작업자가 따로 있어서 **부품 하나마다** "다음 거 주세요(`next()`)"를 외치며 손에서 손으로 넘긴다. Whole-Stage Codegen은 공정을 **한 사람이 한 작업대에서** 연달아 처리하는 것 — 넘겨주기 비용이 사라진다.

```mermaid
flowchart LR
  subgraph V["Volcano 반복자 (codegen 끔)"]
    direction TB
    v3["Project.next()"] -->|"가상 함수 호출"| v2["Filter.next()"]
    v2 -->|"가상 함수 호출"| v1["Scan.next()"]
  end
  subgraph W["Whole-Stage Codegen"]
    direction TB
    w["for (row in batch) {<br/>&nbsp;&nbsp;if (amt == null) continue;<br/>&nbsp;&nbsp;if (!(amt > 10)) continue;<br/>&nbsp;&nbsp;out = amt + 1;<br/>&nbsp;&nbsp;append(out);<br/>}"]
  end
```

**`explain("codegen")` 실제 출력 일부** — `filter(amt > 10).select(amt + 1)`

```text
Found 1 WholeStageCodegen subtrees.
== Subtree 1 / 1 (maxMethodCodeSize:265; ...) ==
*(1) Project [(amt#9L + 1) AS a#24L]
+- *(1) Filter (isnotnull(amt#9L) AND (amt#9L > 10))
   +- *(1) ColumnarToRow
      +- FileScan parquet [amt#9L] ...
Generated code:
/* 006 */ final class GeneratedIteratorForCodegenStage1 extends ...BufferedRowIterator {
/* 037 */       for (int columnartorow_localIdx_0 = 0; ...; columnartorow_localIdx_0++) {
/* 040 */           boolean columnartorow_isNull_0 = ...isNullAt(columnartorow_rowIdx_0);
/* 044 */           if (!filter_value_2) continue;          ← isnotnull(amt)
/* 047 */           filter_value_3 = columnartorow_value_0 > 10L;
/* 048 */           if (!filter_value_3) continue;          ← amt > 10
/* 056 */           project_value_0 = ...MathUtils.addExact(columnartorow_value_0, 1L, ...);  ← amt + 1 (ANSI: 오버플로 검사)
/* 060 */           append((columnartorow_mutableStateArray_3[2].getRow()));
```

| 왜 빠른가 | 설명 |
|---|---|
| 가상 함수 호출 제거 | 행마다 `next()` 연쇄 호출 대신 반복문 하나 |
| 중간 값이 **CPU 레지스터/지역 변수**에 | 연산자 사이에 행 객체를 만들어 넘기지 않음 |
| JIT 친화적 | 단순한 루프라 JVM이 인라인·루프 최적화를 잘 함 |

**코드 생성이 끊기는 곳**(= `*` 번호가 바뀌거나 `*`이 없는 연산자)

| 경계 | 예제에서 |
|---|---|
| `Exchange`(셔플) | `*(2)` 부분 집계 ↔ `*(3)` 최종 집계 |
| `BroadcastExchange` | `*(1)` depts 쪽 ↔ `*(2)` sales 쪽 |
| 파이썬 UDF `BatchEvalPython` | 아래 출력에서 `*(1)` → `*(2)` → `*(3)`으로 쪼개짐 |
| 코드 생성 미지원 연산자·너무 큰 함수 | `spark.sql.codegen.hugeMethodLimit`(65535바이트) 넘으면 그 부분은 codegen 없이 실행 |

```text
*(3) Project [pythonUDF0#29L AS a#27L]
+- BatchEvalPython [<lambda>(amt#9L)#26L], [pythonUDF0#29L]      ← * 없음: 파이썬 워커로 왕복
   +- *(2) Project [amt#9L]
      +- *(2) Filter (pythonUDF0#28L > 10)
         +- BatchEvalPython [<lambda>(amt#9L)#26L], [pythonUDF0#28L]
            +- *(1) ColumnarToRow
               +- FileScan parquet [amt#9L] ... PushedFilters: []          ← UDF 조건은 못 내림
```

| 설정 | 기본값(4.3.0 실측) | 의미 |
|---|---|---|
| `spark.sql.codegen.wholeStage` | `true` | Whole-Stage Codegen 사용 |
| `spark.sql.codegen.maxFields` | `100` | 출력 컬럼이 이보다 많으면 codegen 안 함(아주 넓은 테이블) |
| `spark.sql.codegen.hugeMethodLimit` | `65535` | 생성된 메서드 바이트코드가 이보다 크면 codegen 포기(JIT가 큰 메서드를 컴파일 안 함) |
| `spark.sql.codegen.fallback` | `true` | 생성 코드 컴파일 실패 시 codegen 없이 실행 |

!!! warning "함정"
    `spark.sql.codegen.wholeStage=false`로 끄면 `*`가 전부 사라지고 `FileScan ... Batched: false`가 된다 — 벡터화 리더의 컬럼 배치 처리까지 같이 빠진다. 디버깅용이지 튜닝용이 아니다.

!!! tip "튜닝 포인트"
    증상: 같은 스테이지인데 유난히 느리고 CPU만 높다 → 확인: Physical Plan에서 `*`가 없는 연산자, 드라이버 로그의 `hugeMethodLimit`/codegen 실패 경고, 컬럼 수(수백 개 넓은 테이블) → 조치: 파이썬 UDF를 내장 함수로, 너무 긴 `CASE WHEN`·컬럼 수백 개 `select`를 나누기.

---

## 6. Tungsten — 바이트로 다루는 실행 엔진

**한 줄 정의**: JVM 객체 대신 **이진 형식(`UnsafeRow`)** 과 Spark가 **직접 관리하는 메모리**로 데이터를 다뤄, 메모리 사용량·GC·CPU 캐시 미스를 줄이는 엔진 개선 묶음. Whole-Stage Codegen은 Tungsten의 2단계 핵심이다.

**비유**: 책장에 책을 **비닐 포장째(JVM 객체: 헤더·포인터)** 꽂지 않고, 표지를 떼고 **종이만 빽빽하게(이진 바이트)** 꽂는 것. 같은 칸에 훨씬 많이 들어가고, 꺼낼 때도 위치 계산으로 바로 찾는다.

```mermaid
flowchart LR
  subgraph J["JVM 객체 행"]
    j1["Row 객체 헤더"] --> j2["Long 객체(헤더+값)"]
    j1 --> j3["String 객체 → char[] 객체"]
  end
  subgraph U["UnsafeRow (연속 바이트)"]
    u1["null 비트맵"] --- u2["고정 8바이트 칸들<br/>(long 값 / 가변 필드의 offset+길이)"] --- u3["가변 길이 영역<br/>(UTF-8 문자열 바이트)"]
  end
```

| Tungsten 요소 | 하는 일 | 효과 |
|---|---|---|
| `UnsafeRow` 이진 행 | 한 행을 연속된 바이트로 저장 | 객체 헤더·포인터 없음 → 메모리↓, GC↓, 바이트 그대로 비교·해시·셔플 |
| 관리 메모리(Memory Manager) | 실행 메모리를 페이지 단위로 할당·해제, 오프힙 가능(`spark.memory.offHeap.enabled`) | 집계·정렬 해시맵이 GC 대상이 아님, 부족하면 **디스크 스필** |
| 캐시 친화 자료구조 | 정렬 시 (키 접두사 + 포인터) 배열 정렬 | CPU 캐시 적중률↑ |
| 코드 생성 | 위 5절 | 가상 호출 제거 |

!!! tip "실무 연결"
    - Spark UI 스테이지 상세의 **Peak execution memory**, **Shuffle spill (memory/disk)** 가 이 관리 메모리의 사용량이다. 스필이 크면 SP9(메모리 관리)에서 볼 `spark.executor.memory`·`spark.memory.fraction`·파티션 수 조정 대상.
    - Debezium CDC를 Iceberg로 `MERGE INTO`할 때 정렬·해시 집계가 이 메모리 위에서 돈다. `memo` 같은 큰 문자열 컬럼을 끝까지 끌고 다니면 `UnsafeRow` 가변 영역이 커져 스필이 는다 → 필요한 컬럼만 `select`(컬럼 가지치기가 소스에서 일어나게).

!!! note "책(3.0) → 현재(4.x)"
    `ColumnarToRow`가 보이는 것처럼, Parquet·ORC·캐시는 **컬럼 배치**로 읽고 codegen 안에서 행으로 바꾼다. 4.x 문서에는 Arrow 기반 캐시 포맷 옵션도 생겼다([Arrow Cache Format](https://spark.apache.org/docs/latest/sql-arrow-cache-format.html)). 행 기반 `UnsafeRow`가 연산자 사이의 기본 형식이라는 점은 그대로다.

---

## 7. EXPLAIN 읽기 — 모드와 체크리스트

| 모드 | PySpark | SQL | 보여 주는 것 |
|---|---|---|---|
| simple(기본) | `df.explain()` | `EXPLAIN ...` | 물리 계획만 |
| extended | `df.explain("extended")` / `explain(True)` | `EXPLAIN EXTENDED` | Parsed·Analyzed·Optimized·Physical 4개 |
| codegen | `df.explain("codegen")` | `EXPLAIN CODEGEN` | codegen 서브트리 + **생성된 자바 코드** |
| cost | `df.explain("cost")` | `EXPLAIN COST` | 최적화 논리 계획 + `Statistics(...)` 추정치 |
| formatted | `df.explain("formatted")` | `EXPLAIN FORMATTED` | 번호 붙은 개요 + 노드별 상세(긴 계획 읽기 좋음) |

**formatted 실제 출력(앞부분)**

```text
== Physical Plan ==
AdaptiveSparkPlan (11)
+- HashAggregate (10)
   +- Exchange (9)
      +- HashAggregate (8)
         +- Project (7)
            +- BroadcastHashJoin Inner BuildRight (6)
               :- Filter (2)
               :  +- Scan parquet  (1)
               +- BroadcastExchange (5)
                  +- Filter (4)
                     +- Scan parquet  (3)

(1) Scan parquet
Output [2]: [dept#8L, amt#9L]
PushedFilters: [IsNotNull(amt), GreaterThan(amt,150), IsNotNull(dept)]
ReadSchema: struct<dept:bigint,amt:bigint>
```

**읽는 순서와 체크리스트**

1. **아래(잎) → 위(뿌리)** 로 읽는다. 데이터는 아래에서 위로 흐른다.
2. `FileScan`: `ReadSchema`에 필요한 컬럼만 있나? `PushedFilters`·`PartitionFilters`에 조건이 들어갔나?
3. 조인 연산자: `BroadcastHashJoin` / `SortMergeJoin` / `ShuffledHashJoin` 중 무엇? 기대와 같나?
4. `Exchange` 개수 = 셔플 횟수(= 스테이지 경계). 줄일 수 있나?
5. `*(n)`이 끊기는 곳: `BatchEvalPython`·`ArrowEvalPython`(파이썬 UDF), 비-codegen 연산자.
6. AQE면 실행 후 `isFinalPlan=true`의 **Final Plan**을 본다(실제로 바뀐 조인·합쳐진 파티션).

**Spark UI에서는** — **SQL / DataFrame 탭** → 쿼리 클릭 → 노드 그래프(각 노드에 행 수·시간·크기 메트릭) + 아래 **Details**에 같은 EXPLAIN 텍스트. 스테이지 상세의 DAG에는 `WholeStageCodegen (2)`처럼 **codegen id**가 붙어 있어서, SQL 탭의 `*(2)` 연산자 묶음과 스테이지를 서로 맞춰 볼 수 있다.

!!! tip "실무 연결"
    배치 잡이 갑자기 느려졌을 때 가장 먼저: 같은 쿼리의 어제/오늘 **Final Plan**을 비교한다. 흔한 원인은 ① 조인이 `BroadcastHashJoin`에서 `SortMergeJoin`으로 바뀜(차원 테이블이 임계값을 넘음), ② `PushedFilters`가 비어 버림(필터 컬럼에 UDF·캐스트를 씌움), ③ `Exchange`가 하나 늘어남(조인 키와 집계 키가 달라짐).

---

## 한눈에 요약

1. Catalyst = **트리 + 규칙**. 파싱 → 분석(카탈로그로 이름·타입 확정) → 논리 최적화(규칙, 옵션 CBO) → 물리 계획(전략, `Exchange` 삽입) → 코드 생성.
2. `EXPLAIN EXTENDED` 4블록이 그 단계와 1:1. `'`는 미해석, `#id`는 표현식 ID.
3. 대표 규칙: `PushDownPredicates`·`ColumnPruning`·`ConstantFolding`·`InferFiltersFromConstraints` → 결과는 `FileScan`의 `PushedFilters`·`ReadSchema`에 보인다.
4. `*(n)` = 같은 Whole-Stage Codegen 묶음. `Exchange`·`BroadcastExchange`·파이썬 UDF에서 끊긴다. Tungsten은 `UnsafeRow` 이진 행 + 관리 메모리.
5. 4.x: AQE 기본 on(`AdaptiveSparkPlan`, 실행 후 Final Plan 확인), CBO 기본 off, ANSI 기본 on(생성 코드에 `addExact`).

## 출처

- 『러닝 스파크』 2판(2020) 3장 *Apache Spark's Structured APIs* — Spark SQL and the Underlying Engine, The Catalyst Optimizer
- [EXPLAIN](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-explain.html)
- [Performance Tuning — Leveraging Statistics · Join Strategy · Adaptive Query Execution](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
- [ANALYZE TABLE](https://spark.apache.org/docs/latest/sql-ref-syntax-aux-analyze-table.html)
- [Web UI — Stage detail · SQL Tab](https://spark.apache.org/docs/latest/web-ui.html)
- [SQL Migration Guide (ANSI 기본값 등)](https://spark.apache.org/docs/latest/sql-migration-guide.html)
- `EXPLAIN` 출력·설정 기본값: PySpark 4.3.0 로컬 실행으로 직접 확인(`spark.conf.get`)

문제는 대화에서 풀어요.
