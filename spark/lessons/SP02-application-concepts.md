# SP2 · 액션 한 번이 잡·스테이지·태스크로 쪼개지는 과정

책: 2장 *Downloading Apache Spark and Getting Started* — Using the Scala or PySpark Shell · Understanding Spark Application Concepts(Spark Application and SparkSession · Spark Jobs · Spark Stages · Spark Tasks) · Transformations, Actions, and Lazy Evaluation(Narrow and Wide Transformations) · The Spark UI · Your First Standalone Application

**오늘 목표**

1. **액션 1번 → 잡 → 스테이지 → 태스크**로 쪼개지는 규칙(셔플 = 스테이지 경계, 파티션 = 태스크)을 그림으로 그릴 수 있다.
2. **트랜스포메이션·액션·지연 평가**를 구분하고, 지연 평가가 왜 최적화와 장애 복구에 유리한지 말할 수 있다.
3. **좁은/넓은 의존성**을 연산자별로 가르고, 그게 `EXPLAIN`의 `Exchange`와 Spark UI의 스테이지 경계로 어떻게 보이는지 안다.

> 지난 단원과의 연결: SP1에서 "드라이버가 코드를 잡·스테이지·태스크로 쪼갠다"고만 했죠. 오늘은 **그 쪼개는 규칙**을 봅니다. SP1 약점이던 "셔플 뒤 파티션 수 = `spark.sql.shuffle.partitions`"도 3·4절에 다시 나옵니다.

**새 용어 한 줄 정의**

| 용어 | 쉬운 정의 |
|---|---|
| DAG | 방향은 있고 되돌아오는 길(순환)은 없는 작업 흐름도. "A 다음 B, B 다음 C"만 있다 |
| 리니지(lineage) | "이 데이터는 어떤 원본에 어떤 연산을 차례로 해서 만들었나"의 기록. 잃어버리면 이걸 보고 다시 계산한다 |
| 셔플(shuffle) | 데이터를 **키 기준으로 다시 나눠** 익스큐터끼리 주고받는 것. 디스크 쓰기 + 네트워크 + 직렬화가 든다 |
| 파이프라이닝 | 한 태스크가 행 하나를 `filter → select → withColumn`까지 **한 번에** 흘려보내는 것(중간 결과를 따로 저장하지 않음) |
| `Exchange` | `EXPLAIN`·SQL 탭에서 **셔플**을 뜻하는 물리 연산자 이름 |
| 클로저(closure) | 태스크와 함께 익스큐터로 보내지는 "함수 + 그 함수가 참조하는 변수들"의 묶음(직렬화돼서 복사본으로 간다) |

## 큰 그림

```mermaid
flowchart TB
  CODE["코드: read → filter → groupBy → agg → write"] -->|"트랜스포메이션은 계획만 쌓음 (지연 평가)"| PLAN["논리 계획 (DAG)"]
  PLAN -->|"액션 write() 호출"| JOB["잡 (Job)"]
  JOB -->|"셔플 경계에서 자름"| S0["스테이지 0<br/>read → filter → 부분 집계 → 셔플 쓰기"]
  JOB --> S1["스테이지 1<br/>셔플 읽기 → 최종 집계 → write"]
  S0 -->|"셔플 (Exchange)"| S1
  S0 -->|"입력 파티션 8개"| T0["태스크 8개"]
  S1 -->|"셔플 파티션 200개"| T1["태스크 200개"]
```

| 단위 | 무엇이 만드나 | 개수 규칙 | Spark UI 위치 |
|---|---|---|---|
| **애플리케이션** | `SparkSession` 생성 ~ `spark.stop()` | 드라이버 1 + 익스큐터 N | UI 하나(포트 4040) |
| **잡(Job)** | **액션** 1번 | 액션당 1개 이상(아래 함정 참고) | Jobs 탭 |
| **스테이지(Stage)** | 잡의 DAG를 **셔플 경계**에서 자른 조각 | 셔플 수 + 1 (대략) | Stages 탭 |
| **태스크(Task)** | 스테이지 × 파티션 | 스테이지의 **파티션 수와 같음** | 스테이지 상세의 Tasks 표 |

---

## 1. 셸과 SparkSession — 애플리케이션의 시작

**한 줄 정의**: `pyspark`·`spark-shell`을 띄우면 그 자체가 **드라이버**이고, 이미 만들어진 `spark`(SparkSession) 객체가 준비돼 있다.

**비유**: 셸은 "현장 소장이 이미 출근해 있는 사무실"이다. 들어가자마자 지시(코드)를 내리면 된다. 독립 실행 앱(`spark-submit`)은 소장을 직접 출근시키는 코드(`SparkSession.builder…getOrCreate()`)를 써야 한다.

| 방식 | 드라이버 | `spark` 객체 | 마스터 기본값 |
|---|---|---|---|
| `pyspark` / `spark-shell` | 셸 프로세스 | 자동 생성 | `local[*]`(코어 수만큼 스레드) |
| `spark-submit app.py` | `app.py` 실행 프로세스(client) 또는 클러스터 안(cluster) | 코드에서 `getOrCreate()` | `--master`로 지정 |
| `python app.py` (pip 설치 PySpark) | 그 Python 프로세스가 JVM 드라이버를 띄움 | 코드에서 `getOrCreate()` | `local[*]` |

```python
# pyspark 셸 안
>>> spark.version
'4.3.0'
>>> spark.sparkContext.master
'local[*]'
>>> spark.range(10).count()     # 액션 → 잡 1개 발생
10
```

!!! warning "함정"
    `getOrCreate()`는 이름 그대로 **이미 있으면 그걸 돌려준다**. 셸·노트북에서 `builder.config("spark.executor.memory","8g").getOrCreate()`를 다시 불러도 익스큐터는 이미 떠 있으므로 바뀌지 않는다(런타임에 바뀌는 건 `spark.sql.*` 같은 SQL 설정 일부뿐 — SP8에서 설정 우선순위를 본다).

!!! note "책(3.0) → 현재(4.x)"
    - 셸 로그 수준·프롬프트 모양 외에 큰 차이는 없지만, 4.x에는 **Spark Connect 셸**이 있다: `pyspark --remote "sc://호스트:15002"`. 이때 내 Python은 얇은 클라이언트이고 드라이버는 서버에 있다. Connect 세션에는 **`spark.sparkContext`가 없다**(RDD API를 못 씀).
    - Python 전용 가벼운 클라이언트 패키지 `pyspark-client`가 생겼다(JVM 없이 Connect 서버에 붙기만 함) — [Spark Connect 개요](https://spark.apache.org/docs/latest/spark-connect-overview.html).

---

## 2. 잡 · 스테이지 · 태스크 — 액션 하나가 쪼개지는 규칙

**한 줄 정의**: **액션**이 호출되면 드라이버가 **잡**을 만들고, 잡의 DAG를 **셔플 경계**에서 잘라 **스테이지**로 나누고, 스테이지마다 **파티션 하나당 태스크 하나**를 만들어 익스큐터 슬롯에 보낸다.

**비유**: 이사.

| 이사 | Spark |
|---|---|
| "이삿날" 한 번 | 잡(액션 1번) |
| 짐 싸기 → **트럭에 실어 옮기기** → 새 집에서 풀기 | 스테이지 경계 = 트럭(셔플). 짐이 다 실려야 출발할 수 있다 |
| 방마다 한 명씩 붙어서 짐 싸기 | 태스크(파티션마다 하나, 동시에) |

**드라이버 안에서 일어나는 순서**

```mermaid
sequenceDiagram
  participant C as 사용자 코드
  participant Q as SQL 엔진 (Catalyst)
  participant DS as DAGScheduler
  participant TS as TaskScheduler
  participant E as 익스큐터
  C->>Q: df.write.parquet(...) (액션)
  Q->>Q: 논리 계획 → 최적화 → 물리 계획 (SP4)
  Q->>DS: 잡 제출 (RDD DAG)
  DS->>DS: 셔플 의존성에서 끊어 스테이지 생성<br/>(뒤에서부터 거슬러 올라감)
  DS->>TS: 부모 스테이지부터: 파티션 수만큼 태스크 묶음(TaskSet) 제출
  TS->>E: 빈 슬롯에 태스크 배정 (데이터 로컬리티 고려, SP16)
  E-->>DS: 맵 출력(셔플 파일) 위치 보고
  DS->>TS: 부모가 모두 끝나면 다음 스테이지 제출
```

| 용어 | 쉬운 정의 |
|---|---|
| **DAGScheduler** | 드라이버 안에서 "스테이지 단위"로 계획하는 부품. 셔플 경계를 찾고, 어느 스테이지를 먼저 돌릴지 정한다 |
| **TaskScheduler** | 드라이버 안에서 "태스크 단위"로 슬롯에 배정하는 부품. 실패한 태스크 재시도(`spark.task.maxFailures` 기본 4)도 맡는다 |
| **ShuffleMapStage** | 결과를 셔플 파일로 쓰는 중간 스테이지 |
| **ResultStage** | 마지막 스테이지. 결과를 드라이버로 보내거나(`collect`) 저장소에 쓴다(`write`) |

!!! warning "함정 — '액션 1번 = 잡 1개'가 아닐 때"
    - **AQE(적응형 쿼리 실행, 4.x 기본 켜짐)**: 셔플이 있는 쿼리는 셔플 단계마다 먼저 실행해 통계를 보고 나머지를 다시 계획하므로, Jobs 탭에 **쿼리 하나가 잡 여러 개**로 보일 수 있다. 뒤쪽 잡에는 이미 끝난 앞 스테이지가 **skipped**(회색)로 표시된다.
    - `orderBy`(전역 정렬)는 범위 경계를 정하려고 **샘플링 잡**을 따로 돌린다.
    - `spark.read.csv(..., inferSchema=True)`는 트랜스포메이션처럼 보여도 **스키마를 알아내려고 데이터를 읽는 잡**이 즉시 뜬다(`header=True`만 줘도 첫 줄을 읽는 작은 잡이 뜬다).

!!! note "책(3.0) → 현재(4.x)"
    책 시점(3.0)에는 AQE가 **기본 꺼짐**이었고, 3.2부터 `spark.sql.adaptive.enabled=true`가 기본이다([Performance Tuning — AQE](https://spark.apache.org/docs/latest/sql-performance-tuning.html#adaptive-query-execution)). 그래서 책 그림보다 요즘 Jobs 탭에 잡·skipped 스테이지가 더 많이 보인다. AQE는 SP13에서 깊게.

---

## 3. 트랜스포메이션 · 액션 · 지연 평가

**한 줄 정의**: **트랜스포메이션**은 새 DataFrame을 "정의"만 하고(계산 안 함), **액션**은 실제 계산을 시작해 결과를 드라이버로 돌려주거나 저장소에 쓴다. 트랜스포메이션을 쌓아 두었다가 액션 때 한꺼번에 계산하는 것이 **지연 평가(lazy evaluation)**다.

**비유**: 식당 주문서. 손님이 "파스타, 마늘 빼고, 면은 덜 익게"라고 계속 말하는 동안(트랜스포메이션) 주방은 아직 불을 안 켠다. "이걸로 주세요!"(액션)를 듣고 나서야 **주문 전체를 보고** 가장 효율적인 순서로 요리한다(마늘을 애초에 안 꺼냄 = 필요 없는 컬럼을 안 읽음).

| 구분 | 예 (DataFrame) | 결과 | 잡 발생 |
|---|---|---|---|
| 트랜스포메이션 | `select` `filter`/`where` `withColumn` `join` `groupBy().agg()` `orderBy` `distinct` `repartition` `union` | 새 DataFrame (불변) | ❌ (계획만) |
| 액션 | `count` `collect` `show` `take`/`head` `first` `write…save` `foreach` `toPandas` | 값 · 화면 출력 · 저장 | ✅ |
| 헷갈리는 것 | `cache()`/`persist()` | 표시만 함 → **다음 액션 때** 채워짐 | ❌ |

**지연 평가가 주는 두 가지**

```mermaid
flowchart LR
  L["트랜스포메이션을 쌓아 둠<br/>(리니지 = 계획 DAG)"] --> O["① 최적화: 액션 시점에 전체를 보고<br/>필터를 소스로 내리기, 필요한 컬럼만 읽기,<br/>연산 합치기 (Catalyst, SP4)"]
  L --> F["② 장애 복구: 파티션을 잃으면<br/>리니지를 보고 그 파티션만 다시 계산"]
```

```python
orders = spark.read.parquet("s3://lake/orders/")          # 잡 없음 (Parquet는 메타데이터만)
big    = orders.where("amount > 100").select("user_id", "amount")   # 잡 없음
big.count()     # ← 여기서 비로소 잡. 실제로는 amount, user_id 컬럼만 읽고 필터를 스캔에 내린다
```

`big.explain()`으로 보면(보여주기용, 4.x 형식 요약):

```text
== Physical Plan ==
*(1) Project [user_id#3L, amount#5]
+- *(1) Filter (isnotnull(amount#5) AND (amount#5 > 100.0))
   +- *(1) ColumnarToRow
      +- FileScan parquet [user_id#3L,amount#5] Batched: true,
         PushedFilters: [IsNotNull(amount), GreaterThan(amount,100.0)],
         ReadSchema: struct<user_id:bigint,amount:double>
```

- `ReadSchema`에 두 컬럼만 → **컬럼 가지치기**, `PushedFilters` → **필터 푸시다운**. 지연 평가 덕분에 가능한 최적화다.
- `*(1)`은 **WholeStageCodegen** 묶음 번호(같은 번호 = 한 덩어리 코드로 합쳐 실행, SP4).

!!! warning "함정 — 클로저는 복사본이다"
    ```python
    counter = 0
    def inc(row):
        global counter
        counter += 1
    df.foreach(inc)
    print(counter)   # 클러스터에서는 0
    ```
    `inc`와 `counter`는 **직렬화된 복사본**으로 각 익스큐터에 간다. 익스큐터가 바꾸는 건 자기 복사본이고 드라이버의 `counter`는 그대로다(local 모드에서는 우연히 될 수도 있어 더 헷갈림). 전역 집계는 **어큐뮬레이터**나 그냥 `count()`·`agg`로 한다 — [RDD Programming Guide: Understanding closures](https://spark.apache.org/docs/latest/rdd-programming-guide.html#understanding-closures).

!!! tip "튜닝 포인트"
    | 증상 | 확인 위치 | 조치 |
    |---|---|---|
    | 같은 무거운 계산이 잡마다 반복(Jobs 탭에 같은 스캔이 여러 번) | Jobs 탭 Description, SQL 탭 | 액션이 여러 번이면 리니지를 **매번 처음부터** 다시 계산한다 → 재사용 지점에 `cache`(SP10) 또는 중간 테이블로 쓰기 |
    | 디버깅용 `count()`·`show()`가 곳곳에 있어 배치가 느림 | Jobs 탭 잡 개수 | 액션 = 잡. 운영 코드에서 확인용 액션 제거 |

!!! tip "실무 연결"
    Iceberg 테이블을 `spark.table("cat.db.orders").where("dt = '2026-12-13'")`로 읽으면, 지연 평가 덕분에 액션 시점에 필터가 Iceberg 스캔으로 내려가 **매니페스트 단계에서 파일을 걸러낸다**(Iceberg 과목의 스캔 계획과 같은 이야기).

---

## 4. 좁은 의존성 vs 넓은 의존성

**한 줄 정의**: 출력 파티션 하나가 입력 파티션 **하나(또는 고정된 몇 개)**만 필요하면 **좁은(narrow)**, 입력 파티션 **여러 개(전부)**가 필요하면 **넓은(wide)** 의존성이다. 넓은 의존성 = 셔플 = 스테이지 경계.

**비유**: 시험지 채점. "각 반 시험지를 그 반 선생님이 채점"은 반끼리 주고받을 게 없다(좁음). "과목별로 모아서 채점"하려면 모든 반 시험지를 섞어 과목별로 다시 나눠야 한다(넓음 = 셔플).

```mermaid
flowchart LR
  subgraph N["좁은 의존성 (filter, select)"]
    direction LR
    a0["P0"] --> b0["P0'"]
    a1["P1"] --> b1["P1'"]
    a2["P2"] --> b2["P2'"]
  end
  subgraph W["넓은 의존성 (groupBy, join)"]
    direction LR
    c0["P0"] --> d0["Q0"]
    c0 --> d1["Q1"]
    c1["P1"] --> d0
    c1 --> d1
    c2["P2"] --> d0
    c2 --> d1
  end
```

| 좁은 (스테이지 안에서 파이프라인) | 넓은 (셔플 → 새 스테이지) |
|---|---|
| `select` `filter`/`where` `withColumn` `drop` | `groupBy().agg()` `distinct` `dropDuplicates` |
| `map`·`mapPartitions`(RDD) `union` | `join`(브로드캐스트 조인이 아닐 때) |
| `coalesce(n)`(파티션을 **줄일** 때, 셔플 없이 합침) | `orderBy`/`sort`(전역 정렬) `repartition(n)` |
| 브로드캐스트 조인(큰 쪽은 셔플 안 함, SP11) | 윈도우 함수(`partitionBy`가 있으면 그 키로 셔플) |

**왜 셔플에서 스테이지를 끊나**: 좁은 연산은 행 하나를 받아 바로 다음 연산으로 넘길 수 있다(파이프라이닝). 넓은 연산은 **모든 입력 파티션을 다 본 뒤에야** 출력 파티션 하나를 완성할 수 있다 → 앞 단계가 셔플 파일을 다 써야 다음 단계가 시작된다.

`EXPLAIN`에서 넓은 의존성은 `Exchange`로 보인다(보여주기용):

```text
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- HashAggregate(keys=[state#17], functions=[sum(cnt#19)])
   +- Exchange hashpartitioning(state#17, 200), ENSURE_REQUIREMENTS, [plan_id=42]
      +- HashAggregate(keys=[state#17], functions=[partial_sum(cnt#19)])
         +- FileScan csv [state#17,cnt#19] ...
```

| 계획 조각 | 뜻 |
|---|---|
| 아래 `HashAggregate … partial_sum` | 셔플 **전**, 각 파티션 안에서 먼저 부분 합계(맵 측 결합 → 셔플 양 감소) |
| `Exchange hashpartitioning(state, 200)` | **셔플**: `state` 해시값으로 **200**개 파티션에 다시 나눔 ← `spark.sql.shuffle.partitions` |
| 위 `HashAggregate … sum` | 셔플 **후**, 같은 `state`끼리 모인 파티션에서 최종 합계 |
| `AdaptiveSparkPlan isFinalPlan=false` | AQE가 켜져 있고, 실행 전이라 아직 최종 계획이 아님 |

!!! warning "함정"
    - 셔플 뒤 스테이지의 태스크 수는 **입력 크기가 아니라** `spark.sql.shuffle.partitions`(기본 **200**)로 정해진다. 입력 크기(`maxPartitionBytes` 128MB)는 **읽기 스테이지**에만 적용된다(SP1 약점 복습). AQE가 켜져 있으면 실행 중에 작은 셔플 파티션을 합쳐서 200보다 줄어들 수 있다.
    - `coalesce`는 좁지만 **파티션을 크게 줄이면 앞 스테이지 전체의 병렬성까지 줄어든다**(같은 스테이지 안에 파이프라인되기 때문). 쓰기 직전 `coalesce(1)`이 앞의 무거운 계산까지 태스크 1개로 만들어 버리는 이유. 셔플을 감수하고 `repartition`이 나은 경우가 있다(SP12).

!!! tip "튜닝 포인트"
    | 증상 | 확인 위치 | 조치 |
    |---|---|---|
    | 스테이지가 생각보다 많다 | `EXPLAIN`의 `Exchange` 개수, Jobs 상세 DAG | 불필요한 `repartition`·`distinct`·중간 `orderBy` 제거, 같은 키 연산 몰기 |
    | Shuffle Write가 입력보다 큼 | Stages 탭 Input vs Shuffle Write | 셔플 **전에** `select`로 컬럼 줄이고 `filter` 먼저 |

!!! tip "실무 연결"
    CDC 적재에서 `MERGE INTO`는 대상 Iceberg 테이블과 변경분을 **조인**하므로 넓은 의존성(셔플)이 생긴다. 쓰기 분배 모드 `write.distribution-mode=hash`도 쓰기 직전에 테이블 파티션 키로 **셔플**을 하나 더 넣는다 — 그래서 `EXPLAIN`에 `Exchange`가 하나 더 보인다.

---

## 5. Spark UI 첫인상 — 어디서 무엇을 보나

**한 줄 정의**: 드라이버가 띄우는 웹 화면(기본 `http://<드라이버>:4040`, 쓰고 있으면 4041, 4042…)으로, 잡·스테이지·태스크·캐시·설정·익스큐터·SQL 계획을 실행 중에 보여 준다. 앱이 끝나면 사라지므로, 끝난 뒤 보려면 이벤트 로그 + 히스토리 서버(SP15).

```mermaid
flowchart LR
  J["Jobs<br/>액션별 잡, 상태·시간"] --> JD["잡 상세<br/>DAG 그림, 스테이지 목록"]
  JD --> S["Stages<br/>스테이지별 태스크 수 · Input · Shuffle R/W"]
  S --> SD["스테이지 상세<br/>태스크 지표 분포 (min·median·max)"]
  Q["SQL / DataFrame<br/>쿼리별 연산자 그래프 + 지표"] --> JD
  X["Executors<br/>코어 · 메모리 · GC · 실패"]
  ST["Storage<br/>캐시된 데이터"]
  EN["Environment<br/>실제 적용된 설정"]
```

| 탭 | 오늘 볼 것 | 나중에 깊게 |
|---|---|---|
| **Jobs** | 액션마다 잡 1행. 잡 상세의 **DAG visualization**에서 스테이지 상자와 사이의 셔플 | SP15 |
| **Stages** | `Tasks: Succeeded/Total`(= 파티션 수), `Input`(저장소에서 읽은 양), `Shuffle Read`/`Shuffle Write` | SP14(스큐), SP15 |
| **SQL / DataFrame** | 쿼리별 연산자 그래프: `Scan` → `WholeStageCodegen` 상자 → `Exchange` → … 각 노드에 `number of output rows`, `shuffle bytes written` 등 | SP4, SP15 |
| **Executors** | 익스큐터별 Cores, Active Tasks, GC Time, Failed Tasks | SP9 |
| **Storage** | `cache()` 한 데이터의 크기·메모리/디스크 비율 | SP10 |
| **Environment** | `spark.sql.shuffle.partitions` 등 **실제로 적용된 값** | SP8 |

**스테이지 상세에서 오늘 기억할 지표 4개**(나머지는 SP15)

| 지표 | 뜻 | 이상 신호 |
|---|---|---|
| Duration (min / median / max) | 태스크 실행 시간 분포 | max ≫ median → 스큐(SP14) |
| Shuffle Read Size / Records | 셔플로 받아온 양 | 특정 태스크만 큼 → 키 쏠림 |
| Spill (memory / disk) | 메모리에 안 들어가 디스크로 내린 양 | 0이 아니면 메모리 부족 신호(SP9) |
| GC Time | JVM 가비지 컬렉션 시간 | Duration의 10% 이상이면 메모리 압박 |

!!! warning "함정"
    - Jobs 탭의 **skipped 스테이지**는 실패가 아니다. 그 스테이지의 셔플 출력이 이미 있어서(앞 잡·AQE가 만들어 둠) **다시 안 돌린 것**이다.
    - Stages 탭 `Input`은 **저장소에서 읽은 바이트**이고, 셔플로 받은 양은 `Shuffle Read`에 따로 잡힌다. 둘을 더해 "읽은 양"으로 보면 안 된다.

!!! tip "튜닝 포인트 — 느린 잡을 볼 때의 첫 순서"
    1. **SQL 탭**에서 느린 쿼리를 찾고 연산자 그래프로 어디서 행 수·바이트가 튀는지 본다.
    2. 연결된 **잡 → 가장 오래 걸린 스테이지**로 들어간다.
    3. 스테이지 상세의 **Duration 분포 · Shuffle Read · Spill · GC**를 본다 → 스큐인지, 메모리인지, 그냥 일이 많은지 가른다.

---

## 6. 첫 독립 실행 앱 — M&M 집계로 처음부터 끝까지

**한 줄 정의**: 책의 예제(주별·색깔별 M&M 개수 CSV를 집계)를 `spark-submit`으로 돌리며, 지금까지의 개념이 한 번에 어떻게 보이는지 확인한다.

```python
# mnm_count.py
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as _sum, desc

spark = SparkSession.builder.appName("MnMCount").getOrCreate()   # 드라이버 시작

mnm = (spark.read.format("csv")
       .option("header", "true").option("inferSchema", "true")   # ← 여기서 이미 작은 잡들이 뜬다
       .load(sys.argv[1]))                                         # 컬럼: State, Color, Count

agg = (mnm.select("State", "Color", "Count")                        # 좁음
          .groupBy("State", "Color")                               # 넓음 → 셔플
          .agg(_sum("Count").alias("Total"))
          .orderBy(desc("Total")))                                 # 넓음 → 셔플(범위 분할)

agg.show(10, truncate=False)                                       # 액션
spark.stop()
```

```bash
spark-submit --master "local[4]" mnm_count.py data/mnm_dataset.csv
```

**이 앱에서 생기는 일**

| 코드 줄 | 잡? | 무슨 일 |
|---|---|---|
| `getOrCreate()` | ❌ | 드라이버 JVM·UI(4040) 시작 |
| `read…inferSchema` | ✅(작은 잡들) | 헤더·타입을 알아내려고 파일을 읽음 |
| `select → groupBy → agg → orderBy` | ❌ | 계획만 쌓임 |
| `show(10)` | ✅ | 실제 계산. 스캔 + 부분 집계 → 셔플 → 최종 집계 → 정렬 → 상위 10행만 드라이버로 |

`agg.explain()` 결과(보여주기용, 요약):

```text
AdaptiveSparkPlan isFinalPlan=false
+- Sort [Total#40L DESC NULLS LAST], true, 0
   +- Exchange rangepartitioning(Total#40L DESC NULLS LAST, 200), ENSURE_REQUIREMENTS
      +- HashAggregate(keys=[State#17, Color#18], functions=[sum(Count#19)])
         +- Exchange hashpartitioning(State#17, Color#18, 200), ENSURE_REQUIREMENTS
            +- HashAggregate(keys=[State#17, Color#18], functions=[partial_sum(Count#19)])
               +- FileScan csv [State#17,Color#18,Count#19] ...
```

- `Exchange`가 **2개** → 셔플 2번 → 스테이지 3개(스캔·부분집계 / 최종집계 / 정렬).
- `hashpartitioning` = `groupBy` 키로 나눔, `rangepartitioning` = 정렬을 위해 **값의 범위**로 나눔(경계를 정하려고 샘플링 잡이 따로 뜸).
- 둘 다 `200` = `spark.sql.shuffle.partitions`. 데이터가 작아도 200개로 나뉘고, AQE가 실행 중 작은 파티션들을 합친다.

!!! note "덧붙임 — `show()`·`limit`이 붙으면 계획이 바뀐다"
    `agg.orderBy(...).show(10)`처럼 **정렬 + 소수 행 수집**이면 옵티마이저가 전역 정렬 대신 `TakeOrderedAndProject`(각 파티션에서 상위 N개만 남기고 드라이버에서 합침)로 바꿀 수 있다. 그래서 `agg.explain()`과 `show()`가 실제로 돌린 계획(SQL 탭)이 다를 수 있다 — 실제로 돈 계획은 **SQL 탭**에서 확인한다.

!!! tip "Spark UI에서 보기"
    `local[4]`로 돌리면 Executors 탭에 `driver` 한 행(Cores 4)만 있고, Jobs 탭에는 `csv at …`(스키마 추론) 잡들과 `showString at …` 잡(들)이 보인다. AQE 때문에 `showString` 쪽이 잡 여러 개로 나뉘고 뒤 잡에 skipped 스테이지가 보일 수 있다.

!!! tip "실무 연결"
    운영 배치에서는 CSV `inferSchema` 대신 **스키마를 명시**한다(`.schema("State STRING, Color STRING, Count INT")`). 스키마 추론 잡이 사라지고, 날마다 타입이 바뀌는 사고도 막는다. Kafka(MSK) 메시지를 파싱할 때 `from_json`에 스키마를 주는 것도 같은 이유.

---

## 한눈에 요약

1. **액션 1번 → 잡(1개 이상) → 셔플 경계마다 스테이지 → 파티션마다 태스크.** 드라이버의 DAGScheduler가 스테이지를, TaskScheduler가 태스크 배정을 맡는다.
2. **트랜스포메이션은 계획만, 액션이 실행.** 지연 평가 덕분에 전체를 보고 최적화(컬럼 가지치기·필터 푸시다운)하고, 리니지로 잃은 파티션만 다시 계산한다.
3. **좁은 의존성**(select·filter·withColumn·coalesce)은 한 스테이지 안에서 파이프라인, **넓은 의존성**(groupBy·join·distinct·orderBy·repartition)은 셔플 = `Exchange` = 새 스테이지.
4. 셔플 뒤 태스크 수 = `spark.sql.shuffle.partitions`(200, AQE가 병합 가능). AQE·스키마 추론·정렬 샘플링 때문에 잡 수는 액션 수보다 많아질 수 있다.
5. Spark UI: Jobs(잡·DAG·skipped) → Stages(태스크 수·Input·Shuffle) → 스테이지 상세(Duration 분포·Spill·GC), SQL 탭(연산자 그래프·실제 계획).

## 출처

- 책: 『러닝 스파크』 2판 2장 *Downloading Apache Spark and Getting Started*
- [RDD Programming Guide — RDD Operations · Understanding closures · Shuffle operations](https://spark.apache.org/docs/latest/rdd-programming-guide.html#rdd-operations)
- [Web UI](https://spark.apache.org/docs/latest/web-ui.html) (Jobs · Stages · Stage detail · SQL Tab · SQL metrics)
- [Performance Tuning — Adaptive Query Execution](https://spark.apache.org/docs/latest/sql-performance-tuning.html#adaptive-query-execution) (`spark.sql.adaptive.enabled` 기본 true)
- [Configuration](https://spark.apache.org/docs/latest/configuration.html) (`spark.ui.port` 4040 · `spark.task.maxFailures` · `spark.sql.shuffle.partitions`)
- [Spark Connect Overview](https://spark.apache.org/docs/latest/spark-connect-overview.html) (`pyspark --remote`, `pyspark-client`)
- (문서 버전: Apache Spark v4.3.0 태그의 docs/)

문제는 대화에서 풀어요.
