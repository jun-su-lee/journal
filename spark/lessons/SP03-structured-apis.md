# SP3 · RDD에서 DataFrame으로 — 구조가 생기면 Spark가 무엇을 더 할 수 있나

책: 3장 *Apache Spark's Structured APIs* — Spark: What's Underneath an RDD? · Structuring Spark · The DataFrame API(Spark's Basic/Structured Data Types · Schemas and Creating DataFrames · Columns and Expressions · Rows · Common DataFrame Operations) · The Dataset API · DataFrames Versus Datasets · When to Use RDDs

🎬 [영상](https://claude.ai/artifact/Mauf2bhYTctrSm6gJ9ytoc) · 🃏 [그림카드](https://claude.ai/artifact/GHPAjz9qPZhjFtUrNR3fWF) — claude.ai에서 열려요

**오늘 목표**

1. **RDD의 세 가지 구성 요소**(의존성·파티션·compute 함수)와, 그 구조 때문에 Spark가 "안을 들여다볼 수 없다"는 한계를 말할 수 있다.
2. **DataFrame = 스키마(이름·타입) + 컬럼 표현식**이라서 Spark가 계획을 최적화하고 데이터를 이진 형식으로 압축해 다룰 수 있다는 것을 `EXPLAIN`으로 확인할 수 있다.
3. **DataFrame · Dataset · RDD**를 언어·타입 검사 시점·최적화 여부로 구분하고, 언제 무엇을 쓰는지 고를 수 있다.

> 지난 단원과의 연결: SP2에서 "트랜스포메이션은 계획만 쌓고 액션 때 실행한다"고 했죠. 오늘은 **그 계획이 무엇으로 쓰여 있느냐**(불투명한 함수 vs 읽을 수 있는 표현식)가 성능을 가른다는 이야기입니다. 그 계획을 최적화하는 엔진(Catalyst)은 다음 단원 SP4에서 깊게 봅니다.

**새 용어 한 줄 정의**

| 용어 | 쉬운 정의 |
|---|---|
| RDD | Resilient Distributed Dataset. "파티션으로 나뉜, 다시 계산할 수 있는 객체 묶음". Spark의 가장 밑바닥 데이터 단위 |
| 스키마(schema) | DataFrame의 **컬럼 이름과 타입 목록**. 표의 머리글 + 각 칸의 자료형 |
| 표현식(Expression) | `col("a") + 1`, `col("x") > 10`처럼 **Spark가 읽고 이해할 수 있는** 계산식. 실행 계획 안에 그대로 들어간다 |
| 불투명(opaque) 함수 | `lambda r: ...`처럼 Spark가 **안을 못 보는** 사용자 함수. "뭔가를 한다"는 것만 안다 |
| `Row` | DataFrame의 한 행을 담는 일반 객체. 필드를 이름이나 위치로 꺼낸다 |
| 인코더(Encoder) | Scala/Java의 타입 객체(예: case class) ↔ Spark 내부 이진 형식을 변환해 주는 번역기. Dataset의 핵심 |
| `UnsafeRow` | Spark 내부(Tungsten)가 행을 저장하는 **압축된 이진 형식**. JVM 객체가 아니라 바이트 배열이다 |

## 큰 그림

```mermaid
flowchart TB
  subgraph LOW["저수준: RDD"]
    R1["의존성 (어디서 왔나)"]
    R2["파티션 (어떻게 나뉘었나)"]
    R3["compute 함수 (Iterator → Iterator)<br/>Spark가 안을 못 봄"]
  end
  subgraph HIGH["구조화 API"]
    DF["DataFrame<br/>= 스키마 + 컬럼 표현식<br/>(Python·Scala·Java·R·SQL)"]
    DS["Dataset[T]<br/>= 타입 객체 + 인코더<br/>(Scala·Java만)"]
    SQL["Spark SQL"]
  end
  DF --> CAT["Catalyst 옵티마이저 (SP4)"]
  DS --> CAT
  SQL --> CAT
  CAT --> TUN["Tungsten 실행<br/>UnsafeRow 이진 형식 + 코드 생성"]
  TUN -->|"결국 실행은"| RDDX["RDD[InternalRow] 위에서 태스크로"]
  LOW -.->|"직접 쓰면 Catalyst를 건너뜀"| RDDX
```

| 한 줄로 | 의미 |
|---|---|
| 구조화 API는 RDD를 **대체**한 게 아니라 **위에 얹힌** 것이다 | 실행은 결국 RDD 태스크로 돈다(Spark UI에 `MapPartitionsRDD` 등이 보이는 이유) |
| 차이는 **Spark가 무엇을 아느냐** | RDD는 "함수 하나"만 알고, DataFrame은 "어떤 컬럼을 어떤 식으로 계산하는지"까지 안다 |
| 아는 만큼 최적화한다 | 컬럼 가지치기, 필터 내리기, 조인 순서·전략 선택, 이진 형식 압축 |

---

## 1. RDD 밑바닥 — 의존성 · 파티션 · compute 함수

**한 줄 정의**: RDD는 **① 부모 RDD에 대한 의존성 목록, ② 파티션 목록, ③ 파티션 하나를 계산하는 compute 함수** 세 가지로 정의된다(선택적으로 선호 위치·파티셔너가 더 있다).

**비유**: RDD는 "봉인된 레시피 봉투"다. 봉투 겉에는 "재료는 저 봉투(의존성)에서 오고, 8인분(파티션)으로 나눠 조리"라고만 쓰여 있고, 조리법(compute 함수)은 봉인돼 있다. 주방장(Spark)은 봉투를 그대로 실행할 수는 있지만 **"양파는 안 써도 되니 손질하지 말자"** 같은 판단은 못 한다.

| 구성 요소 | 하는 일 | 덕분에 가능한 것 |
|---|---|---|
| 의존성(dependencies) | 부모 RDD와 좁은/넓은 의존 관계 | **리니지로 재계산**(장애 복구), 셔플 경계로 스테이지 나누기(SP2) |
| 파티션(partitions) | 데이터를 나눈 조각 목록 | **병렬 실행**(파티션 = 태스크), 데이터 지역성 |
| compute 함수 | `Iterator[T] → Iterator[U]` | 파티션 하나를 실제로 계산 |

```mermaid
flowchart LR
  A["RDD A<br/>textFile (파티션 4)"] -->|"좁은 의존성<br/>map(lambda)"| B["RDD B"]
  B -->|"넓은 의존성<br/>reduceByKey"| C["RDD C<br/>(셔플)"]
  B -. "Spark가 아는 것: '어떤 함수가 있다'" .-> X["함수 내용 = ?"]
```

**왜 한계인가** — compute 함수가 **불투명**하기 때문이다.

| Spark가 모르는 것 | 그래서 못 하는 것 |
|---|---|
| 함수가 어떤 필드를 쓰는지 | 필요한 컬럼만 읽기(컬럼 가지치기) |
| 함수가 무엇을 걸러내는지 | 필터를 파일 스캔 쪽으로 내리기(프레디킷 푸시다운) |
| 객체 안의 데이터 타입 | 압축된 이진 형식 저장 → **JVM 객체 + Java/pickle 직렬화** 비용 |
| 연산들의 의미 | 순서 바꾸기·합치기·조인 전략 선택 |

```python
# RDD로 "나이 > 30인 사람의 이름별 평균 나이"
rdd = sc.parallelize([("Brooke", 20), ("Denny", 31), ("Jules", 30), ("TD", 35), ("Brooke", 25)])
avg = (rdd.map(lambda x: (x[0], (x[1], 1)))          # Spark: "람다 1"
          .reduceByKey(lambda a, b: (a[0]+b[0], a[1]+b[1]))  # "람다 2"
          .map(lambda x: (x[0], x[1][0] / x[1][1])))  # "람다 3"
print(avg.toDebugString().decode())
```

```text
(8) PythonRDD[3] at RDD at PythonRDD.scala
 |  MapPartitionsRDD[2] at mapPartitions at PythonRDD.scala
 |  ShuffledRDD[1] at partitionBy at ...
 +-(8) PairwiseRDD[0] at reduceByKey at ...
    |  PythonRDD[...] ...
    |  ParallelCollectionRDD[0] at readRDDFromFile ...
```

리니지(의존성 사슬)와 파티션 수 `(8)`, 셔플 경계 `+-`는 보이지만 **"무엇을 계산하는지"는 어디에도 없다**.

!!! warning "함정"
    PySpark RDD는 **모든 행이 Python 워커 프로세스로 왕복**한다(JVM → pickle → Python 실행 → pickle → JVM). Python 쪽은 행 하나하나가 Python 객체라 메모리도 크다. "PySpark는 느리다"는 말의 대부분은 사실 **RDD/파이썬 UDF 경로** 이야기다.

!!! note "책(3.0) → 현재(4.x)"
    - Spark Connect(4.x 원격 세션)에서는 **RDD API 자체를 쓸 수 없다**(`spark.sparkContext` 없음) — [Spark Connect 개요](https://spark.apache.org/docs/latest/spark-connect-overview.html). RDD는 점점 "엔진 내부 구현"이 되어 가는 중이다.

---

## 2. 구조를 주면 생기는 일 — "무엇을"만 말하고 "어떻게"는 Spark에게

**한 줄 정의**: 구조화 API는 **① 흔한 패턴을 고수준 연산자(`filter`, `groupBy`, `agg`, `join`)로 표현**하고, **② 데이터를 스키마로 설명**한다. 그러면 Spark가 **선언적으로 받은 "무엇을"을 스스로 "어떻게"로 바꾼다**.

**비유**: RDD는 "양파를 깍둑썰기 → 팬에 기름 → 3분 볶기…"를 하나하나 지시하는 것이고, DataFrame은 "카레 4인분, 양파 빼고"라고 **주문서**를 내는 것이다. 주문서를 받은 주방장은 양파를 아예 꺼내지 않고, 냄비를 두 개 동시에 쓸지 스스로 정한다.

같은 계산을 DataFrame으로:

```python
from pyspark.sql.functions import avg
df = spark.createDataFrame([("Brooke", 20), ("Denny", 31), ("Jules", 30), ("TD", 35), ("Brooke", 25)],
                           ["name", "age"])
df.groupBy("name").agg(avg("age")).explain()
```

```text
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- HashAggregate(keys=[name#0], functions=[avg(age#1L)])
   +- Exchange hashpartitioning(name#0, 200), ENSURE_REQUIREMENTS, [plan_id=..]
      +- HashAggregate(keys=[name#0], functions=[partial_avg(age#1L)])
         +- Scan ExistingRDD[name#0,age#1L]
```

| 계획에서 보이는 것 | 의미 |
|---|---|
| `avg(age#1L)` | Spark가 **"age의 평균"이라는 의미를 안다** — 람다가 아니다 |
| `partial_avg` → `Exchange` → `avg` | 셔플 **전에 부분 집계**(합·개수)를 먼저 해 셔플 양을 줄인다. RDD에서는 `reduceByKey`를 직접 골라야 얻던 효과 |
| `#0`, `#1L` | 컬럼마다 붙는 내부 ID(`L` = Long). 분석 단계에서 이름이 실제 컬럼에 연결됐다는 표시 |
| `hashpartitioning(name, 200)` | SP1·SP2 약점 복습: 셔플 뒤 파티션 수 = `spark.sql.shuffle.partitions`(기본 200, AQE가 런타임에 합칠 수 있음) |

**구조가 주는 이득 정리**

| 이득 | 어떻게 | 어디서 보이나 |
|---|---|---|
| 표현력·가독성 | 연산자가 의도를 드러냄 | 코드 |
| 최적화 | Catalyst가 계획을 고침(SP4) | `EXPLAIN`의 `Optimized Logical Plan` |
| 언어 간 동일 성능 | Python·Scala·SQL이 **같은 계획**으로 컴파일 | 언어를 바꿔도 같은 Physical Plan |
| 메모리·직렬화 절감 | 행을 `UnsafeRow` 이진 형식으로 보관 | Storage 탭 캐시 크기, 셔플 바이트 |

!!! tip "실무 연결"
    PySpark 배치에서 `df.rdd.map(...)`이나 `toPandas()` 없이 **DataFrame 연산자만으로** 짜면 Python 프로세스가 아예 끼지 않는다. 실행은 전부 JVM 안에서 돌고, Python은 계획만 만든다(SP1의 Py4J 이야기). 그래서 PySpark DataFrame과 Scala DataFrame의 속도는 사실상 같다.

---

## 3. 데이터 타입과 스키마 — DDL 문자열 vs `StructType`

**한 줄 정의**: 스키마는 `StructType`(= `StructField(이름, 타입, nullable)`의 목록)이다. **읽기 전에 스키마를 정해 주면** 추론 비용이 없고 타입 오류를 일찍 잡는다.

**비유**: 스키마 추론은 "택배 상자를 몇 개 열어 보고 내용물 목록을 짐작하는 것"이다. 상자를 한 번 더 다 훑어야 하고, 앞쪽 상자에 없던 물건이 뒤에서 나오면 목록이 틀린다.

### 3-1. 타입 한눈에 (PySpark 기준)

| 분류 | Spark 타입 | Python 값 | SQL 이름 |
|---|---|---|---|
| 정수 | `ByteType`·`ShortType`·`IntegerType`·`LongType` | `int` | `TINYINT`·`SMALLINT`·`INT`·`BIGINT` |
| 실수 | `FloatType`·`DoubleType` | `float` | `FLOAT`·`DOUBLE` |
| 고정소수 | `DecimalType(p, s)` | `decimal.Decimal` | `DECIMAL(p,s)` |
| 문자 | `StringType` (+ `VarcharType(n)`·`CharType(n)`은 테이블 스키마 전용) | `str` | `STRING` |
| 날짜·시간 | `DateType`·`TimestampType`(LTZ)·`TimestampNTZType`·`TimeType`(4.x) | `date`·`datetime`·`time` | `DATE`·`TIMESTAMP`·`TIMESTAMP_NTZ`·`TIME` |
| 이진·논리 | `BinaryType`·`BooleanType` | `bytearray`·`bool` | `BINARY`·`BOOLEAN` |
| **복합** | `ArrayType(e)`·`MapType(k, v)`·`StructType([...])` | `list`·`dict`·`Row` | `ARRAY<>`·`MAP<>`·`STRUCT<>` |

### 3-2. 스키마 정하는 두 가지 방법

```python
# ① DDL 문자열 — 짧고 SQL과 같음
schema = "id INT, first STRING, last STRING, url STRING, published STRING, hits INT, campaigns ARRAY<STRING>"

# ② 프로그래밍 방식 — 동적으로 만들 때
from pyspark.sql.types import *
schema = StructType([
    StructField("id", IntegerType(), False),
    StructField("hits", IntegerType(), True),
    StructField("campaigns", ArrayType(StringType()), True),
])
df = spark.read.schema(schema).json("/data/blogs.json")
df.printSchema()
```

```text
root
 |-- id: integer (nullable = false)
 |-- hits: integer (nullable = true)
 |-- campaigns: array (nullable = true)
 |    |-- element: string (containsNull = true)
```

### 3-3. 스키마 추론의 비용

| 소스 | 추론 동작 | 관련 옵션(기본값) |
|---|---|---|
| CSV | `inferSchema=true`면 **데이터를 한 번 더 훑는다**(잡이 하나 더 생김) | `inferSchema`(false → 전부 string), `samplingRatio`(1.0) |
| JSON | 스키마를 안 주면 기본으로 훑어서 추론 | `samplingRatio`(1.0) |
| Parquet·ORC | **파일 footer의 스키마**를 읽음(데이터 스캔 아님) | `mergeSchema`(false) |
| Iceberg 테이블 | **테이블 메타데이터의 스키마**를 사용 | — |

```mermaid
sequenceDiagram
  participant U as 코드
  participant D as 드라이버
  participant E as 익스큐터
  U->>D: spark.read.option("inferSchema","true").csv(path)
  D->>E: 잡 ①: 파일을 훑어 타입 추론 (read인데 잡이 뜸)
  E-->>D: 컬럼 타입
  U->>D: df.groupBy(...).count().show()
  D->>E: 잡 ②: 실제 계산 (파일을 또 읽음)
```

!!! warning "함정"
    - `spark.read...csv()`는 트랜스포메이션처럼 보이지만 **`inferSchema`나 `header` 처리 때문에 잡이 바로 뜰 수 있다**. Spark UI Jobs 탭에 "아직 액션 안 했는데 잡이 있네?"의 정체.
    - `nullable=False`라고 선언해도 파일 읽기에서는 **강제되지 않는 경우가 많다**(파일 소스는 보통 nullable로 바꿔 읽음). 제약을 믿고 null 처리를 빼지 말 것.

!!! tip "튜닝 포인트"
    - **증상**: 큰 CSV/JSON 읽기가 유난히 느리고 Jobs 탭에 읽기 잡이 2개.
    - **확인**: Jobs 탭에서 `csv at ...`/`json at ...` 잡이 계산 잡보다 먼저 있음.
    - **조치**: 스키마를 DDL 문자열로 고정(`.schema(...)`). 모르면 작은 샘플로 한 번 추론해 `df.schema.simpleString()`을 저장해 두고 재사용.

!!! tip "실무 연결"
    - Debezium → MSK의 JSON 값을 Spark로 읽을 때 `from_json(col("value").cast("string"), schema)`에 **명시적 스키마**를 준다. 스트리밍은 추론 자체가 기본적으로 막혀 있다(SP17~).
    - Iceberg 타입 대응: Iceberg `timestamptz` ↔ Spark `TIMESTAMP`(LTZ), Iceberg `timestamp`(존 없음) ↔ Spark `TIMESTAMP_NTZ`. Snowflake의 `TIMESTAMP_NTZ`/`TIMESTAMP_TZ`와 섞일 때 시간이 밀리는 사고의 대부분이 여기서 난다.

!!! note "책(3.0) → 현재(4.x)"
    - `TimestampNTZType`(3.4+), `TimeType`(4.x), ANSI 인터벌 타입 `YearMonthIntervalType`/`DayTimeIntervalType`(3.2+, 책의 `CalendarIntervalType` 리터럴을 대체), 공간 타입 `GeometryType`/`GeographyType`(4.x)이 추가됐다 — [데이터 타입](https://spark.apache.org/docs/latest/sql-ref-datatypes.html).
    - **4.0부터 `spark.sql.ansi.enabled` 기본값이 `true`**다. 책 시절엔 `CAST('abc' AS INT)`가 조용히 `null`이었지만, 지금은 **에러**가 난다(`try_cast`를 쓰면 null) — [마이그레이션 가이드](https://spark.apache.org/docs/latest/sql-migration-guide.html).

---

## 4. 컬럼과 표현식 — Spark가 "읽을 수 있는" 계산

**한 줄 정의**: `col("hits") * 2`, `expr("hits > 10000")`는 값을 바로 계산하지 않고 **표현식 트리(Expression)**를 만든다. 이 트리가 계획에 들어가므로 Spark가 내용을 분석·최적화할 수 있다.

**비유**: 표현식은 "계산기 버튼을 누른 결과"가 아니라 **"계산식이 적힌 메모"**다. 메모라서 옵티마이저가 읽고 "이건 상수끼리 곱이니 미리 계산해 두자"처럼 고쳐 쓸 수 있다.

```mermaid
flowchart TB
  F["Filter"] --> GT["GreaterThan"]
  GT --> M["Multiply"]
  M --> A["AttributeReference hits#5"]
  M --> L1["Literal 2"]
  GT --> L2["Literal 10000"]
```

```python
from pyspark.sql.functions import col, expr
df.select(expr("hits * 2")).show(2)        # SQL 식 문자열
df.select(col("hits") * 2).show(2)          # 컬럼 객체
df.withColumn("big", col("hits") > 10000)   # 새 컬럼(boolean)
df.sort(col("id").desc())                   # 정렬도 컬럼 표현식
```

| 쓰는 법 | 결과 | 계획 안 모습 |
|---|---|---|
| `col("hits") * 2` / `df.hits * 2` / `df["hits"] * 2` | 같은 Column | `(hits#5 * 2)` |
| `expr("hits * 2")` | 같은 Column (SQL 파서 경유) | `(hits#5 * 2)` |
| `F.udf(lambda h: h * 2)(col("hits"))` | Column이지만 **불투명** | `pythonUDF0(hits#5)` + `BatchEvalPython` 노드 |

!!! warning "함정"
    `col("hits") * 2`와 파이썬 UDF로 쓴 `h * 2`는 결과가 같아도 계획이 전혀 다르다. UDF는 `BatchEvalPython`(Arrow UDF면 `ArrowEvalPython`) 노드가 생기며 **행이 Python 워커로 넘어간다**. 내장 함수(`pyspark.sql.functions`)로 표현할 수 있으면 항상 내장 함수가 먼저다.

!!! tip "튜닝 포인트"
    - **증상**: 단순 컬럼 변환인데 스테이지가 느리고, 익스큐터에 `python3` 프로세스 CPU가 높음.
    - **확인**: `EXPLAIN`/SQL 탭에서 `BatchEvalPython`·`ArrowEvalPython` 노드.
    - **조치**: 내장 함수로 바꾸기 → 어렵다면 Pandas UDF(Arrow, 배치 단위 전송)로(SP6에서 자세히).

---

## 5. Row와 흔한 DataFrame 연산

**한 줄 정의**: `Row`는 한 행을 담는 **일반(제네릭) 객체**다. DataFrame 연산은 대부분 `DataFrameReader` → 프로젝션·필터 → 집계 → `DataFrameWriter` 흐름이다.

```python
from pyspark.sql import Row
r = Row(6, "Reynold", "Xin", ["twitter", "LinkedIn"])
r[1]                         # 'Reynold' — 위치로 접근
Row(name="TD", age=35).name  # 이름으로 접근
```

| 연산 | 예시 | 종류(SP2) | 계획 노드 |
|---|---|---|---|
| 읽기 | `spark.read.format("parquet").load(p)` | — | `FileScan parquet` |
| 프로젝션 | `select("a", "b")` | 좁은 | `Project` |
| 필터 | `where(col("a") > 1)` / `filter` | 좁은 | `Filter` (+ 스캔의 `PushedFilters`) |
| 컬럼 추가·이름 변경·삭제 | `withColumn`, `withColumnRenamed`, `drop` | 좁은 | `Project` |
| 집계 | `groupBy("k").agg(count("*"))` | **넓은** | `HashAggregate` + `Exchange` |
| 정렬 | `orderBy(desc("cnt"))` | **넓은** | `Sort` + `Exchange rangepartitioning` |
| 쓰기 | `df.write.mode("overwrite").parquet(p)` / `.saveAsTable(t)` | 액션 | 쓰기 커맨드 |

**프로젝션·필터가 스캔까지 내려가는 모습** (Parquet 예):

```python
(spark.read.parquet("/data/fire_calls")
   .select("CallType", "City")
   .where(col("City") == "SF")
   .explain())
```

```text
*(1) Filter (isnotnull(City#3) AND (City#3 = SF))
+- *(1) ColumnarToRow
   +- FileScan parquet [CallType#1,City#3] Batched: true,
        PushedFilters: [IsNotNull(City), EqualTo(City,SF)],
        ReadSchema: struct<CallType:string,City:string>
```

| 보이는 것 | 뜻 |
|---|---|
| `ReadSchema: struct<CallType,City>` | 수십 개 컬럼 중 **2개만 읽음**(컬럼 가지치기) |
| `PushedFilters` | 필터를 **파일 리더에 전달** → Parquet row group 통계로 건너뛰기 |
| `*(1)` | Whole-Stage Codegen으로 묶인 구간 번호(SP4) |

!!! warning "함정"
    `withColumn`을 반복문에서 수백 번 부르면 `Project`가 수백 겹 쌓여 **드라이버의 분석·최적화 시간**이 폭증한다. 여러 컬럼은 `select(*cols)`나 `withColumns({...})`(3.3+) 한 번으로.

!!! tip "실무 연결"
    Iceberg 테이블을 읽을 때도 같은 원리다: `select`·`where`가 Iceberg 스캔으로 내려가 **매니페스트의 컬럼 통계(min/max)로 데이터 파일 자체를 건너뛴다**. `EXPLAIN`에서 `BatchScan` 노드의 `filters=`로 확인한다.

---

## 6. Dataset — 타입이 있는 DataFrame (Scala·Java 전용)

**한 줄 정의**: `Dataset[T]`는 **강타입** 객체(T) 컬렉션이고, `DataFrame`은 `Dataset[Row]`의 별칭이다. T ↔ 내부 이진 형식 변환은 **인코더**가 한다. **Python·R에는 Dataset이 없다.**

**비유**: DataFrame은 "칸 이름이 적힌 엑셀 표", Dataset은 **"그 표의 각 행을 `Person` 양식지로 출력해 손에 쥔 것"**이다. 양식지라 오타(없는 필드)를 컴파일러가 잡아 주지만, 양식지로 인쇄했다 다시 표로 옮기는 비용(역직렬화·직렬화)이 든다.

```scala
case class DeviceIoT(device_name: String, temp: Long, cca3: String)
val ds = spark.read.json("/data/iot.json").as[DeviceIoT]

ds.filter(d => d.temp > 25)          // 람다: 타입 안전하지만 불투명
ds.filter($"temp" > 25)              // 컬럼 표현식: 최적화 가능
```

```text
-- 람다 버전 EXPLAIN (요약)
*(1) SerializeFromObject [...]
+- *(1) Filter <function1>.apply
   +- *(1) DeserializeToObject newInstance(class DeviceIoT)
      +- FileScan json [cca3, device_name, temp] PushedFilters: []
```

| 람다 `filter(d => ...)` | 컬럼 `filter($"temp" > 25)` |
|---|---|
| `DeserializeToObject` → `<function1>` → `SerializeFromObject` | `Filter (temp > 25)` 한 줄 |
| `PushedFilters: []` — 스캔으로 못 내림 | `PushedFilters: [GreaterThan(temp,25)]` |
| 행마다 JVM 객체 생성 → GC 부담 | `UnsafeRow` 그대로 비교 |

!!! warning "함정"
    Dataset의 "타입 안전"은 **람다를 쓸 때만** 온다. 람다를 쓰는 순간 Catalyst는 그 부분을 못 본다. 그래서 Scala 팀도 성능이 중요한 경로에서는 컬럼 표현식을 쓰고, 경계에서만 `.as[T]`로 타입을 붙이는 경우가 많다.

---

## 7. DataFrame vs Dataset vs RDD — 무엇을 언제

```mermaid
flowchart TB
  Q1{"Python/R 인가?"} -->|"예"| DF["DataFrame"]
  Q1 -->|"아니오 (Scala/Java)"| Q2{"컴파일 시점 타입 안전이<br/>꼭 필요한가?"}
  Q2 -->|"아니오"| DF
  Q2 -->|"예"| DS["Dataset[T]<br/>(가능하면 컬럼 표현식 위주)"]
  DF --> Q3{"구조화 API로 표현 불가?<br/>(물리 파티션 배치를 직접 제어 등)"}
  Q3 -->|"예, 드물게"| RDD["RDD"]
```

| 기준 | RDD | DataFrame | Dataset |
|---|---|---|---|
| 언어 | 전부(Python은 느림) | Python·Scala·Java·R·SQL | **Scala·Java** |
| 문법 오류(오타 메서드) | 컴파일(Scala) | 컴파일(Scala) | 컴파일 |
| **분석 오류(없는 컬럼)** | 컴파일(필드 접근이므로) | **런타임**(분석 단계) | **컴파일**(람다 사용 시) |
| Catalyst 최적화 | ❌ | ✅ | ✅(람다 부분 제외) |
| 저장 형식 | JVM/Python 객체 | `UnsafeRow` 이진 | `UnsafeRow` + 인코더 |
| 언제 | 서드파티 RDD 라이브러리, 세밀한 파티션 제어 | **기본값** | 도메인 객체로 타입 안전이 중요할 때 |

!!! note "책(3.0) → 현재(4.x)"
    - Spark Connect에서는 DataFrame **분석(스키마 해석)이 지연**된다: 없는 컬럼을 `filter`해도 바로 에러가 안 나고, `df.columns`·`show()` 때 서버에서 터진다. Classic은 트랜스포메이션 시점에 바로 에러 — [Spark Connect 주의점](https://spark.apache.org/docs/latest/spark-connect-gotchas.html).
    - 그 대신 Connect에서는 `df.columns`·`df.schema` 접근마다 **서버 RPC**가 생긴다. 반복문에서 스키마를 매번 읽는 코드는 느려진다.

---

## 한눈에 요약

1. RDD = 의존성 + 파티션 + **불투명한** compute 함수 → 복구·병렬은 되지만 최적화는 못 한다.
2. DataFrame = **스키마 + 컬럼 표현식** → Spark가 의미를 알아서 컬럼 가지치기·필터 푸시다운·부분 집계·이진 저장을 한다.
3. 스키마는 DDL 문자열이나 `StructType`으로 **미리 주는 게 기본**(CSV/JSON 추론은 데이터를 한 번 더 훑음).
4. 람다·파이썬 UDF는 계획 안의 블랙박스(`BatchEvalPython`, `DeserializeToObject`)다. 내장 함수를 먼저.
5. Python은 DataFrame이 답, Scala는 Dataset(경계에서 타입) + 컬럼 표현식, RDD는 정말 필요할 때만. 4.x는 ANSI 모드 기본 on.

## 출처

- 『러닝 스파크』 2판(2020) 3장 *Apache Spark's Structured APIs*
- [Spark SQL, DataFrames and Datasets Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html)
- [Data Types](https://spark.apache.org/docs/latest/sql-ref-datatypes.html)
- [CSV Files (inferSchema·samplingRatio)](https://spark.apache.org/docs/latest/sql-data-sources-csv.html)
- [SQL Migration Guide (ANSI 기본값 등)](https://spark.apache.org/docs/latest/sql-migration-guide.html)
- [Spark Connect Overview](https://spark.apache.org/docs/latest/spark-connect-overview.html) · [Spark Connect Gotchas](https://spark.apache.org/docs/latest/spark-connect-gotchas.html)

문제는 대화에서 풀어요.
