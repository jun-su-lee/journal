---
title: 구조화 API — RDD의 구성·DataFrame(스키마+표현식)·Dataset·언제 무엇을
chapter: "3장 Apache Spark's Structured APIs"
days: [SP3]
updated: 2026-12-27
---

# 구조화 API (RDD → DataFrame · Dataset)

## 개요

**RDD는 "함수 하나"만 알고, DataFrame은 "어떤 컬럼을 어떤 식으로 계산하는지"까지 안다.** 아는 만큼 최적화한다(컬럼 가지치기·필터 푸시다운·조인 전략·`UnsafeRow` 이진 형식). 구조화 API는 RDD를 대체한 게 아니라 위에 얹힌 것이고, 실행은 결국 `RDD[InternalRow]` 태스크로 돈다. 학습자료: [SP3](../lessons/SP03-structured-apis.md). 기준 버전: 책 Spark 3.0 → 공식 문서 4.3.

## 그림으로 보기

```mermaid
flowchart TB
  RDD["RDD<br/>의존성 · 파티션 · compute 함수<br/>(안이 불투명)"]
  DF["DataFrame = 스키마 + 컬럼 표현식<br/>(Python·Scala·Java·R·SQL)"]
  DS["Dataset[T] = 타입 객체 + 인코더<br/>(Scala·Java만)"]
  DF --> CAT["Catalyst (SP4)"]
  DS --> CAT
  CAT --> TUN["Tungsten: UnsafeRow + 코드 생성"]
  TUN --> EXE["RDD[InternalRow] 태스크로 실행"]
  RDD -.->|"Catalyst를 건너뜀"| EXE
```

## 1. RDD의 세 구성 요소

- 한 줄 정의: **① 부모 RDD 의존성 ② 파티션 목록 ③ 파티션 하나를 계산하는 compute 함수**(+선택: 선호 위치·파티셔너).
- 비유: 레시피 카드 묶음 — 어느 재료(부모)에서, 몇 접시(파티션)로, 어떤 조리법(함수)인지. 조리법 안의 내용은 Spark가 읽지 못한다.
- 의존성 → 리니지로 재계산(내결함성), 파티션 → 병렬 실행. **못 하는 것**: 함수 안을 보는 최적화(필요한 컬럼만 읽기, 필터 내리기).
- `toDebugString`: 리니지·파티션 수·셔플 경계(`+-`)는 보이지만 "무엇을 계산하는지"는 없다.
- 함정: PySpark RDD는 모든 행이 JVM ↔ Python 워커를 pickle로 왕복.
- 4.x: Spark Connect에서는 RDD API를 쓸 수 없다(`spark.sparkContext` 없음).

## 2. 구조를 주면 생기는 일

- `groupBy().avg()` 물리 계획: `HashAggregate(partial_avg) → Exchange → HashAggregate(avg)` = **셔플 전 부분 집계**로 셔플 양 감소(맵 쪽에서 키별 (sum, count)).
- RDD로 같은 걸 짜면(`map → reduceByKey`) Spark는 그 의미를 모른다.

## 3. 데이터 타입과 스키마

| 방식 | 예 | 특징 |
|---|---|---|
| DDL 문자열 | `"id INT, name STRING"` | 짧고 재사용 쉬움 |
| `StructType` | `StructType([StructField(...)])` | 프로그래밍으로 조립 |
| `inferSchema=true` | — | **액션 전에 데이터를 훑는 잡이 뜸**(타입 추론) |

- 튜닝: 큰 CSV/JSON은 스키마를 고정해서 추론 잡을 없앤다.
- 함정: 파일 소스는 `nullable=False`를 보통 강제하지 않는다.
- 4.x: `TimestampNTZType`(3.4+), ANSI 인터벌 타입, **`spark.sql.ansi.enabled` 기본 true(4.0)** → `CAST('abc' AS INT)`가 에러(`try_cast`는 null).
- 실무: Debezium JSON은 `from_json(..., schema)`에 명시적 스키마. Iceberg `timestamptz` ↔ Spark `TIMESTAMP`, Iceberg `timestamp` ↔ `TIMESTAMP_NTZ`.

## 4. 컬럼과 표현식

| 쓰는 법 | 계획에서 |
|---|---|
| `col("hits") * 2`, `expr("hits * 2")` | `(hits#5 * 2)` — Catalyst가 읽음 |
| 파이썬 UDF | `pythonUDF0(hits#5)` + **`BatchEvalPython`**(Arrow면 `ArrowEvalPython`) — 행이 Python 워커로 감 |

- 튜닝: 증상(단순 변환인데 느림, 익스큐터 `python3` CPU 높음) → `EXPLAIN`에서 `BatchEvalPython` 확인 → 내장 함수, 안 되면 Pandas UDF.

## 5. Row와 흔한 연산 — EXPLAIN 읽기

| 조각 | 의미 |
|---|---|
| `ReadSchema: struct<CallType,City>` | **필요한 컬럼만 읽음**(컬럼 가지치기) |
| `PushedFilters: [...]` | 필터를 파일 리더로 내림(Parquet row group 통계로 건너뛰기) |
| `*(1)` | Whole-Stage Codegen 구간 번호(SP4) |

- 함정: 반복문 `withColumn` 수백 번 → `Project` 수백 겹 → 드라이버 분석 시간 폭증. `select`/`withColumns` 한 번으로.
- 실무: Iceberg `BatchScan`의 `filters=` → 매니페스트 min/max로 데이터 파일 건너뛰기.

## 6. Dataset (Scala·Java 전용)

- `DataFrame = Dataset[Row]`. T ↔ 이진 형식 변환은 **인코더**.

| 람다 `filter(d => d.temp > 25)` | 컬럼 `filter($"temp" > 25)` |
|---|---|
| `DeserializeToObject` → `<function1>` → `SerializeFromObject` | `Filter (temp > 25)` |
| `PushedFilters: []` | `PushedFilters: [GreaterThan(temp,25)]` |
| 행마다 JVM 객체 → GC 부담 | `UnsafeRow` 그대로 비교 |

- 함정: 타입 안전은 람다를 쓸 때만 오고, 람다를 쓰는 순간 Catalyst는 그 부분을 못 본다.

## 7. 무엇을 언제

| 기준 | RDD | DataFrame | Dataset |
|---|---|---|---|
| 언어 | 전부 | Python·Scala·Java·R·SQL | Scala·Java |
| 없는 컬럼 오류 | 컴파일 | 런타임(분석 단계) | 컴파일(람다) |
| Catalyst | ❌ | ✅ | ✅(람다 제외) |
| 언제 | 세밀한 파티션 제어, 서드파티 | **기본값** | 도메인 객체 타입 안전 |

- 4.x: Spark Connect는 분석이 지연(없는 컬럼 에러가 `show()`/`df.columns` 때). `df.schema` 접근마다 서버 RPC.

## 내가 헷갈렸던 점

- (2026-12-27) Dataset 람다 필터의 EXPLAIN을 "PushedFilters에 조건이 들어간다"로 골랐다. **람다는 불투명** → Deserialize → 함수 → Serialize, `PushedFilters: []`. 조건이 내려가는 건 **컬럼 표현식**으로 썼을 때다. (변형 문제는 맞힘)

## 관련 노트·출처

- [1장 분산 실행 구조](ch01-intro.md) · [2장 애플리케이션 개념](ch02-getting-started.md)
- 『러닝 스파크』 2판 3장
- https://spark.apache.org/docs/latest/sql-programming-guide.html
- https://spark.apache.org/docs/latest/sql-ref-datatypes.html
- https://spark.apache.org/docs/latest/sql-data-sources-csv.html
- https://spark.apache.org/docs/latest/sql-migration-guide.html
- https://spark.apache.org/docs/latest/spark-connect-gotchas.html
