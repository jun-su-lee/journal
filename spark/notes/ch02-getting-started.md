---
title: Spark 애플리케이션 개념 — SparkSession·잡/스테이지/태스크·지연 평가·좁은/넓은 의존성·Spark UI
chapter: "2장 Downloading Apache Spark and Getting Started"
days: [SP2]
updated: 2026-12-15
---

# Spark 애플리케이션 개념

## 개요

**액션 1번 → 잡 → 셔플 경계마다 스테이지 → 파티션마다 태스크.** 트랜스포메이션은 계획(리니지)만 쌓고 액션이 실행을 일으킨다. 좁은 의존성은 한 스테이지 안에서 파이프라인, 넓은 의존성은 `Exchange`(셔플) = 새 스테이지. 학습자료: [SP2](../lessons/SP02-application-concepts.md). 기준 버전: 책 Spark 3.0 → 공식 문서 4.3.

## 그림으로 보기

```mermaid
flowchart LR
  A["액션<br/>count · write · collect"] --> J["잡"]
  J --> S1["스테이지 1<br/>Scan → filter → partial 집계"]
  S1 -- "Exchange<br/>(셔플 쓰기/읽기)" --> S2["스테이지 2<br/>최종 집계"]
  S1 --> T1["태스크 = 입력 파티션 수<br/>(maxPartitionBytes)"]
  S2 --> T2["태스크 = shuffle.partitions<br/>(200, AQE 병합)"]
```

## 1. SparkSession

- 한 줄 정의: 애플리케이션의 **단일 진입점**(2.0+, SQLContext·HiveContext 등을 통합). 셸에서는 `spark`로 이미 만들어져 있음.
- `builder...getOrCreate()`: 활성 세션이 있으면 **그대로 반환**. SQL 런타임 설정(`spark.sql.*`)은 반영될 수 있지만 `spark.executor.memory` 같은 **앱 시작 시 고정 설정은 바뀌지 않음**.
- 4.x: Spark Connect(`pyspark --remote`)면 클라이언트 세션이 원격 서버 세션에 붙는다.

## 2. 잡 · 스테이지 · 태스크

| 단위 | 생기는 기준 | 누가 만드나 |
|---|---|---|
| 잡 | 액션(+ 스키마 추론·정렬 샘플링·AQE 등 내부 잡) | 드라이버 |
| 스테이지 | 셔플 경계(Exchange) | DAGScheduler |
| 태스크 | 스테이지의 파티션 1개 | TaskScheduler가 슬롯에 배정 |

- 한 줄로 이어진 계획이면 **스테이지 수 = Exchange 수 + 1**. 예: groupBy(hash) + orderBy(range) → 3스테이지.
- AQE(4.x 기본 true)는 셔플 단위로 나눠 재계획 → UI에 잡이 더 보이거나 skipped 스테이지.

## 3. 트랜스포메이션 · 액션 · 지연 평가

- 트랜스포메이션은 새 DataFrame(계획)만 반환, 액션이 잡을 일으킴. `cache()`/`persist()`는 표시만 — **다음 액션 때** 채워짐.
- 지연 평가 이점: 전체 계획을 보고 최적화(컬럼 가지치기·필터 푸시다운), 리니지로 잃은 파티션만 재계산.
- **클로저 함정**: 함수 + 참조 변수가 직렬화돼 태스크마다 **복사본**으로 감 → 드라이버 전역 변수를 익스큐터에서 바꿔도 드라이버 값은 그대로(PySpark는 local 모드도 워커가 별도 프로세스라 동일). 집계는 accumulator(액션 안에서만 정확히 1회 반영 보장) 또는 `count`/`agg`.

## 4. 좁은 의존성 vs 넓은 의존성

| 구분 | 연산 | 결과 |
|---|---|---|
| 좁은 | select · filter · withColumn · coalesce | 한 스테이지 안 파이프라인 |
| 넓은 | groupBy · join(브로드캐스트 제외) · distinct · orderBy · repartition | 셔플 = `Exchange` = 새 스테이지 |

- 집계 계획: `HashAggregate(partial_sum)` → `Exchange hashpartitioning(k, 200)` → `HashAggregate(sum)`. partial = 맵 측 부분 집계(combiner) → 셔플 양 감소, UI에서 Shuffle Write 작음.

## 5. Spark UI 첫인상

- Jobs(잡·DAG·skipped) → Stages(태스크 수·Input·Shuffle Read/Write) → **스테이지 상세 Summary Metrics**(Duration·Shuffle Read Size·GC의 Min/25th/Median/75th/Max) → SQL 탭(연산자 그래프·실제 계획).
- **Max ≫ Median**이면 일부 태스크만 느림. Shuffle Read Size도 Max만 크면 데이터 스큐, 크기는 고른데 시간만 길면 노드·GC 의심. Event Timeline에서 막대 하나가 길게.
- Environment = 설정값, Storage = 캐시, Executors = 익스큐터별 자원·GC.

## 6. 첫 독립 실행 앱(M&M)

- `spark-submit app.py file.csv`, 운영에서는 `inferSchema` 대신 스키마 명시(추론 잡 제거·타입 사고 방지).

## 내가 헷갈렸던 점

- (2026-12-15 저녁, 질문) Q4·Q6·Q7·Q8 해설 요청 — 클로저는 직렬화된 복사본, partial 집계는 combiner, 느린 태스크는 Summary Metrics의 Max vs Median, 스테이지 수 = Exchange + 1.
- (질문) YARN "exceeding physical memory limits" — 컨테이너 = 힙 + `memoryOverhead`(기본 max(384MB, 힙×0.10)) + `pyspark.memory` + offHeap. Python 워커는 힙 밖 → 오버헤드를 늘림. 힙 부족은 `java.lang.OutOfMemoryError: Java heap space`로 다르게 보임.

## 관련 노트·출처

- [1장 소개·분산 실행 구조](ch01-intro.md)
- 책: 『러닝 스파크』 2판 2장
- [RDD Programming Guide](https://spark.apache.org/docs/latest/rdd-programming-guide.html) · [Web UI](https://spark.apache.org/docs/latest/web-ui.html) · [Performance Tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html) · [Configuration](https://spark.apache.org/docs/latest/configuration.html) · [Running on YARN](https://spark.apache.org/docs/latest/running-on-yarn.html)
