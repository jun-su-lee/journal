---
title: Spark 소개와 분산 실행 구조 — 탄생·통합 스택·드라이버·익스큐터·배포 모드·파티션
chapter: "1장 Introduction to Apache Spark: A Unified Analytics Engine"
days: [SP1]
updated: 2026-12-15
---

# Spark 소개와 분산 실행 구조

## 개요

Spark는 MapReduce의 디스크 왕복·잡 체인·엔진 파편화를 **메모리 중간 결과 + DAG 계획 + 통합 API**로 푼 범용 분산 처리 엔진이다(저장소는 소유하지 않음). 애플리케이션은 **드라이버 1개 + 익스큐터 N개**의 프로세스 묶음이고, 클러스터 매니저는 자리만 빌려준다. 일의 단위는 **파티션 1개 = 태스크 1개 = 슬롯 1개**. 학습자료: [SP1](../lessons/SP01-distributed-execution.md). 기준 버전: 책 Spark 3.0 → 공식 문서 4.3.

## 그림으로 보기

```mermaid
flowchart LR
  subgraph DRV["드라이버 (main() 실행, SparkSession)"]
    PLAN["계획 → 잡 → 스테이지 → 태스크"]
    SCH["스케줄러: 빈 코어 장부"]
    PLAN --> SCH
  end
  CM["클러스터 매니저<br/>YARN · K8s · Standalone"]
  E1["익스큐터 1<br/>코어=슬롯 · 캐시 · 셔플 파일"]
  E2["익스큐터 2"]
  DRV -- "익스큐터 요청" --> CM
  CM -- "기동" --> E1
  CM --> E2
  E1 -. "드라이버로 접속·등록·하트비트" .-> DRV
  SCH -- "LaunchTask (Spark RPC)" --> E1
  SCH --> E2
  E1 <-- "셔플 fetch" --> E2
```

## 1. 탄생 배경

- **한 줄 정의**: MapReduce를 메모리 위에서, 하나의 엔진으로 — UC Berkeley AMPLab(2009) → Apache(2013) → 3.0(2020, 책) → 4.x(현재 4.3).
- **비유**: MapReduce는 단계마다 냉장고(HDFS)에 넣었다 꺼내는 주방, Spark는 조리대(메모리)에 올려 둔 채 다음 단계로.
- **MapReduce 구조**: map(조각별 독립 변환, (키,값) 생성) → 셔플(키 해시로 reducer 몫 분배, 정렬, 네트워크 fetch) → reduce(키별 합치기) → HDFS(3벌 복제). 잡 하나 = 2단계 고정 → 복잡한 처리는 잡 체인 + 매번 HDFS 왕복.
- **Spark의 답**: DAG 하나로 계획, 셔플 경계에서만 로컬 디스크에 쓰고 그 사이는 파이프라인. combiner 같은 부분 집계는 Catalyst가 자동(`partial_count`).

| MapReduce | Spark |
|---|---|
| Map 단계 + combiner | 셔플 앞 스테이지(`HashAggregate partial_*`) |
| 셔플(ShuffleHandler HTTP fetch) | `Exchange hashpartitioning` (BlockManager/External shuffle service fetch) |
| Reduce 단계 | 셔플 뒤 스테이지(최종 `HashAggregate`) |
| 다음 잡(HDFS 재읽기) | 같은 잡에 스테이지 추가 |

## 2. 설계 특성과 통합 스택

| 특성 | 내부 장치 |
|---|---|
| 속도 | DAG·스테이지 내 파이프라인·메모리 중간 결과·Catalyst·Tungsten |
| 쉬운 사용 | DataFrame/Dataset, 트랜스포메이션·액션 |
| 모듈성 | SQL·Structured Streaming·MLlib·GraphX가 같은 엔진 위 |
| 확장성(extensibility) | 저장소 미소유, DataSource API(Parquet·Kafka·JDBC·Iceberg) |

- Structured Streaming도 **같은 Spark SQL 엔진**이 마이크로배치마다 증분 실행. GraphX만 RDD 기반.
- 함정: "인메모리 = 전부 메모리에 올라가야 함" 아님 → 부족하면 스필, 셔플은 원래 로컬 디스크 파일.

## 3. 드라이버 · 클러스터 매니저 · 익스큐터

| 구성요소 | 개수 | 하는 일 |
|---|---|---|
| 드라이버 | 앱당 1 | 내 코드(`main`)를 한 줄씩 실행, SparkSession 생성, 계획·스케줄링, 결과 수집. 앱을 끌고 가는(drive) 지휘 프로세스 |
| 클러스터 매니저 | 외부 서비스 | 자원 배분, 익스큐터 기동. 데이터 처리 안 함 |
| 익스큐터 | 앱당 N | 태스크를 스레드로 실행, 캐시·셔플 파일 보관. 앱 전용(앱 간 공유 불가) |

| 설정(4.3) | 기본값 |
|---|---|
| `spark.driver.memory` / `spark.executor.memory` | `1g` / `1g` |
| `spark.driver.maxResultSize` | `1g` |
| `spark.executor.memoryOverhead` | 힙 × 0.10, 최소 384m |
| `spark.executor.cores` | YARN 1, Standalone 워커 전체 코어 |
| `spark.task.cpus` | 1 |
| `spark.submit.deployMode` | `client` |

- **드라이버가 JVM이라 중요한 점**: ① 힙 크기는 JVM 시작 시 고정(client 모드에서 builder.config로 driver.memory 못 바꿈) ② 긴 GC = 스케줄링·하트비트 정지 ③ PySpark 드라이버 = Python 프로세스 + JVM(Py4J), Python 메모리는 JVM 힙 한도 밖 ④ Iceberg 커밋은 드라이버 JVM에서(DataFile 메타데이터가 드라이버로 모임).
- **Py4J**: Python의 DataFrame은 JVM 객체를 가리키는 리모컨(`df._jdf` = 번호표). 소켓으로 "메서드 호출 명령 + 객체 ID"만 오가고 데이터는 JVM에 머묾 → UDF 없는 PySpark DataFrame ≈ Scala 성능. 드라이버 쪽에서만 사용. `spark._jvm`으로 Java API 직접 호출.
- **익스큐터의 Python 워커**: Python UDF가 있으면 익스큐터 JVM 옆에 Python 프로세스가 떠서 행을 직렬화(pickle; pandas UDF는 Arrow)해 주고받음. EXPLAIN에 `BatchEvalPython`/`ArrowEvalPython`, 코드 생성 구간이 끊김. 메모리는 `memoryOverhead`(또는 `spark.executor.pyspark.memory`) 몫.
- **직렬화**: 프로세스 경계를 넘을 때 포인터로 얽힌 객체를 주소 없는 바이트열로 "한 줄로 세우기"(serial = 일렬). REST의 JSON, Kafka의 SerDe와 같은 개념. 형식(Java·Kryo·UnsafeRow·pickle·Arrow)에 따라 비용이 다름.
- **드라이버로 접속**: 드라이버가 포트(`spark.driver.host`/`port`)를 열고 기다리고, 익스큐터가 먼저 접속해 등록 → 클러스터에서 드라이버로 들어올 수 있어야 함(VPN 노트북·Docker 함정, `bindAddress`).

## 4. 태스크가 실행되는 흐름

1. 액션 → **DAGScheduler**가 계보를 거꾸로 따라 셔플마다 스테이지를 끊음, 부모 스테이지 먼저
2. 스테이지의 파티션마다 태스크 1개(ShuffleMapTask/ResultTask). 스테이지의 코드(계보+함수)는 한 번 직렬화해 브로드캐스트
3. **TaskScheduler**(TaskSetManager)가 대기열·재시도 관리, **SchedulerBackend**가 익스큐터별 빈 코어 장부로 배정(로컬리티 대기 `spark.locality.wait` 3s)
4. `LaunchTask`를 **Spark RPC(Netty 기반, 드라이버 JVM↔익스큐터 JVM)**로 전송
5. 익스큐터: 역직렬화 → 스레드 풀 → 자기 파티션을 **직접** 읽어 실행(코드가 데이터로 감) → 셔플 파일(+인덱스) 쓰기 또는 결과 생성
6. `StatusUpdate`로 보고 → 드라이버가 MapOutputTracker에 셔플 위치 등록, 빈 코어에 다음 태스크, 스테이지 전부 끝나면 다음 스테이지
7. 실패 재시도 `spark.task.maxFailures` 4, FetchFailed면 앞 스테이지 재실행. 하트비트 10s, `spark.network.timeout` 120s

- **셔플 fetch**: 리듀스 쪽 태스크가 MapOutputTracker에서 위치를 받고, 로컬은 디스크에서, 원격은 상대 BlockManager에 요청 → 인덱스로 구간을 찾아 그 바이트만 전송(`spark.reducer.maxSizeInFlight` 48m). 익스큐터가 죽으면 셔플 파일도 사라짐 → external shuffle service.
- 클로저가 큰 드라이버 변수를 품으면 태스크가 커짐(`task of very large size` 경고) → broadcast.

## 5. 배포 모드 = 드라이버 위치

| 모드 | 드라이버 | 언제 |
|---|---|---|
| `local[*]` | 내 JVM(익스큐터도 같은 JVM 스레드) | 개발 |
| client(기본) | 제출 머신 | 노트북·REPL, 출력이 바로 보임 |
| YARN cluster | ApplicationMaster 컨테이너 | 운영 배치 |
| K8s cluster | 드라이버 파드 | 컨테이너 운영 |

- 왜 중요: **수명**(client면 제출 머신이 죽으면 앱도 죽음) · **네트워크 거리**(태스크마다 왕복) · **자원**(제출 머신이 드라이버 메모리를 떠안음, 예: Airflow 워커) · **출력·로그 위치**.
- Mesos는 4.0에서 제거. Spark Connect(3.4+)는 Py4J 대신 미해석 논리 계획을 protobuf/gRPC로 서버에 보냄(`spark.api.mode=connect`).

## 6. 파티션·스테이지·병렬성

- 슬롯 = 익스큐터 수 × ⌊cores ÷ task.cpus⌋, 스테이지 태스크 수 = 그 스테이지 파티션 수, wave ≈ ⌈태스크 ÷ 슬롯⌉.
- 파티션 수: 파일 읽기 `spark.sql.files.maxPartitionBytes` 128MB, 셔플 뒤 `spark.sql.shuffle.partitions` 200(AQE 병합), RDD `spark.default.parallelism`.
- **스테이지(stage = 단계, 다단 로켓)**: 셔플에서 끊는 이유는 **파티션 간 의존성**. 좁은 의존성(출력 P1 ← 입력 P1만) → 태스크끼리 기다릴 필요 없음 → 병렬 + 파이프라인. 넓은 의존성(출력 P0 ← 모든 입력 파티션) → 앞 태스크 전부 끝나야 함 → 경계. 데이터 이동은 원인이 아니라 결과. 경계의 셔플 파일은 장애 복구 지점.
- 스테이지마다 파티션 수가 다를 수 있고, 재시도·투기 실행도 파티션 단위(UI의 Attempt).
- Spark UI: Executors 탭(Cores·Storage Memory), Stages 탭 `Tasks: Succeeded/Total`, Jobs 탭 DAG(상자=스테이지), Event Timeline(Scheduler Delay·Deserialization·Computing·Result Serialization).
- 함정: 파티션(실행 조각) ≠ 테이블 파티션(dt=…). 너무 적으면 코어 유휴, 너무 많으면 오버헤드·Iceberg 작은 파일.

## 내가 헷갈렸던 점

- (2026-12-13, SP1 질문) "드라이버"가 무엇인지 — 장비가 아니라 **내 코드를 실행하는 지휘 프로세스(역할)**.
- (질문) Py4J·직렬화·Spark RPC의 구분 — Py4J는 드라이버 안 Python↔JVM 명령 창구, Spark RPC는 드라이버 JVM↔익스큐터 JVM 메신저, 직렬화는 둘 다에서 경계를 넘을 때 바이트로 바꾸는 것.
- (질문) 셔플에서 스테이지가 끊기는 이유 — "다음 단계에 의존성이 없어서"가 아니라 **파티션 간 의존성(좁은/넓은)** 때문.
- (2026-12-13 저녁 복습, Q6 ❌) 셔플 뒤 스테이지 태스크 수 — 입력 크기로 정해지는 건 **읽기 스테이지**(`maxPartitionBytes` 128MB → 1GB면 ≈8)뿐이고, 셔플 뒤는 입력 크기와 무관하게 `spark.sql.shuffle.partitions`(기본 200). 코어 총합은 RDD의 `spark.default.parallelism` 이야기. UI에선 `Stage 0 8/8 → Stage 1 200/200`. 변형 문제(4GB → 32/200)는 ✅.
- (2026-12-15 저녁 복습, R5 ❌) 동시 실행 슬롯 — `task.cpus`는 **나눈다**: 5 × ⌊4÷2⌋ = 10 (40은 곱한 오답). 웨이브 = ⌈파티션 ÷ 슬롯⌉. 변형(4×⌊6÷3⌋=8슬롯, 40파티션 → 5웨이브)은 ✅.
- (2026-12-27 복습, R2 모름) 셔플 뒤 태스크 수를 다시 놓침 — 1GB/128MB ≈ 8은 읽기 스테이지, groupBy 뒤는 `spark.sql.shuffle.partitions` 기본 200. 같은 회차 R7(64)과 변형(50GB → 200)은 ✅.
- (2026-12-27 질문) `shuffle.partitions`와 `spark.sql.shuffle.partitions`가 다른지 — 같은 설정(채점에서 줄여 쓴 것). `spark.shuffle.partitions`라는 설정은 없음. RDD 셔플은 `spark.default.parallelism`, `spark.shuffle.*`은 셔플 방식(압축 등) 설정.
- (2026-12-27 복습, R3 모름) YARN `--deploy-mode cluster`의 드라이버 위치 — **클러스터 안 컨테이너(ApplicationMaster)**. 노트북에서 도는 건 client 모드, ResourceManager는 자원 배분만. 변형(노트북을 닫아도 계속 돌려면 cluster)은 ✅.

## 관련 노트·출처

- Iceberg: [1장 레이크하우스·테이블 포맷](../../iceberg/notes/ch01-introduction.md)
- 책: 『러닝 스파크』 2판 1장
- [Cluster Mode Overview](https://spark.apache.org/docs/latest/cluster-overview.html) · [Submitting Applications](https://spark.apache.org/docs/latest/submitting-applications.html) · [Configuration](https://spark.apache.org/docs/latest/configuration.html) · [Tuning](https://spark.apache.org/docs/latest/tuning.html) · [Performance Tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html) · [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html) · [Core Migration Guide](https://spark.apache.org/docs/latest/core-migration-guide.html)
