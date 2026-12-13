# SP1 · Spark는 왜 생겼고, 클러스터에서 어떻게 돌아가나

책: 1장 *Introduction to Apache Spark: A Unified Analytics Engine* — The Genesis of Spark · What Is Apache Spark?(속도 · 쉬운 사용 · 모듈성 · 확장성) · Unified Analytics(통합 스택 · 분산 실행: 드라이버 · SparkSession · 클러스터 매니저 · 익스큐터 · 배포 모드 · 분산 데이터와 파티션) · The Developer's Experience

**오늘 목표**

1. MapReduce의 어떤 한계(디스크 왕복·잡 체인·API 파편화)를 Spark가 **메모리 중간 결과 + DAG + 통합 API**로 풀었는지 말할 수 있다.
2. **드라이버 · 클러스터 매니저 · 익스큐터** 세 프로세스가 각각 무슨 일을 하는지, 그리고 `--deploy-mode client/cluster`에서 **드라이버가 어디서 뜨는지** 그림으로 그릴 수 있다.
3. **파티션 1개 = 태스크 1개 = 코어(슬롯) 1개**라는 병렬성 공식을 쓰고, Spark UI에서 그게 어디 보이는지 안다.

> 지난 단원과의 연결: 첫 단원이에요. 이미 PySpark로 배치를 돌려 본 경험을 "그때 뒤에서 무슨 프로세스가 떠서 무슨 일을 했나"로 다시 보는 날입니다. Iceberg 과목에서 본 "엔진(Spark)이 카탈로그→메타데이터→데이터를 읽는다"의 **엔진 쪽 내부**가 이 과목의 주제예요.

## 큰 그림

```mermaid
flowchart LR
  subgraph APP["Spark 애플리케이션 1개"]
    direction LR
    subgraph DRV["드라이버 프로세스 (JVM)"]
      SS["SparkSession<br/>(안에 SparkContext)"]
      PLAN["코드 → 논리 계획 → 물리 계획<br/>→ 잡 → 스테이지 → 태스크"]
      SCH["스케줄러<br/>(태스크를 슬롯에 배정)"]
      SS --> PLAN --> SCH
    end
    subgraph E1["익스큐터 1 (JVM, 4 cores)"]
      T1["태스크"]:::t
      T2["태스크"]:::t
      T3["태스크"]:::t
      T4["태스크"]:::t
      C1[("캐시 · 셔플 파일")]
    end
    subgraph E2["익스큐터 2 (JVM, 4 cores)"]
      T5["태스크"]:::t
      T6["태스크"]:::t
      C2[("캐시 · 셔플 파일")]
    end
  end
  CM["클러스터 매니저<br/>(YARN · Kubernetes · Standalone)"]
  DRV -- "① 익스큐터 자원 요청" --> CM
  CM -- "② 노드에 익스큐터 컨테이너/파드 띄움" --> E1
  CM --> E2
  E1 -. "③ 등록 · 하트비트" .-> DRV
  SCH -- "④ 태스크 전송" --> E1
  SCH --> E2
  E1 -- "⑤ 상태 · 결과" --> DRV
  E1 <-- "셔플 데이터" --> E2
  classDef t fill:#ffe0b2,stroke:#e65100
```

| 구성요소 | 개수 | 하는 일 | 죽으면 |
|---|---|---|---|
| **드라이버** | 애플리케이션당 1 | `main()` 실행, SparkSession 생성, 코드를 계획·잡·스테이지·태스크로 쪼갬, 태스크 스케줄링, 결과 수집 | 애플리케이션 전체가 끝남 |
| **클러스터 매니저** | 클러스터당 1(외부 서비스) | 자원(CPU·메모리) 배분, 익스큐터 프로세스 띄워 줌. **데이터 처리는 안 함** | 새 자원을 못 받음(이미 뜬 익스큐터는 계속 일함) |
| **익스큐터** | 애플리케이션당 N | 태스크를 스레드로 실행, 캐시·셔플 파일 보관, 결과를 드라이버에 보고 | 그 익스큐터의 태스크는 다른 곳에서 재시도(셔플 파일은 다시 계산될 수 있음) |

---

## 1. Spark의 탄생 — "MapReduce를 메모리 위에서, 하나의 엔진으로"

**한 줄 정의**: Spark는 MapReduce의 **디스크 왕복**과 **용도별로 갈라진 엔진들** 문제를 풀려고 UC Berkeley AMPLab에서 만든 범용 분산 처리 엔진이다.

**비유**: MapReduce는 요리 단계마다 재료를 **냉장고(HDFS)에 넣었다가 다시 꺼내는** 주방이다. 반복 학습(ML)처럼 같은 재료를 10번 쓰면 냉장고를 20번 연다. Spark는 재료를 **조리대(메모리)**에 올려 둔 채 다음 단계로 넘긴다.

```mermaid
flowchart TB
  subgraph MR["MapReduce 잡 체인 (반복 3회)"]
    direction LR
    H0[("HDFS")] --> M1["Map→Reduce"] --> H1[("HDFS 쓰기")] --> M2["Map→Reduce"] --> H2[("HDFS 쓰기")] --> M3["Map→Reduce"] --> H3[("HDFS")]
  end
  subgraph SP["Spark (DAG 하나)"]
    direction LR
    S0[("HDFS/S3")] --> A["단계 1"] --> B["단계 2<br/>(중간 결과: 메모리·로컬 디스크)"] --> C["단계 3"] --> S1[("저장소")]
  end
```

| 연도 | 사건 |
|---|---|
| 2003~2006 | Google 논문: GFS(분산 파일 시스템) · MapReduce(분산 처리) · Bigtable |
| 2006~ | Yahoo! 중심으로 Hadoop(HDFS + MapReduce) 구현 → 오픈소스 |
| 2009 | UC Berkeley AMPLab에서 Spark 연구 시작(Matei Zaharia 등) |
| 2013 | Apache 재단 기부, Databricks 설립 |
| 2014 | Spark 1.0 |
| 2016 / 2020 | Spark 2.0(SparkSession·Dataset 통합, Structured Streaming) / **3.0(책 기준: AQE·DPP 등)** |
| 2025~ | **4.x(현재 4.3)**: ANSI 기본, Spark Connect 강화, Mesos 제거 |

**MapReduce의 아픈 점 → Spark의 답**

| MapReduce의 문제 | 결과 | Spark의 답 |
|---|---|---|
| 잡 사이 중간 결과를 HDFS에 씀 | 반복·대화형 작업이 느림(디스크 I/O·복제) | 중간 결과를 **메모리·로컬 디스크**에, 필요하면 `cache()` |
| 잡 하나 = Map + Reduce 2단계 고정 | 복잡한 처리 = 잡 여러 개를 엮는 체인 | 연산 전체를 **DAG 하나**로 계획하고 최적화 |
| 배치는 MR, SQL은 Hive, 스트리밍은 Storm, ML은 Mahout… | 시스템마다 운영·API가 따로 | **한 엔진, 한 API** 위의 SQL·스트리밍·ML·그래프 |
| 장황한 Java API | 생산성 낮음 | Scala·Python·Java·R·SQL 고수준 API |

!!! warning "함정"
    "Spark = 인메모리라서 데이터가 전부 메모리에 올라가야 한다"는 오해. Spark는 **중간 결과를 메모리에 둘 수 있으면 두는** 엔진이지, 메모리에 안 들어가면 디스크로 **스필**하고 계속 돈다. 셔플 데이터는 기본적으로 **로컬 디스크 파일**로 쓴다(SP9·SP12에서 깊게).

!!! tip "실무 연결"
    Debezium → MSK → Iceberg 파이프라인에서 Spark가 하는 일(Iceberg MERGE·compaction·`rewrite_data_files`)은 전부 "한 엔진이 SQL·배치·스트리밍을 같이 한다"는 설계 덕분에 같은 SparkSession 안에서 섞어 쓸 수 있어요.

---

## 2. Spark의 4가지 설계 특성 — 속도 · 쉬운 사용 · 모듈성 · 확장성

**한 줄 정의**: Spark의 설계 목표 네 가지이고, 각각이 이 과목에서 깊게 볼 **내부 장치**와 연결된다.

| 특성 | 뜻 | 그걸 가능하게 하는 내부 장치 | 이 과목 단원 |
|---|---|---|---|
| **속도(Speed)** | 같은 일을 더 빨리 | ① 연산 전체를 DAG로 계획 → 셔플 경계에서 스테이지로 나누고, 스테이지 안에서는 파티션별 태스크를 병렬로(태스크 하나는 여러 연산을 파이프라인으로 한 번에) 실행 ② 중간 결과 메모리 유지 ③ **Catalyst** 옵티마이저 ④ **Tungsten**(바이너리 행 포맷·전체 스테이지 코드 생성) | SP2, SP4, SP9 |
| **쉬운 사용(Ease of use)** | 분산을 몰라도 쓰게 | RDD 위에 **DataFrame·Dataset** 추상화, 트랜스포메이션·액션 단순 모델 | SP2, SP3 |
| **모듈성(Modularity)** | 한 엔진에서 여러 워크로드 | Spark SQL · Structured Streaming · MLlib · GraphX가 **같은 코어 엔진** 위 라이브러리 | 이 단원 3절 |
| **확장성(Extensibility)** | 저장소와 분리, 커넥터로 확장 | 스토리지를 소유하지 않음 → **DataSource API**로 Parquet·Kafka·JDBC·Iceberg 등 연결 | SP5, SP19 |

```mermaid
flowchart LR
  U["사용자 코드<br/>(SQL · DataFrame)"] --> CAT["Catalyst<br/>계획 최적화"] --> TUN["Tungsten<br/>코드 생성 · 바이너리 메모리"] --> EX["익스큐터에서<br/>태스크 실행"]
```

!!! warning "함정"
    "확장성"은 **노드를 늘리면 빨라진다(scalability)**는 뜻이 아니라 **extensibility(외부 저장소·커넥터에 열려 있음)**를 말한다. Spark는 HDFS처럼 저장소를 갖지 않고, 계산만 한다 — 그래서 S3 위 Iceberg 테이블을 읽을 수 있다.

---

## 3. 통합 스택 — 4개 컴포넌트, 엔진은 하나

**한 줄 정의**: Spark SQL · Structured Streaming · MLlib · GraphX는 **각자 엔진이 아니라** 같은 Spark Core(그리고 대부분은 Spark SQL 엔진) 위에서 도는 라이브러리다.

```mermaid
flowchart TB
  subgraph LIB["라이브러리 (API)"]
    direction LR
    SQL["Spark SQL<br/>+ DataFrame/Dataset"]
    SS["Structured Streaming"]
    ML["MLlib (spark.ml)"]
    GX["GraphX"]
  end
  ENG["Spark SQL 엔진<br/>Catalyst 옵티마이저 · Tungsten 실행"]
  CORE["Spark Core<br/>RDD · 스케줄러 · 메모리 · 셔플 · 네트워크"]
  CMS["클러스터 매니저: YARN · Kubernetes · Standalone (· local)"]
  ST["저장소: HDFS · S3 · Kafka · JDBC · Iceberg · …"]
  SQL --> ENG
  SS --> ENG
  ML --> ENG
  GX --> CORE
  ENG --> CORE --> CMS
  CORE -.-> ST
```

| 컴포넌트 | 하는 일 | 내부 실행 경로 | 실무 예 |
|---|---|---|---|
| **Spark SQL** | SQL·DataFrame으로 구조화 데이터 처리 | Catalyst → Tungsten → RDD 태스크 | Iceberg 테이블 MERGE, 배치 집계 |
| **Structured Streaming** | 스트림을 "계속 늘어나는 테이블"로 보고 같은 DataFrame API로 처리 | **같은 SQL 엔진**이 마이크로배치마다 증분 실행 | MSK 토픽 → Iceberg 적재 |
| **MLlib** | ML 파이프라인(특징 변환·학습·평가) | DataFrame 기반 `spark.ml`(RDD 기반 `spark.mllib`는 유지보수 모드) | 피처 집계 후 학습 |
| **GraphX** | 그래프 연산(PageRank 등) | **RDD 기반**(Catalyst 최적화 밖) | 거의 안 씀 |

!!! note "책(3.0) → 현재(4.x)"
    - 책은 클러스터 매니저로 **Mesos**도 소개하지만, Mesos 지원은 3.2에서 deprecated → **4.0에서 제거**됐다([Core 마이그레이션 가이드](https://spark.apache.org/docs/latest/core-migration-guide.html)). 현재는 Standalone · YARN · Kubernetes.
    - 4.3 기준 요구 런타임: Java 17/21/25, Scala 2.13, **Python 3.11+**([공식 문서 첫 페이지](https://spark.apache.org/docs/latest/)).
    - 3.4부터 **Spark Connect**(클라이언트–서버 분리)가 생겨서, "내 Python 프로세스 = 드라이버"라는 책의 그림이 Connect 모드에서는 달라진다(아래 4절 note, SP21에서 깊게).

---

## 4. 분산 실행의 주인공 — 드라이버 · SparkSession · 클러스터 매니저 · 익스큐터

**한 줄 정의**: Spark 애플리케이션 = **드라이버 1개 + 익스큐터 N개**의 프로세스 묶음이고, 클러스터 매니저는 그 프로세스들이 뜰 자리를 빌려주는 외부 서비스다.

**비유**: 공사 현장.

| 역할 | 공사 현장 | Spark |
|---|---|---|
| 현장 소장 | 설계도를 공정으로 쪼개고 작업자에게 일을 배분, 진행 상황 취합 | **드라이버** |
| 인력 사무소 | 소장의 요청을 받고 작업자를 현장에 보내 줌. 공사엔 관여 안 함 | **클러스터 매니저** |
| 작업자 팀 | 손(코어) 여러 개로 동시에 작업, 자재 창고(캐시)도 관리 | **익스큐터** |
| 현장 출입증 | 소장에게 들어가는 단 하나의 창구 | **SparkSession** |

**애플리케이션이 뜨는 순서**

```mermaid
sequenceDiagram
  participant U as spark-submit / 노트북
  participant D as 드라이버
  participant CM as 클러스터 매니저
  participant E as 익스큐터들
  U->>D: main() 시작, SparkSession.builder.getOrCreate()
  D->>CM: 익스큐터 N개 요청 (메모리·코어)
  CM->>E: 워커 노드에 익스큐터 프로세스 기동
  E->>D: 드라이버에 등록 (이후 하트비트)
  Note over D: 액션(count·write) 호출 시<br/>계획 → 잡 → 스테이지 → 태스크
  D->>E: 태스크 직렬화해서 전송
  E->>E: 파티션 단위로 태스크 실행
  E->>D: 태스크 상태 · 결과(또는 셔플 파일 위치)
  D->>CM: spark.stop() → 자원 반납
```

**SparkSession**

| 항목 | 내용 |
|---|---|
| 정체 | Spark 2.0부터 모든 기능의 **단일 진입점**. 예전 `SparkContext` · `SQLContext` · `HiveContext` · `StreamingContext`를 하나로 통합 |
| 안에 든 것 | `spark.sparkContext`(코어 엔진 연결) · 카탈로그 · 설정(`spark.conf`) · SQL 파서·옵티마이저 |
| 개수 | JVM(드라이버)당 SparkContext는 1개. SparkSession은 `newSession()`으로 여럿 만들 수 있지만 **SparkContext를 공유**(설정·임시 뷰만 분리) |

```python
from pyspark.sql import SparkSession
spark = (SparkSession.builder
         .appName("orders-batch")
         .config("spark.sql.shuffle.partitions", "200")
         .getOrCreate())          # 이미 있으면 그걸 돌려준다
print(spark.sparkContext.master, spark.sparkContext.applicationId)
```

**관련 설정·기본값(4.3 기준)**

| 설정 | 기본값 | 뜻 |
|---|---|---|
| `spark.driver.memory` | `1g` | 드라이버 JVM 힙 |
| `spark.driver.cores` | `1` | 드라이버 코어(cluster 모드에서만 의미) |
| `spark.driver.maxResultSize` | `1g` | 액션 하나가 드라이버로 모으는 직렬화 결과 총량 상한(넘으면 잡 중단) |
| `spark.executor.memory` | `1g` | 익스큐터 JVM 힙 |
| `spark.executor.memoryOverhead` | 힙 × `0.10`, 최소 `384m` | 힙 밖 메모리(JVM 오버헤드·네이티브·Python 워커 등). 컨테이너 크기 = 힙 + 오버헤드 |
| `spark.executor.cores` | YARN `1`, Standalone은 워커의 가용 코어 전부 | 익스큐터당 동시 태스크 수의 바탕 |
| `spark.executor.instances` | YARN `2` | 정적 할당 시 익스큐터 수(동적 할당은 SP8) |
| `spark.task.cpus` | `1` | 태스크 하나가 차지하는 코어 수 |

!!! warning "함정"
    - `df.collect()` · `toPandas()`는 **모든 익스큐터의 결과를 드라이버 한 곳으로** 모은다. 드라이버 OOM이나 `maxResultSize` 초과의 단골 원인.
    - 익스큐터는 **애플리케이션 전용**이다. 두 Spark 애플리케이션은 같은 클러스터에 있어도 서로의 캐시·데이터를 공유할 수 없다 — 공유하려면 외부 저장소(예: Iceberg 테이블)에 써야 한다([cluster-overview](https://spark.apache.org/docs/latest/cluster-overview.html)).
    - 드라이버는 실행 내내 익스큐터의 접속을 받아야 하므로 워커 노드에서 **네트워크로 닿을 수 있어야** 하고, 가까이 있을수록 좋다.

!!! note "책(3.0) → 현재(4.x): Spark Connect"
    Spark Connect(3.4+)에서는 내 Python 프로세스가 **얇은 클라이언트**가 되고, DataFrame 연산을 **미해석 논리 계획(unresolved logical plan)**으로 만들어 gRPC로 서버(드라이버)에 보낸다. 드라이버는 서버 쪽에 있다. 4.x에서는 `spark.api.mode=connect` 설정으로 기존(Classic) 애플리케이션을 Connect로 돌릴 수도 있다([Spark Connect 개요](https://spark.apache.org/docs/latest/spark-connect-overview.html), [app-dev-spark-connect](https://spark.apache.org/docs/latest/app-dev-spark-connect.html)).

!!! tip "Spark UI에서 보기"
    드라이버가 띄우는 웹 UI(기본 포트 **4040**) → **Executors 탭**: 맨 위 행이 `driver`, 그 아래 `1`, `2`… 가 익스큐터다. 열: `Cores`(= 동시 태스크 슬롯), `Storage Memory`(캐시용), `Active/Failed/Complete Tasks`, `Shuffle Read/Write`. **Environment 탭**에서 실제 적용된 `spark.master` · `spark.submit.deployMode` · `spark.executor.memory`를 확인한다.

    ```text
    Executor ID  Address          Status  Cores  Active Tasks  Storage Memory
    driver       10.0.1.5:40213   Active  0      0             0.0 B / 434 MiB
    1            10.0.2.11:35121  Active  4      4             12 MiB / 2.1 GiB
    2            10.0.2.12:35877  Active  4      3             9 MiB / 2.1 GiB
    ```
    (보여주기용 예시. 드라이버 행 `Cores`는 태스크를 안 돌리므로 0으로 보인다. local 모드에서는 driver 행 하나가 익스큐터 역할까지 한다.)

!!! tip "튜닝 포인트"
    | 증상 | 확인 위치 | 조치 |
    |---|---|---|
    | 잡 끝에서 드라이버 OOM / `Total size of serialized results ... is bigger than spark.driver.maxResultSize` | 드라이버 로그, 코드의 `collect`·`toPandas`·`broadcast` | 결과를 드라이버로 모으지 말고 테이블에 `write`, 꼭 필요하면 `limit`/집계 후 수집 |
    | 컨테이너가 "exceeding memory limits"로 죽음(YARN/K8s) | 클러스터 매니저 로그, Executors 탭 Failed | 힙이 아니라 **오버헤드** 부족 — `spark.executor.memoryOverhead` 증가(PySpark·네이티브 메모리 많을 때). SP9에서 깊게 |
    | 익스큐터는 떴는데 Active Tasks가 늘 코어보다 적음 | Executors 탭, Stages 탭 태스크 수 | 파티션 수가 슬롯보다 적다 → 5절 |

---

## 5. 배포 모드 — 드라이버가 어디서 뜨나

**한 줄 정의**: 배포 모드(`--deploy-mode`)는 **드라이버 프로세스의 위치**를 정한다. `client` = 제출한 머신에서, `cluster` = 클러스터 안 노드에서.

```mermaid
flowchart TB
  subgraph CL["client 모드 (기본값)"]
    direction LR
    G1["게이트웨이/노트북 머신<br/>spark-submit 프로세스 = 드라이버"] -->|"태스크"| W1["클러스터 노드들<br/>익스큐터"]
  end
  subgraph CS["cluster 모드"]
    direction LR
    G2["제출 머신<br/>spark-submit (제출만 하고 떠나도 됨)"] -->|"제출"| AM["클러스터 노드 하나<br/>드라이버 (YARN이면 ApplicationMaster 안)"]
    AM -->|"태스크"| W2["클러스터 노드들<br/>익스큐터"]
  end
```

| 모드(`--master` + `--deploy-mode`) | 드라이버 위치 | 익스큐터 위치 | 클러스터 매니저 | 언제 |
|---|---|---|---|---|
| `local[*]` | 내 머신 JVM 하나 | **같은 JVM 안의 스레드** | 없음 | 개발·테스트. `local[K]` = 스레드 K개 |
| Standalone · client | 제출 머신 | 각 워커 노드 | Spark Master | 단순 클러스터 |
| Standalone · cluster | 클러스터 워커 하나 | 각 워커 노드 | Spark Master | (Python 앱은 Standalone cluster 모드 미지원) |
| YARN · client | 제출(게이트웨이) 머신 | NodeManager 컨테이너 | ResourceManager | spark-shell·노트북 등 대화형 |
| YARN · cluster | **ApplicationMaster 컨테이너 안** | NodeManager 컨테이너 | ResourceManager | 운영 배치(EMR 스텝 등) |
| Kubernetes · cluster | **드라이버 파드** | 익스큐터 파드 | K8s API 서버 | 컨테이너 기반 운영 |

| 비교 | client | cluster |
|---|---|---|
| 콘솔 출력(`show()`·print) | 내 터미널에 바로 | 드라이버 로그(YARN 로그·파드 로그)에서 봐야 함 |
| 제출 머신이 꺼지면 | **애플리케이션도 죽음** | 계속 돎 |
| 드라이버–익스큐터 거리 | 멀 수 있음(노트북이면 지연↑) | 같은 클러스터 안 |
| 대화형(REPL·노트북) | 가능 | 불가 |

```bash
# 운영 배치: YARN cluster 모드
spark-submit --master yarn --deploy-mode cluster \
  --executor-memory 8g --executor-cores 4 --num-executors 10 \
  --py-files deps.zip job.py 2026-12-13
```

!!! warning "함정"
    - `--deploy-mode`의 기본값은 **`client`**(`spark.submit.deployMode`)다. 운영 서버의 cron에서 client 모드로 돌리면 그 서버가 드라이버 메모리를 다 떠안고, 서버 재시작 = 잡 실패가 된다.
    - client 모드에서 `spark.driver.memory`를 **코드의 `SparkSession.builder.config()`로 바꾸면 늦다** — 드라이버 JVM이 이미 떴기 때문. `spark-submit --driver-memory`나 `spark-defaults.conf`로 준다([configuration](https://spark.apache.org/docs/latest/configuration.html)).

!!! tip "실무 연결"
    EMR·Dataproc 같은 관리형 환경에서 노트북은 대개 client 모드(드라이버 = 노트북 커널 옆), 스케줄된 배치는 cluster 모드다. "노트북에선 되는데 배치에선 `print`가 안 보여요"는 드라이버 위치가 달라서다.

---

## 6. 분산 데이터와 파티션 — 병렬성의 단위

**한 줄 정의**: 파티션은 데이터를 쪼갠 **조각**이고, Spark는 **파티션 하나당 태스크 하나**를 만들어 익스큐터의 **코어(슬롯) 하나**에서 처리한다.

**비유**: 택배 분류장. 물량(데이터)을 상자(파티션)로 나누고, 작업자 손(코어) 하나가 한 번에 상자 하나를 처리한다. 상자가 손보다 적으면 손이 논다. 상자 하나가 너무 크면 그 손만 늦게 끝나서 모두가 기다린다(스큐, SP14).

```mermaid
flowchart LR
  subgraph DATA["S3의 Parquet 파일들 (총 1 GB)"]
    F["파일 블록들"]
  end
  F -->|"최대 128MB씩 묶어 읽기"| P["파티션 8개<br/>P0 … P7"]
  P --> TS["태스크 8개<br/>(파티션 1개 = 태스크 1개)"]
  TS --> SL["슬롯 = 익스큐터 2 × 코어 4 = 8<br/>→ 한 번(1 wave)에 모두 실행"]
```

**병렬성 공식**

| 식 | 뜻 |
|---|---|
| 슬롯 수 = 익스큐터 수 × ⌊`spark.executor.cores` ÷ `spark.task.cpus`⌋ | 동시에 돌 수 있는 태스크 수 |
| 스테이지의 태스크 수 = 그 스테이지의 파티션 수 | 파티션 수가 곧 일의 개수 |
| wave 수 ≈ ⌈태스크 수 ÷ 슬롯 수⌉ | 태스크가 슬롯보다 많으면 여러 차례(wave)에 나눠 실행 |

**파티션 수는 어디서 정해지나(첫 감)**

| 상황 | 파티션 수를 정하는 것 | 기본값 |
|---|---|---|
| 파일 읽기(DataFrame) | `spark.sql.files.maxPartitionBytes` 기준으로 파일을 묶음(작은 파일 열기 비용 `openCostInBytes`도 반영) | `128MB` |
| 셔플 후(DataFrame `groupBy`·`join`) | `spark.sql.shuffle.partitions`(AQE가 실행 중 병합 가능) | `200` |
| RDD `parallelize`·`reduceByKey` | `spark.default.parallelism` | 로컬=코어 수, 그 외=전체 익스큐터 코어 수와 2 중 큰 값 |
| 직접 | `repartition(n)` · `coalesce(n)` | — |

```python
df = spark.read.parquet("s3://lake/orders/dt=2026-12-12/")   # 약 1 GB 가정
df.rdd.getNumPartitions()        # → 8 근처 (1GB / 128MB)
df.repartition(16).rdd.getNumPartitions()   # → 16 (셔플 발생)
```

!!! tip "Spark UI에서 보기"
    **Stages 탭**의 스테이지 행 `Tasks: Succeeded/Total` 열의 Total이 그 스테이지의 파티션 수다. 스테이지 상세의 **Event Timeline**에서 익스큐터별 막대(태스크)가 몇 줄(wave)로 쌓이는지 보면 슬롯 대비 파티션 수가 보인다.

    ```text
    Stage Id  Description            Tasks: Succeeded/Total  Input    Shuffle Write
    0         parquet at job.py:12   8/8                     1024 MiB 96 MiB
    1         save at job.py:20      200/200                          
    ```
    (보여주기용 예시: 읽기 스테이지 8태스크, 셔플 뒤 스테이지는 `spark.sql.shuffle.partitions`=200)

!!! warning "함정"
    - 파티션이 **슬롯보다 적으면** 코어가 논다(16코어인데 파티션 4개 → 75% 유휴).
    - 파티션이 **너무 많으면** 태스크 스케줄링·작은 파일 오버헤드가 커진다(KB 단위 태스크 수만 개). Iceberg에 쓰면 **작은 파일 폭증**으로 이어진다.
    - 파티션은 **메모리 단위의 논리 조각**이고, Hive/Iceberg 테이블의 **테이블 파티션(dt=…)**과는 다른 개념이다. 같은 단어라 헷갈리기 쉽다.

!!! tip "튜닝 포인트"
    | 증상 | 확인 위치 | 조치 |
    |---|---|---|
    | 클러스터는 큰데 스테이지가 오래, CPU 사용률 낮음 | Stages 탭 Total 태스크 수 vs Executors 탭 총 코어 | 파티션 수를 슬롯의 2~3배 수준으로(`repartition`, `maxPartitionBytes` 조정) |
    | 태스크 대부분 몇 ms, 수천~수만 개 | Stages 탭 태스크 수·Duration 분포 | `coalesce`로 줄이거나 셔플 파티션 수 조정, AQE 병합(SP13) |
    | 태스크 몇 개만 유독 길다 | Stage 상세 Summary Metrics의 Max vs Median | 스큐(SP14) |

!!! tip "실무 연결"
    Iceberg 테이블에 쓸 때 **쓰기 직전 스테이지의 파티션 수 ≈ 생성되는 데이터 파일 수의 출발점**이다(Iceberg의 write distribution mode·target file size가 그 위에서 조정). 작은 파일이 많이 생기면 이 파티션 수부터 본다.

---

## 7. 개발자 경험 — 누가 Spark를 쓰나

**한 줄 정의**: 책은 Spark 사용자를 데이터 엔지니어·데이터 사이언티스트·분석가로 나누고, 같은 엔진을 다른 API로 쓴다는 점을 강조한다.

| 사용자 | 주로 쓰는 것 | 대표 작업 |
|---|---|---|
| 데이터 엔지니어 | DataFrame·SQL·Structured Streaming | ETL, CDC 적재, 테이블 유지보수 |
| 데이터 사이언티스트 | DataFrame·MLlib·pandas UDF | 피처 생성, 대규모 학습·추론 |
| 분석가 | Spark SQL(노트북·BI) | 대화형 집계 |

여러분(Owl)의 위치: **데이터 엔지니어 + 엔진 내부 기여자**. 이 과목은 "API를 쓴다"보다 "**API 아래에서 무슨 일이 일어나 느려지거나 죽는가**"에 초점을 둡니다.

---

## 한눈에 요약

1. Spark = MapReduce의 디스크 왕복·잡 체인·엔진 파편화를 **메모리 중간 결과 + DAG + 통합 API**로 푼 범용 분산 엔진(저장소는 소유하지 않음).
2. 통합 스택: Spark SQL · Structured Streaming · MLlib · GraphX가 **같은 Core(대부분 같은 SQL 엔진)** 위의 라이브러리.
3. 애플리케이션 = **드라이버 1 + 익스큐터 N**. 드라이버는 계획·스케줄링, 익스큐터는 태스크 실행·캐시·셔플 파일, 클러스터 매니저는 자원만 빌려준다. 진입점은 SparkSession.
4. **배포 모드 = 드라이버 위치**: client(기본, 제출 머신) vs cluster(클러스터 안). local은 한 JVM 안에서 전부.
5. **파티션 1 = 태스크 1 = 슬롯 1**. 슬롯 = 익스큐터 × 코어 ÷ task.cpus. Spark UI Executors 탭(Cores)과 Stages 탭(Tasks Total)에서 확인.

## 출처

- 책: 『러닝 스파크』 2판 1장 *Introduction to Apache Spark: A Unified Analytics Engine*
- [Cluster Mode Overview](https://spark.apache.org/docs/latest/cluster-overview.html)
- [Submitting Applications](https://spark.apache.org/docs/latest/submitting-applications.html)
- [Configuration](https://spark.apache.org/docs/latest/configuration.html) (Application Properties · Execution Behavior · Scheduling)
- [Performance Tuning — spark.sql.files.maxPartitionBytes](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
- [Running on YARN](https://spark.apache.org/docs/latest/running-on-yarn.html) (`spark.executor.instances`)
- [Spark Connect Overview](https://spark.apache.org/docs/latest/spark-connect-overview.html) · [Application Development with Spark Connect](https://spark.apache.org/docs/latest/app-dev-spark-connect.html)
- [Core Migration Guide](https://spark.apache.org/docs/latest/core-migration-guide.html) (Mesos 제거)
- (문서 버전: Apache Spark v4.3.0 태그의 docs/)

문제는 대화에서 풀어요.
