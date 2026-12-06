# S14 · 쿼리 실행 구조 · EXPLAIN · CBO 통계 · Query Profile

**오늘 목표**

1. 쿼리 하나가 **계획 → 배포 → 실행**되는 흐름과 계획의 층(Fragment → Pipeline → Operator)을 그림으로 설명할 수 있다.
2. `EXPLAIN` 출력을 **아래에서 위로** 읽고, CBO(Cost-Based Optimizer, 비용 기반 옵티마이저)가 기대는 **통계**가 어떻게 모이는지 안다.
3. Query Profile을 켜고 꺼내서, **어느 지표가 빨간불일 때 무엇을 고치는지**(튜닝 레시피) 연결할 수 있다.

> 지난 단원과의 연결: S7~S13은 데이터를 **넣고 꺼내는** 이야기였다. 오늘부터는 들어간 데이터를 **읽는(쿼리)** 쪽이다. S4에서 배운 파티션·버킷·정렬 키가 실행 계획에서 어떻게 보이는지(`partitionRatio`, `tabletRatio`, `PushdownPredicates`) 확인한다.

## 큰 그림

```mermaid
flowchart LR
  SQL["SQL"] --> P["1 · Planning (FE)<br/>Parse → Analyze → Optimize"]
  ST[("통계<br/>_statistics_ DB")] -.->|"비용 추정"| P
  P --> S["2 · Scheduling (FE)<br/>Coordinator가 Fragment를 BE에 배포"]
  S --> E["3 · Execution (BE)<br/>Pipeline 엔진이 병렬 실행"]
  E --> R["결과"]
  P -.->|"EXPLAIN 으로 보기"| X1["계획(예상)"]
  E -.->|"Query Profile / EXPLAIN ANALYZE 로 보기"| X2["실제 실행 지표"]
```

- **계획이 이상하다**(조인 순서·방식이 틀림) → `EXPLAIN`과 **통계**를 본다.
- **실행이 느리다**(어느 연산자가 시간을 먹나) → **Query Profile**을 본다.

---

## 1. 쿼리 실행 흐름과 계획의 층

**한 줄 정의**: FE가 SQL을 실행 계획으로 만들고(Planning), 계획 조각을 BE들에 나눠 보내고(Scheduling), BE가 Pipeline 엔진으로 병렬 실행한다(Execution).

**비유**: 공장 생산. 설계팀(FE)이 공정도를 그리고 → 공정도를 공장별로 쪼개 보내고 → 각 공장(BE)의 여러 라인(CPU 코어)이 동시에 돌린다.

```mermaid
flowchart TD
  F["Fragment<br/>계획의 큰 조각 (EXCHANGE 경계로 나뉨)"] --> FI["FragmentInstance × N<br/>여러 BE에서 같은 Fragment를 동시에 실행"]
  FI --> PL["Pipeline<br/>연산자들을 한 줄로 엮은 것"]
  PL --> PD["PipelineDriver × N<br/>같은 Pipeline을 CPU 코어마다 동시에"]
  PD --> OP["Operator<br/>SCAN · JOIN · AGGREGATE 같은 최소 단계"]
```

| 층 | 뜻 | Profile에서 |
|---|---|---|
| Fragment | 계획을 EXCHANGE(데이터 이동) 경계로 자른 조각 | 기본으로 보임 |
| FragmentInstance | Fragment가 BE마다 실행되는 복사본 | 기본은 **합쳐서** 보여줌 |
| Pipeline | 연산자 사슬 | 보임 |
| PipelineDriver | 코어마다 도는 Pipeline 복사본 | 기본은 **합쳐서** 보여줌 |
| Operator | 실제 처리 단계 | 보임 |

- 기본 Profile은 Instance·Driver 층을 합쳐서 **Fragment → Pipeline → Operator 3층**으로 보여준다. 세션 변수 `pipeline_profile_level`(기본 1 = 합침, 2 = 원래 구조 유지)로 바꾼다.

!!! warning "함정"
    "Fragment = BE 하나"가 아니다. Fragment는 **계획상의 조각**이고, 실제로는 여러 BE에서 FragmentInstance로 동시에 돈다.

!!! tip "실무 비교"
    | | StarRocks | Spark | Snowflake |
    |---|---|---|---|
    | 계획의 큰 조각 | Fragment (EXCHANGE 경계) | Stage (shuffle 경계) | Query Profile의 step |
    | 병렬 단위 | FragmentInstance / PipelineDriver | Task | 웨어하우스 노드·스레드(내부) |
    | 실행 방식 | Pipeline 엔진(벡터화) | Whole-stage codegen | 내부 비공개 |

---

## 2. EXPLAIN — 계획 읽기

**한 줄 정의**: 쿼리를 **실행하지 않고** FE가 만든 계획을 보여주는 명령. 옵션에 따라 자세한 정도가 다르다.

**비유**: 내비게이션이 출발 전에 보여주는 **예상 경로**. 실제로 막혔는지는 달려봐야(Profile) 안다.

| 명령 | 보여주는 것 | 언제 |
|---|---|---|
| `EXPLAIN LOGICAL` | 단순화한 계획 + 예상 비용 | 전체 모양 빠르게 보기 |
| `EXPLAIN` | 기본 물리 계획 | 기본 |
| `EXPLAIN VERBOSE` | 물리 계획 + 상세 정보 | 자세히 |
| `EXPLAIN COSTS` | 연산자별 **예상 비용·행 수** | **통계 문제 진단**(예상 행 수가 터무니없나?) |
| `EXPLAIN ANALYZE` | **실제로 실행**하고 실제 지표를 붙여 보여줌 | 예상 vs 실제 비교 (4절) |

**읽는 법 = 아래(잎)에서 위(뿌리)로, 데이터가 흐르는 방향대로**

```mermaid
flowchart BT
  S1["SCAN store_sales<br/>partitionRatio 1/1 · tabletRatio 192/192"] --> J1["HASH JOIN"]
  B1["EXCHANGE(BROADCAST)"] --> J1
  S2["SCAN time_dim<br/>predicate: t_hour = 8"] --> B1
  J1 --> A1["AGGREGATE(LOCAL)<br/>BE마다 부분 집계"]
  A1 --> G["EXCHANGE(GATHER)"]
  G --> A2["AGGREGATE(GLOBAL)<br/>최종 합치기"]
  A2 --> T["TOP-N"]
```

(공식 문서의 TPC-DS Q96 예시를 줄여 그림)

| 계획에서 볼 것 | 의미 | S4·S15와 연결 |
|---|---|---|
| `partitionRatio: 3/365` | 365개 파티션 중 3개만 읽음 | 파티션 프루닝 성공 |
| `tabletRatio: 192/192` | tablet 전부 읽음 | 버킷 프루닝 없음(조건에 버킷 키 없음) |
| `predicate:` / `PREDICATES` | SCAN까지 내려간(pushdown) 조건 | 내려가야 읽는 양이 준다 |
| `EXCHANGE(BROADCAST)` | 작은 쪽을 모든 BE에 복사 | 조인 방식 → S15 |
| `EXCHANGE(SHUFFLE)` | 키로 다시 나눠 보냄 | 〃 |
| `AGGREGATE(LOCAL)` → `GLOBAL` | 2단계 집계 | 6절 레시피 |

```sql
-- 보여주기용
EXPLAIN COSTS SELECT count(*) FROM orders WHERE dt = '2026-12-01' AND store_id = 7;
```

!!! warning "함정"
    `EXPLAIN`은 **예상**이다. 예상 행 수(`Estimates: {row: …}`)는 **통계**로 계산하므로, 통계가 낡거나 없으면 계획이 엉뚱해진다 → 3절. 실제 행 수는 `EXPLAIN ANALYZE`나 Profile로 본다.

!!! tip "실무 비교"
    Snowflake는 `EXPLAIN`이 있지만 보통 **실행 후 Query Profile**로 본다. Spark는 `df.explain("cost")`가 StarRocks `EXPLAIN COSTS`와 비슷한 역할(통계 기반 예상 크기).

---

## 3. CBO와 통계 수집

**한 줄 정의**: CBO는 논리 계획을 여러 물리 계획으로 바꿔 보고, **통계로 비용(CPU·메모리·네트워크·I/O)을 추정해** 가장 싼 것을 고른다. Cascades 프레임워크 기반, v1.19부터 기본 켜짐.

**비유**: 택시 기사가 **교통 정보(통계)** 로 경로를 고른다. 교통 정보가 어제 것이면 막히는 길로 간다.

**통계 종류**

| 종류 | 내용 | 자동 수집? | 저장 |
|---|---|---|---|
| 기본 통계 | row_count, data_size, **ndv**(서로 다른 값 수), null_count, min, max | **예**(내부 테이블 기본) | `_statistics_.column_statistics` |
| 히스토그램 (v2.4+) | 등높이(equi-height) 버킷 + MCV(가장 흔한 값) | **아니오** — 수동 | `_statistics_.histogram_statistics` |
| 다중 컬럼 결합 NDV (v3.5+) | 서로 연관된 컬럼 조합의 ndv | **아니오** — 수동 | `_statistics_.multi_column_statistics` |

- **히스토그램은 값이 크게 쏠린(skew) 컬럼 + 자주 필터하는 컬럼**에만. 고르게 분포하면 필요 없다. 문자열 컬럼은 MCV만 모은다.
- **다중 컬럼 통계**: 옵티마이저는 기본적으로 컬럼끼리 독립이라고 가정 → `city='Seoul' AND district='Gangnam'`처럼 연관된 조건은 행 수를 너무 적게 잡는다. 이걸 보정.

**자동 수집 흐름 (내부 테이블, 기본 켜짐)**

```mermaid
flowchart TD
  C["10분마다 데이터 변경 확인<br/>statistic_collect_interval_sec = 600"] --> H{"통계 건강도 < 0.8 ?<br/>statistic_auto_collect_ratio"}
  H -->|"아니오"| N["수집 안 함"]
  H -->|"예"| SZ{"작은 테이블(≤ 5GB)?"}
  SZ -->|"예"| FULL["바로 전체(full) 수집"]
  SZ -->|"아니오(큰 테이블)"| IV{"마지막 수집 후 12시간 지남?"}
  IV -->|"아니오"| N
  IV -->|"예"| H2{"건강도 < 0.3 ?<br/>statistic_auto_collect_sample_threshold"}
  H2 -->|"예"| SMP["샘플 수집"]
  H2 -->|"아니오(0.3~0.8)"| FULL2["전체 수집<br/>(대상 파티션 > 100GB면 샘플)"]
```

- 건강도 ≈ `1 − (지난 수집 이후 바뀐 행 / 전체 행)`. 바뀐 파티션만 다시 모은다.
- 시간대 제한: `statistic_auto_analyze_start_time` / `end_time`(기본 하루 종일).
- v3.5+: **Predicate Column**(WHERE·JOIN·GROUP BY·DISTINCT에 자주 쓰인 컬럼)을 자동 기록해, 컬럼이 많은 테이블은 그 컬럼만 모은다.
- **INSERT INTO / OVERWRITE 직후**: 비동기 수집을 걸고 최대 30초 기다린다(파티션 첫 적재일 때, 20만 행 넘으면 샘플).

| 수동 수집 | 쓰임 |
|---|---|
| `ANALYZE [FULL\|SAMPLE] TABLE t` | 기본 통계 한 번 (기본 FULL, 기본 동기 — 큰 테이블은 `WITH ASYNC MODE`) |
| `ANALYZE TABLE t UPDATE HISTOGRAM ON col` | 히스토그램 |
| `CREATE ANALYZE …` | 사용자 정의 자동 수집 작업 |
| `SHOW ANALYZE STATUS` | 수집 작업 상태 |

**외부 테이블(Hive·Iceberg·Hudi·Delta Lake)**

- v3.2+ 지원. 내부 테이블과 달리 **백그라운드 기본 수집이 없다** → `CREATE ANALYZE`로 자동 작업을 만들거나, v3.4+의 **쿼리가 트리거하는 수집**(`enable_query_trigger_analyze`)을 쓴다.
- 통계는 StarRocks의 `default_catalog._statistics_.external_column_statistics`에 저장 → **Hive Metastore·Iceberg 메타데이터에 쓰지 않고 다른 엔진과 공유되지 않는다.**

!!! warning "함정"
    - 히스토그램과 다중 컬럼 통계는 **자동 수집 대상이 아니다**. 쏠린 컬럼 때문에 계획이 틀리면 수동으로 만들어야 한다.
    - 큰 테이블은 기본 **12시간 간격**이라, 대량 적재 직후 몇 시간 동안 통계가 낡아 있을 수 있다.

!!! tip "실무 비교"
    | | StarRocks | Snowflake | Iceberg |
    |---|---|---|---|
    | 누가 모으나 | 내부 테이블은 자동(+수동 ANALYZE) | 완전 자동, 사용자 명령 없음 | 쓰는 엔진이 매니페스트에 파일별 min/max·null 수 기록 |
    | NDV | ndv 컬럼 | 내부 메타데이터 | Puffin 파일의 theta sketch(엔진이 별도 작성) |
    | StarRocks가 Iceberg 읽을 때 | 자기 `_statistics_`에 따로 저장 | – | Iceberg 쪽 통계를 갱신하지 않음 |

---

## 4. Query Profile — 실제 실행 기록

**한 줄 정의**: 쿼리에 참여한 모든 노드의 **실제 실행 정보**(시간·행 수·메모리·연산자별 지표)를 남긴 기록. v3.3+는 INSERT INTO FILES()·Broker Load 적재에도 나온다.

**비유**: 블랙박스. 달린 뒤에 어디서 얼마나 막혔는지 구간별로 본다.

**켜는 법**

| 설정 | 종류 | 기본값 | 뜻 |
|---|---|---|---|
| `enable_profile` | 세션 변수 | false | 모든 쿼리 Profile 기록 |
| `big_query_profile_threshold` | 세션 변수 | **30s** (v3.3.12·v3.4.2·v3.5.0+), 이전 버전은 0s(꺼짐) | 이 시간보다 오래 걸린 쿼리만 기록 |
| `runtime_profile_report_interval` | 세션 변수 | 10 (초) | 실행 중 Profile 보고 주기 (Runtime Profile, v3.1+) |
| `pipeline_profile_level` | 세션 변수 | 1 | 1 = 합쳐 보기, 2 = 원래 구조 |

- 운영에서 `enable_profile`을 **전역으로 계속 켜 두는 건 비추**(부하). 느린 쿼리만 잡으려면 `big_query_profile_threshold`.

**꺼내는 법**

```mermaid
sequenceDiagram
  participant U as 사용자
  participant FE as FE
  U->>FE: SET enable_profile = true; 쿼리 실행
  U->>FE: SELECT last_query_id()  /  SHOW PROFILELIST
  FE-->>U: query_id 목록 (완료·에러·10초 넘게 실행 중)
  U->>FE: ANALYZE PROFILE FROM '<query_id>' [, node_id]
  FE-->>U: 텍스트 요약 + 연산자별 지표 (시간 30% 넘으면 빨강, 15~30% 분홍)
  U->>FE: (또는) SELECT get_query_profile('<query_id>')
  FE-->>U: 원본 Profile
```

| 방법 | 특징 |
|---|---|
| FE 웹 UI `http://<fe>:<http_port>` → queries | Finished Queries 목록에서 Profile 링크 |
| `SHOW PROFILELIST` → `ANALYZE PROFILE FROM` | 텍스트로 시각화(색·진행 표시). 실행 중 쿼리도 ⏳🚀✅ 상태로 |
| `get_query_profile('<id>')` | 원본 텍스트 |
| `EXPLAIN ANALYZE <sql>` | **실제 실행**하고 바로 Profile 분석. SELECT 결과는 버림, **INSERT는 트랜잭션을 abort해서 데이터가 안 들어감**(default catalog 내부 테이블만) |

!!! warning "함정"
    `EXPLAIN ANALYZE`는 이름에 EXPLAIN이 있어도 **쿼리를 진짜 실행한다**. 1시간짜리 쿼리면 1시간 걸리고 그만큼 클러스터를 쓴다. (INSERT도 실행은 하고 커밋만 안 한다.)

!!! tip "실무 비교"
    Snowflake Query Profile ↔ StarRocks Query Profile. Snowflake의 "Most Expensive Nodes" ≈ `ANALYZE PROFILE`의 빨강/분홍 표시, "Bytes spilled to local/remote storage" ≈ `QuerySpillBytes`. 차이: Snowflake는 모든 쿼리 Profile이 자동으로 남고, StarRocks는 **켜야**(또는 임계값을 넘어야) 남는다.

---

## 5. Profile 핵심 지표 읽기

**한 줄 정의**: 지표는 **쿼리 전체 → Pipeline → Operator** 순으로 내려가며 본다. 전체에서 메모리·spill을, 그다음 가장 오래 걸린 연산자를 찾는다.

**비유**: 건강검진표. 종합 소견(전체) → 이상 수치 항목(연산자) → 세부 검사(연산자 지표).

**쿼리 전체 (Execution Overview)**

| 지표 | 경험칙 |
|---|---|
| `QueryPeakMemoryUsagePerNode` | 노드 메모리의 **80% 미만**이 정상 |
| `QuerySpillBytes` | **1GB 미만**이 정상 |
| `QueryCumulativeCpuTime` | `벽시계 시간 × 전체 코어`와 비교 → 병렬을 잘 쓰나 |
| `QueryCumulativeOperatorTime` | 연산자 시간 %의 분모 |
| `QueryPeakScheduleTime` | 단순 쿼리면 1초 미만 |
| Planner 총 시간 | 10ms 미만이면 신경 안 써도 됨 (MV가 많거나 외부 메타스토어면 길어짐) |

**Pipeline 시간 관계**

```mermaid
flowchart LR
  DT["DriverTotalTime"] --> AT["ActiveTime<br/>= Σ OperatorTotalTime + 오버헤드"]
  DT --> PT["PendingTime<br/>입력 비었음 · 출력 꽉 참 · 선행 조건 대기"]
  DT --> SC["ScheduleTime<br/>준비됐는데 코어 기다림"]
```

- PendingTime이 크면 그 Pipeline 자체가 느린 게 아니라 **앞(입력)이나 뒤(출력)를 기다리는 중**이다.

**OLAP Scan 연산자 — 가장 자주 보는 지표**

| 지표 | 뜻 | 이렇게 읽는다 |
|---|---|---|
| `RawRowsRead` / `RowsRead` | 필터 **전** / **후** 행 수 | 차이가 크면 필터는 되는데 많이 읽고 버림 |
| `PushdownPredicates` | 스토리지까지 내려간 조건 수 | 0 근처 + `ExprFilterRows` 큼 → pushdown 실패 |
| `TabletCount` | 읽은 tablet 수 | EXPLAIN의 tabletRatio와 대응 |
| `BytesRead`, `ScanTime`, `IOTaskExecTime` | 읽은 양·스캔 시간 | 이것들이 압도적이면 저장소가 느림 |
| `IOTaskWaitTime` + 낮은 `PeakIOTasks` | I/O 작업 대기 | I/O 스레드 풀 포화 |
| `RowsetsReadCount` / `SegmentsReadCount` | 읽은 rowset·segment 수 | 폭증하면 작은 파일 조각화 → compaction |
| `DeleteFilterRows` | 삭제 표시로 걸러진 행 | 크면 소프트 삭제 누적 → compaction |
| `Rollup` | 실제로 읽은 MV 이름 | MV를 탔는지 확인(S16) |

!!! warning "함정"
    연산자 시간이 **BE마다 크게 다르면**(최대 ≫ 최소) 그건 느린 연산이 아니라 **데이터 쏠림(skew)** 이다. 평균만 보면 놓친다.

!!! tip "실무 비교"
    Kafka 컨슈머 lag을 볼 때 파티션별 lag을 보듯, Profile도 **BE·tablet별 편차**를 본다. Iceberg를 Spark로 읽을 때 "files scanned / skipped"를 보듯, StarRocks는 `partitionRatio`·`tabletRatio`·`RawRowsRead`로 건너뛴 양을 본다.

---

## 6. 튜닝 레시피 — 증상 → 원인 → 처방

**한 줄 정의**: 공식 Best practice 문서의 플레이북. ① 전체 메모리·spill 확인 → ② 가장 오래 걸린 연산자 찾기(`OperatorTotalTime %` 정렬) → ③ 그 연산자의 **신호 지표**와 맞춰 보고 처방.

**비유**: 증상별 응급 처치 카드.

```mermaid
flowchart TD
  O["Profile 열기"] --> M{"Peak 메모리 > 80%<br/>또는 Spill > 1GB?"}
  M -->|"예"| MEM["메모리·spill 레시피<br/>exec_mem_limit · RAM · v3.2+ spill"]
  M -->|"아니오"| T["가장 느린 연산자 찾기"]
  T --> SC["SCAN"]
  T --> AG["AGGREGATE"]
  T --> JN["JOIN"]
  T --> EX["EXCHANGE"]
  T --> SO["SORT · WINDOW"]
```

| 연산자 | 신호 | 원인 | 처방 |
|---|---|---|---|
| Scan | `PushdownPredicates` ≈ 0, `ExprFilterRows` 큼 | 조건이 스토리지로 안 내려감 | `%LIKE%`·넓은 OR 대신 단순 비교, zonemap·Bloom 인덱스, MV |
| Scan | `BytesRead`·`IOTaskExecTime` 지배, 디스크 80~100% | 느린/차가운 저장소 | Data Cache, NVMe/SSD |
| Scan | tablet별 시간 편차 큼 | 버킷 키 쏠림 | 카디널리티 높은 키로 재버킷, 버킷 수↑ |
| Scan | `SegmentsReadCount` 폭증 | 작은 적재가 너무 잦음 | 적재 묶기, compaction |
| Aggregate | `HashTableSize`·메모리 급증 | 고카디널리티 GROUP BY | 롤업 MV, 넓은 문자열 키 → INT |
| Aggregate | 입력 행 엄청 많고 upstream EXCHANGE `BytesSent` 큼 | 부분(사전) 집계가 꺼짐 | `streaming_preaggregation_mode = 'force_preaggregation'` |
| Join | `BuildHashTableTime`·메모리 급증 | build 쪽이 너무 큼 | build/probe 바꾸기, build 쪽 미리 필터 |
| Join | **BROADCAST인데 `BytesSent` 거대** | 작은 줄 알았던 테이블이 큼(통계 의심) | `SHUFFLE` 힌트, `broadcast_row_limit`↓ |
| Join | `CROSS`/`NESTLOOP` | 등치 조건 없음 | 등치 조건 추가 |
| Join | 한 fragment의 `ProbeRows`만 거대 | 조인 키 쏠림 | 키 바꾸기·salt (S15 Skew Join) |
| Exchange | `NetworkTime` > 30%, `BytesSent` 큼 | 너무 많이 보냄 | 조인 방식 재검토, `transmission_compression_type = 'zstd'` |
| Sort | `SpillBytes` > 0 | 정렬이 디스크로 넘침 | LIMIT, 앞에서 미리 집계 |

**집계 단계 수** — 옵티마이저가 쿼리 모양에 따라 고른다.

| 단계 | 언제 |
|---|---|
| 1단계 | `DISTRIBUTED BY` 키가 `GROUP BY`의 부분집합 → BE 안에서 바로 끝 |
| 2단계 (local + global) | 일반적인 분산 GROUP BY |
| 3·4단계 | 무거운 `DISTINCT` (+ GROUP BY 카디널리티 높음/낮음) |

!!! warning "함정"
    "BROADCAST인데 BytesSent가 거대" 같은 계획 실수의 뿌리는 흔히 **낡은 통계**다. 힌트로 덮기 전에 `EXPLAIN COSTS`의 예상 행 수와 Profile의 실제 행 수를 비교해 보고, 차이가 크면 먼저 `ANALYZE TABLE`.

!!! tip "실무 비교"
    dbt 모델이 느려졌을 때 Snowflake에서 "Most Expensive Node → spill이면 웨어하우스 키우기, pruning 부족이면 clustering key"로 가는 흐름과 같다. StarRocks는 웨어하우스 크기 대신 `exec_mem_limit`·spill·버킷·MV가 손잡이다.

---

## 한눈에 요약

1. 쿼리는 **Planning(FE) → Scheduling(FE) → Execution(BE Pipeline)**. 계획은 Fragment → Pipeline → Operator 층이고, Profile은 기본으로 이 3층만 보여준다.
2. `EXPLAIN`은 **실행 없이 예상 계획**(아래→위로 읽기, `partitionRatio`·`tabletRatio`·predicate 확인), `EXPLAIN COSTS`는 예상 비용, **`EXPLAIN ANALYZE`는 실제로 실행**한다.
3. CBO는 **통계**로 비용을 추정한다. 내부 테이블 기본 통계는 자동(10분마다 확인, 건강도 0.8 기준), **히스토그램·다중 컬럼 통계는 수동**, 외부 테이블은 작업을 만들거나 v3.4+ 쿼리 트리거.
4. Query Profile은 `enable_profile` 또는 `big_query_profile_threshold`로 켜고, `SHOW PROFILELIST` → `ANALYZE PROFILE FROM`으로 본다.
5. 튜닝은 **메모리·spill → 가장 느린 연산자 → 신호 지표 → 처방** 순. 계획 실수면 통계부터 의심.

## 출처

- [Introduction to Query Tuning](https://docs.starrocks.io/docs/best_practices/query_tuning/query_plan_intro/)
- [Query plan](https://docs.starrocks.io/docs/best_practices/query_tuning/query_planning/)
- [Query Profile Overview](https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_overview/)
- [Explain Analyze (text-based Profile)](https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_text_based_analysis/)
- [Query Profile Metrics](https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_operator_metrics/)
- [Query Tuning Recipes](https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_tuning_recipes/)
- [Gather statistics for CBO](https://docs.starrocks.io/docs/using_starrocks/Cost_based_optimizer/)

(문서는 GitHub StarRocks/starrocks main 브랜치 `docs/en` 원본으로 읽음, 2026-12-07)

---

문제는 대화에서 풀어요.
