# D28 · 모의고사 3회 — 2회 오답 3개 바로잡기

!!! abstract "오늘 목표"
    1. MM2의 **Source · Checkpoint · Heartbeat** 커넥터가 각각 무엇을 옮기는지 표 한 장으로 구분한다.
    2. **KTable 조인 vs GlobalKTable 조인**에서 코-파티셔닝이 왜 필요하고 왜 필요 없는지 그림으로 이해한다.
    3. 컨슈머가 얼마나 뒤처졌는지 보는 지표 **records-lag / records-lag-max**를 다른 지표와 헷갈리지 않는다.

**지난 진도와의 연결**: 어제 저녁 모의고사 2회 17/20을 마쳤어요. 틀린 3문항(MM2 오프셋 번역, GlobalKTable, lag 지표)을 이 페이지에서 다시 잡고, 대화에서 **모의고사 3회 20문항**을 풀어요. 복습이 많이 밀려 있어서 이 페이지는 **개념 3개만**, 8분이면 읽어요.

## 큰 그림 — 오늘 볼 3칸

```mermaid
flowchart LR
  subgraph MM2["① MirrorMaker 2 (A → B)"]
    S["Source<br/>데이터·설정·ACL 복사<br/>+ offset-syncs 기록"] --> CK["Checkpoint<br/>그룹 오프셋 번역<br/>A.checkpoints.internal"]
    HB["Heartbeat<br/>연결 맥박"]
  end
  subgraph ST["② Streams 조인"]
    KT["KTable 조인<br/>코-파티셔닝 필수"]
    GK["GlobalKTable 조인<br/>전체 사본, 필요 없음"]
  end
  subgraph MON["③ 컨슈머 지표"]
    L["records-lag(-max)<br/>= 몇 건 뒤처짐"]
  end
```

---

## 1. MM2 — 누가 데이터를, 누가 책갈피를 옮기나

**한 줄 정의**: MM2는 커넥터 3개로 이루어져 있고, **데이터 복사(Source)** 와 **컨슈머 오프셋 번역(Checkpoint)** 은 서로 다른 커넥터가 한다.

**비유**: 이사할 때 **짐을 나르는 사람(Source)** 과, 읽던 책의 **책갈피를 새 집 책 쪽수에 맞게 옮겨 꽂는 사람(Checkpoint)** 이 따로 있어요. **맥박 재는 사람(Heartbeat)** 은 이사 트럭이 아직 오가는지 확인만 해요.

```mermaid
sequenceDiagram
  participant A as 소스 클러스터 A
  participant SRC as MirrorSourceConnector
  participant CK as MirrorCheckpointConnector
  participant B as 타깃 클러스터 B
  SRC->>A: orders 레코드 읽기
  SRC->>B: A.orders 에 쓰기 (+토픽 설정·ACL 동기화)
  SRC->>A: mm2-offset-syncs 에 "A의 1000 = B의 980" 대응표 기록
  CK->>A: 그룹 커밋 오프셋 + offset-syncs 읽기
  CK->>B: A.checkpoints.internal 에 번역된 오프셋 기록
  CK-->>B: (sync.group.offsets.enabled=true면) B의 __consumer_offsets 에 직접 반영
```

| 커넥터 | 옮기는 것 | 쓰는 토픽 |
|---|---|---|
| MirrorSourceConnector | 레코드, 토픽 설정, ACL, 새 파티션 | `A.orders`(원격 토픽), `mm2-offset-syncs.B.internal`(대응표, 재료) |
| **MirrorCheckpointConnector** | 컨슈머 그룹 오프셋 **번역** | `A.checkpoints.internal` (타깃 B에 있음) |
| MirrorHeartbeatConnector | 연결이 살아 있다는 신호 | `heartbeats` |

| 설정 | 뜻 | 기본값 |
|---|---|---|
| `sync.group.offsets.enabled` | 번역된 오프셋을 타깃의 `__consumer_offsets`에 직접 써서 페일오버 후 그룹이 바로 이어 읽게 함 | false |
| `emit.checkpoints.interval.seconds` | 체크포인트 기록 주기 | 60 |
| `sync.topic.acls.enabled` | ACL 복사 | true |

!!! warning "시험 함정"
    - "오프셋을 번역하는 건 Source" ❌ — Source는 **대응표(offset-syncs)라는 재료만** 남겨요. 번역해서 `checkpoints`에 쓰는 건 **Checkpoint**.
    - "MirrorOffsetConnector" 같은 이름은 **없어요**. 커넥터는 Source / Checkpoint / Heartbeat 3개뿐.
    - `mm2-offsets.<클러스터>.internal`은 **MM2 자신의 진행 위치**(Connect 오프셋 저장소)예요. 컨슈머 책갈피가 아니에요.

!!! tip "실무 연결"
    MSK 두 리전 사이에 MM2를 돌릴 때, Debezium CDC를 읽던 Iceberg sink 그룹을 DR 리전으로 옮기려면 `sync.group.offsets.enabled=true`를 켜 두거나 `RemoteClusterUtils.translateOffsets()`로 위치를 찾아야 처음부터 다시 읽지 않아요.

---

## 2. KTable 조인 vs GlobalKTable 조인 — 코-파티셔닝

**한 줄 정의**: **코-파티셔닝** = 조인하는 두 토픽이 **파티션 수·키·파티셔너가 같아서**, 같은 키가 양쪽에서 **같은 번호 파티션**에 들어 있는 상태.

**비유**: 반 번호별로 출석부(스트림)와 성적표(테이블)를 나눠 들고 있는 선생님들. 3반 출석부를 가진 선생님은 **3반 성적표만** 가지고 있어요. 그래서 반 나누는 방식(파티션 수)이 다르면 짝이 안 맞아요. GlobalKTable은 **모든 선생님에게 전교 성적표 전체 복사본**을 주는 방식이라 반 나누기와 상관없어요.

```mermaid
flowchart TB
  subgraph K["KStream–KTable 조인 (코-파티셔닝 필수)"]
    s0["orders p0"] --- t0["products p0"]
    s1["orders p1"] --- t1["products p1"]
    note1["태스크 0은 p0끼리만 봄<br/>파티션 수 다르면 TopologyException"]
  end
  subgraph G["KStream–GlobalKTable 조인"]
    g0["orders p0..p11"] --> full["products 전체 사본<br/>(인스턴스마다)"]
    note2["파티션 수 무관<br/>KeyValueMapper로 조인 키 고름"]
  end
```

| 비교 | KTable | GlobalKTable |
|---|---|---|
| 인스턴스가 가진 데이터 | 자기 태스크의 파티션만 | **전체** 데이터 |
| 스트림과 조인 시 코-파티셔닝 | **필요** (파티션 수 다르면 TopologyException) | **불필요** |
| 조인 키 | 스트림의 **레코드 키** 그대로 | **key selector**(KeyValueMapper)로 값에서 뽑을 수 있음 |
| 잘 맞는 데이터 | 크고 계속 바뀌는 테이블 | **작은 참조 테이블**(상품, 국가 코드) |
| 단점 | 리파티션 필요할 수 있음 | 메모리·디스크를 인스턴스마다 전체만큼 씀, 시작 시 전체 복원 |

!!! warning "시험 함정"
    - 문제에 **"small (reference) table"** + **"without co-partitioning / different partition counts"** 가 보이면 → **GlobalKTable**.
    - "KTable 조인은 파티션 수와 무관하다" ❌ — 파티션 수가 같아야 해요. 다르면 직접 `repartition()`으로 맞추거나 GlobalKTable을 써요.
    - KStream–KStream 조인은 **윈도우** 조인이라 참조 테이블 조회와는 다른 이야기예요.

!!! tip "실무 연결"
    Debezium으로 받은 `products` CDC 토픽(파티션 3개)으로 `orders`(파티션 12개)를 보강할 때, 상품 테이블이 작으면 GlobalKTable이 가장 간단해요.

```java
GlobalKTable<String, Product> products = builder.globalTable("products");
orders.join(products,
    (orderKey, order) -> order.productId(),      // 조인 키 고르기
    (order, product) -> enrich(order, product));
```

---

## 3. 컨슈머 lag 지표 — "몇 건 뒤처졌나"

**한 줄 정의**: **lag** = 파티션의 끝(로그 끝 오프셋, read_committed면 LSO)과 컨슈머 현재 위치의 **차이(건수)**.

**비유**: 줄 서 있는 손님 수. **lag = 아직 못 받은 주문 수**, latency = 한 번 주문받는 데 걸린 시간, rate = 1초에 받는 주문 수.

| 지표 (컨슈머 클라이언트 JMX, `consumer-fetch-manager-metrics`) | 뜻 |
|---|---|
| `records-lag` (파티션별) | 그 파티션에서 뒤처진 **건수** |
| **`records-lag-max`** | 이 컨슈머가 맡은 파티션 중 **가장 큰 lag** — 알람용 |
| `records-lag-avg` | 평균 lag |
| `records-lead-min` | 위치가 로그 **시작**에서 얼마나 앞서 있나 (작아지면 리텐션에 데이터가 지워지기 직전) |
| `records-consumed-rate` | 초당 읽는 건수 (속도) |
| `fetch-latency-avg/max` | Fetch 요청 하나 걸린 시간 |

| 단어 | 단위 |
|---|---|
| **lag** | 건수(오프셋 차이) |
| latency | 시간(ms) |
| rate | 초당 |

!!! warning "시험 함정"
    - "가장 뒤처진 파티션 lag이 1만 건 넘으면 알람" → **records-lag-max**. `fetch-latency-max`는 시간이라 틀려요.
    - 브로커 쪽에서 보려면 CLI `kafka-consumer-groups --describe`(LAG 열)로 봐요. 이건 지표가 아니라 도구예요.

!!! tip "실무 연결"
    MSK에서는 CloudWatch의 `MaxOffsetLag`/`SumOffsetLag`(그룹 단위)를 많이 써요. 클라이언트 JMX의 `records-lag-max`와 같은 질문("얼마나 밀렸나")에 답해요.

---

!!! note "덤 — ksqlDB 쿼리 3종 판별 (2회 복습에서 틀린 것)"
    | 문장에 보이면 | 쿼리 종류 |
    |---|---|
    | `CREATE STREAM/TABLE … AS SELECT` | **persistent** (백그라운드에서 계속 돌며 결과 토픽에 씀) |
    | `SELECT … EMIT CHANGES` (CREATE 없음) | **push** (바뀔 때마다 계속 받음) |
    | `SELECT … WHERE key=…` (둘 다 없음) | **pull** (지금 값 한 번, 끝) |

## 한눈에 요약

1. MM2: **Source**=데이터·설정·ACL + 대응표, **Checkpoint**=오프셋 번역 → `A.checkpoints.internal`, **Heartbeat**=맥박.
2. 페일오버 후 바로 이어 읽기 = Checkpoint의 `sync.group.offsets.enabled=true` (기본 false).
3. KTable 조인 = 코-파티셔닝 필수, GlobalKTable = 전체 사본·key selector·작은 테이블.
4. lag=건수, latency=시간, rate=속도. 알람은 **records-lag-max**.
5. ksqlDB: CREATE AS → persistent, EMIT CHANGES → push, 둘 다 없음 → pull.

## 출처

- [Apache Kafka — Geo-replication (MirrorMaker 2)](https://kafka.apache.org/documentation/#georeplication) · [KIP-382 MirrorMaker 2.0](https://cwiki.apache.org/confluence/display/KAFKA/KIP-382%3A+MirrorMaker+2.0)
- [Apache Kafka Streams — Joining (DSL)](https://kafka.apache.org/documentation/streams/developer-guide/dsl-api.html#joining)
- [Apache Kafka — Consumer fetch metrics](https://kafka.apache.org/documentation/#consumer_fetch_monitoring)
- [Confluent — ksqlDB queries](https://docs.confluent.io/platform/current/ksqldb/concepts/queries.html)
- 출제 경향 참고: [danielsobrado/CCDAK-Exam-Questions](https://github.com/danielsobrado/CCDAK-Exam-Questions) (영역 구성)

문제는 대화에서 풀어요.
