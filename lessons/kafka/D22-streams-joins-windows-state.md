# D22 · Kafka Streams 2부: 조인 · 코-파티셔닝 · 윈도우 · 상태 저장소

!!! abstract "오늘 목표"
    1. 4가지 조인(KStream–KStream, KStream–KTable, KTable–KTable, KStream–GlobalKTable)의 **누가 결과를 내보내는지(트리거)**, **윈도우가 필요한지**를 표로 구분한다.
    2. **코-파티셔닝**이 왜 필요한지, 언제 필요 없는지 말할 수 있다.
    3. 윈도우 4종(텀블링·호핑·슬라이딩·세션)과 **grace period(늦게 온 데이터)**, 상태 저장소·**changelog 토픽**·standby 복제본을 그림으로 설명한다.

**지난 진도와의 연결**: 어제(D21)는 상태 없는 변환과 KStream/KTable/GlobalKTable을 봤어요. 오늘은 **상태가 있는** 연산 — 두 흐름을 잇고(조인), 시간으로 자르고(윈도우), 그 중간 결과를 어디에 기억하는지(상태 저장소)를 봐요.

## 큰 그림

```mermaid
flowchart LR
  O[("orders 토픽<br/>key=customerId")] --> KS["KStream 주문"]
  C[("customers 토픽<br/>key=customerId")] --> KT["KTable 고객"]
  KS -- "join (같은 키·같은 파티션 수)" --> J["주문 + 고객 정보"]
  KT --> J
  J --> W["groupByKey()<br/>.windowedBy(5분)"]
  W --> AGG["count() / aggregate()"]
  AGG <--> SS[("로컬 상태 저장소<br/>RocksDB")]
  SS -. "변경 사항 백업" .-> CL[("APPID-store-changelog<br/>(컴팩션 토픽)")]
  AGG --> OUT[("출력 토픽")]
```

- 조인·집계·윈도우는 모두 **상태(state)** 가 필요하다 → 각 태스크가 **로컬 상태 저장소**를 갖고, 그 내용은 **changelog 토픽**에 백업된다.
- 조인하려면 같은 키가 **같은 태스크**에 와야 한다 → 그래서 **코-파티셔닝**.

---

## 1. 조인 4종 — "누가 방아쇠를 당기나"

**한 줄 정의**: 두 데이터 흐름을 **같은 키**로 짝지어 하나의 결과를 만든다.

**비유**: 택배 분류장.

- **스트림–스트림**: 두 트럭(주문, 결제)에서 내리는 상자를 **정해진 시간 안에 도착한 것끼리만** 짝짓는다 → 시간 창(윈도우) 필수.
- **스트림–테이블**: 상자가 도착할 때마다 **주소록(테이블)을 펼쳐서** 주소를 붙인다. 주소록이 바뀐다고 상자를 다시 보내지는 않는다.
- **테이블–테이블**: 두 주소록 중 **어느 쪽이 바뀌어도** 합친 주소록을 갱신한다.
- **스트림–GlobalKTable**: 분류원마다 **주소록 전체 사본**을 갖고 있어서, 아무 상자나 바로 찾아볼 수 있다.

| 조인 | 윈도우 | 결과를 내보내는 쪽(트리거) | 지원 | 코-파티셔닝 |
|---|---|---|---|---|
| KStream–KStream | **필수** (`JoinWindows`) | **양쪽** 새 레코드 | inner / left / outer | 필요 |
| KStream–KTable | 없음 | **스트림 쪽만** (테이블 갱신은 조용히 반영만) | inner / left | 필요 |
| KTable–KTable | 없음 | **양쪽** 갱신 | inner / left / outer | 필요 (외래키 조인은 불필요) |
| KStream–GlobalKTable | 없음 | **스트림 쪽만** | inner / left | **불필요** |

```mermaid
sequenceDiagram
  participant T as KTable customers
  participant S as KStream orders
  participant J as join 결과
  T->>T: (c1, Seoul) 저장
  S->>J: (c1, 주문A) 도착 → (주문A, Seoul) 출력 ✅
  T->>T: (c1, Busan) 갱신 → 출력 없음 ❌
  S->>J: (c1, 주문B) 도착 → (주문B, Busan) 출력 ✅
```

!!! warning "시험 함정"
    - **KStream–KTable**: 테이블 쪽이 바뀌어도 **결과가 나오지 않는다**. 오직 스트림 레코드가 들어올 때만.
    - **KStream–KStream**만 윈도우가 **필수**. "스트림-스트림 조인을 윈도우 없이" 하는 보기는 틀린 보기.
    - KStream–KTable 에는 **outer 조인이 없다**(inner, left만).
    - 스트림–테이블 조인에서 스트림 레코드가 **테이블 키보다 먼저** 도착하면 inner 조인은 결과 없음(left면 null과 짝).

!!! tip "실무 연결"
    Debezium CDC로 `customers` 테이블 변경을 토픽에 받고, 주문 이벤트 스트림과 **KStream–KTable 조인**으로 실시간 enrichment → Iceberg sink. 고객 테이블이 작고 키가 다르면 **GlobalKTable**로 받아 코-파티셔닝 걱정을 없앤다.

```java
KStream<String, Order> orders = builder.stream("orders");
KTable<String, Customer> customers = builder.table("customers");
orders.join(customers, (o, c) -> o.withCity(c.city()))   // 스트림-테이블: 윈도우 없음
      .to("orders-enriched");

KStream<String, Payment> payments = builder.stream("payments");
orders.join(payments, (o, p) -> o.paid(p),
    JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(10)))  // 스트림-스트림: 윈도우 필수
      .to("orders-paid");
```

---

## 2. 코-파티셔닝 (co-partitioning)

**한 줄 정의**: 조인할 두 입력이 **같은 키 → 같은 파티션 번호**로 가도록 맞춰져 있는 상태.

**비유**: 반 배정. 학생 명단(고객)과 시험지(주문)를 **같은 규칙으로 반 번호를 매겨야** 같은 교실(태스크)에서 만난다. 한쪽은 5반까지, 다른 쪽은 3반까지면 짝이 엇갈린다.

**조건 3가지**

| 조건 | 왜 |
|---|---|
| ① 두 입력의 **키가 같은 의미** (둘 다 customerId) | 짝을 지을 기준이 같아야 |
| ② **파티션 수가 같다** | `hash(key) % N`의 N이 같아야 같은 번호 |
| ③ **같은 파티셔너**(같은 직렬화·해시)로 썼다 | 같은 키가 같은 번호로 가야 |

```mermaid
flowchart LR
  subgraph OK["✅ 코-파티셔닝"]
    A1["orders p0..p3"] --- T0["태스크 0_0 .. 0_3"]
    B1["customers p0..p3"] --- T0
  end
  subgraph NG["❌ 파티션 수 다름"]
    A2["orders 4개"] --- X["시작 시 TopologyException"]
    B2["customers 6개"] --- X
  end
```

- Streams는 **시작할 때** 조인 입력의 파티션 수를 검사하고, 다르면 `TopologyException`으로 멈춘다(조용히 틀린 결과를 내지 않음).
- 키를 바꾼 뒤 조인하면(`selectKey` → `join`) Streams가 **리파티션 토픽**을 만들어 상대 쪽 파티션 수에 맞춰 준다(D21).
- **GlobalKTable**은 모든 인스턴스가 전체를 가지므로 코-파티셔닝이 **필요 없다**. 대신 저장 공간·시작 시간이 더 든다.
- KTable–KTable **외래키(foreign-key) 조인**도 내부 토픽으로 알아서 맞추므로 코-파티셔닝이 필요 없다.

!!! warning "시험 함정"
    - "파티션 수가 다르면 Streams가 자동으로 맞춘다" → **원본 입력 토픽끼리는 아니다**. 직접 리파티션(`repartition()`)하거나 토픽을 맞춰야 한다.
    - 코-파티셔닝 걱정을 없애는 보기 = **GlobalKTable**.

---

## 3. 윈도우 4종 — 시간을 자르는 방법

**한 줄 정의**: 키별 집계를 **시간 구간**으로 나눠서 하는 것. 시간은 기본적으로 **이벤트 시간**(레코드 타임스탬프)이다.

| 윈도우 | 모양 | 겹침 | 만드는 법 (4.x) | 예 |
|---|---|---|---|---|
| **텀블링(Tumbling)** | 고정 크기, 빈틈 없이 이어짐 | ❌ | `TimeWindows.ofSizeWithNoGrace(5분)` | 5분마다 주문 수 |
| **호핑(Hopping)** | 고정 크기, **advance < size** 만큼 이동 | ✅ | `TimeWindows.ofSizeWithNoGrace(5분).advanceBy(1분)` | 1분마다 갱신되는 최근 5분 합계 |
| **슬라이딩(Sliding)** | 레코드끼리 **시간 차이**가 기준 | ✅ | `SlidingWindows.ofTimeDifferenceWithNoGrace(5분)` | 5분 안에 들어온 레코드 묶음별 집계 |
| **세션(Session)** | **활동 사이 공백(gap)** 으로 끊김, 크기 가변, 키마다 다름 | ❌ | `SessionWindows.ofInactivityGapWithNoGrace(30분)` | 사용자 방문 세션 |

```text
시간(분)    0    1    2    3    4    5    6    7    8    9   10
텀블링 5분  [=========W1=========)[=========W2=========)
호핑 5분/1분[=========H1=========)
                 [=========H2=========)
                      [=========H3=========)   ← 같은 레코드가 여러 창에
세션 gap3분 x  x x   x          (3분 넘게 조용)   x x
            [===세션A===]                       [세션B]
```

**비유**

- 텀블링 = **시계의 정각마다 끊는 출석부**(겹치지 않음).
- 호핑 = **1분마다 다시 찍는 '최근 5분' 사진**(같은 레코드가 여러 사진에 찍힘).
- 세션 = **손님이 30분 동안 아무것도 안 하면 계산서를 닫는 식당**. 손님마다 길이가 다르다.

!!! warning "시험 함정"
    - **텀블링 = advance가 size와 같은 호핑**. 겹치면 호핑.
    - **세션 윈도우는 크기가 고정이 아니다** — 키(사용자)마다, 활동에 따라 달라지고, 새 레코드가 두 세션 사이를 메우면 **합쳐진다(merge)**.
    - 윈도우 집계 결과의 키는 `Windowed<K>` (원래 키 + 윈도우 시작·끝).
    - 4.0에서 `TimeWindows.of(size)`(옛 기본 grace 24시간)가 **제거**됐다 → `ofSizeWithNoGrace` 또는 `ofSizeAndGrace`로 **grace를 명시**해야 한다.

---

## 4. 늦게 온 데이터 — grace period와 `suppress`

**한 줄 정의**: **grace period** = 윈도우가 끝난 뒤에도 늦게 온 레코드를 **받아 주는 추가 시간**. 그 뒤에 오면 **버린다(drop)**.

**비유**: 시험 종료 후 **5분 유예**. 유예 안에 낸 답안은 채점하고, 그 뒤엔 받지 않는다.

```mermaid
flowchart LR
  A["윈도우 [10:00, 10:05)"] --> B["10:05 윈도우 끝"]
  B --> C["grace 2분 → 10:07까지 늦은 레코드 반영"]
  C --> D["10:07 이후 도착한 10:03 레코드 → 버림<br/>(dropped-records 지표 증가)"]
```

- "지금 몇 시인가"는 **스트림 시간(stream time)** = 지금까지 본 레코드 중 **가장 큰 타임스탬프**. 벽시계가 아니다.
- 윈도우 집계는 기본적으로 **레코드가 올 때마다 중간 결과를 계속 내보낸다**(갱신 스트림).
- 윈도우당 **최종 결과 한 번만** 내보내고 싶으면 `suppress(Suppressed.untilWindowCloses(...))` — 윈도우 + grace가 닫힐 때 한 번 출력.

```java
orders.groupByKey()
      .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(5), Duration.ofMinutes(2)))
      .count()
      .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
      .toStream()
      .to("orders-per-5min");
```

!!! warning "시험 함정"
    - grace가 지난 늦은 레코드는 **에러가 아니라 조용히 버려진다**(지표로만 확인).
    - `suppress` 없이 윈도우 count를 출력하면 같은 윈도우에 대해 **여러 번(갱신마다)** 결과가 나온다.

!!! tip "실무 연결"
    CDC 이벤트는 재처리·지연으로 늦게 오는 일이 흔하다. 윈도우 집계를 Iceberg에 쓸 땐 grace를 넉넉히 두고 `suppress`로 최종값만 쓰면 작은 파일·중복 업데이트를 줄일 수 있다.

---

## 5. 상태 저장소 · changelog 토픽 · standby 복제본

**한 줄 정의**: 상태 저장소(state store) = 태스크가 집계·조인 중간 결과를 담는 **로컬 키-값 저장소**(기본 **RocksDB**, 디스크). 모든 변경은 **changelog 토픽**에 백업된다.

**비유**: 가게 장부. 계산대(태스크) 옆에 **장부(RocksDB)** 를 두고, 적을 때마다 **본사 금고(changelog 토픽)** 에 사본을 보낸다. 가게가 불타도(인스턴스 장애) 새 가게가 금고 사본으로 장부를 **복원**한다. **standby** = 다른 가게가 미리 같은 장부를 따라 적고 있는 **예비 장부**.

```mermaid
sequenceDiagram
  participant T as 태스크 1_0 (인스턴스 A)
  participant R as RocksDB (로컬)
  participant CL as changelog 토픽
  participant B as 인스턴스 B
  T->>R: put(c1, count=5)
  T->>CL: (c1, 5) 기록
  Note over T: 인스턴스 A 장애
  B->>CL: changelog 처음부터 읽어 복원
  B->>B: 복원 끝나면 태스크 1_0 처리 재개
```

| 항목 | 내용 |
|---|---|
| 저장소 종류 | 영구(RocksDB, 기본) / 인메모리 (`Stores.inMemoryKeyValueStore`) |
| 위치 | `state.dir`/`application.id`/태스크ID/ |
| changelog 토픽 이름 | `<application.id>-<저장소 이름>-changelog` |
| changelog 정리 정책 | 키-값 저장소 = **compact** / 윈도우 저장소 = **compact,delete** |
| 장애 복구 | 새 인스턴스가 changelog를 읽어 **복원(restore)** 후 처리 재개 |
| 인터랙티브 쿼리 | `streams.store(...)`로 다른 서비스가 상태를 직접 조회 가능 |

### 핵심 설정

| 설정 | 기본값 | 의미 |
|---|---|---|
| `num.standby.replicas` | **0** | 태스크 상태의 **예비 사본 수**. 1 이상이면 장애 때 복원 시간이 짧아짐 |
| `statestore.cache.max.bytes` | **10485760 (10 MB)** | 저장소 앞 레코드 캐시(전체 스레드 합계). 같은 키 갱신을 모아 changelog·하류로 보내는 양을 줄임. 옛 이름 `cache.max.bytes.buffering` |
| `state.dir` | `${java.io.tmpdir}/kafka-streams` | 로컬 상태 디렉터리 |
| `windowstore.changelog.additional.retention.ms` | **86400000 (1일)** | 윈도우 changelog를 윈도우 보존 기간보다 더 남겨 두는 여유 |
| `replication.factor` | -1 (브로커 기본) | changelog·리파티션 같은 **내부 토픽**의 복제 계수 |

!!! warning "시험 함정"
    - 상태 저장소는 **브로커에 있지 않다**. 각 Streams 인스턴스의 **로컬 디스크**에 있고, 내구성은 **changelog 토픽**이 책임진다.
    - changelog는 **컴팩션 토픽** — 키별 최신값만 있으면 복원이 되기 때문.
    - standby는 **처리하지 않는다**. 상태만 따라 적다가 장애 시 그 인스턴스로 태스크가 옮겨 와 빨리 재개.
    - 캐시를 0으로 하면 갱신 **하나하나**가 하류로 나간다(테스트에서 자주 쓰는 설정).

!!! tip "실무 연결"
    MSK에서 Streams 앱을 쓸 때 changelog 토픽이 자동 생성되므로 `replication.factor`를 3으로 두고, 큰 상태라면 컨테이너 재시작마다 복원이 오래 걸리니 영구 볼륨 + `num.standby.replicas=1`을 검토한다.

---

## 한눈에 요약

1. 조인: **스트림–스트림만 윈도우 필수**, 스트림–테이블은 **스트림 쪽만** 결과를 만든다(테이블 갱신은 출력 없음), GlobalKTable 조인은 코-파티셔닝 불필요.
2. 코-파티셔닝 = 같은 키 의미 + **같은 파티션 수** + 같은 파티셔너. 어긋나면 시작 시 `TopologyException`.
3. 윈도우: 텀블링(겹침 없음) / 호핑(advance < size, 겹침) / 슬라이딩(시간 차이) / 세션(비활동 gap, 크기 가변·병합).
4. grace 지난 늦은 레코드는 **조용히 버림**. 최종값 한 번만 → `suppress(untilWindowCloses)`. 4.0부터 grace를 명시하는 팩토리만 남음.
5. 상태 = 로컬 RocksDB + **compact changelog 토픽** 백업, 복구는 changelog 재생, `num.standby.replicas`(기본 0)로 예비 사본.

## 출처

- [Apache Kafka — Streams DSL: Joining, Windowing](https://kafka.apache.org/documentation/streams/developer-guide/dsl-api.html)
- [Apache Kafka — Configuring a Streams Application](https://kafka.apache.org/documentation/streams/developer-guide/config-streams.html)
- [Confluent — Configure a Kafka Streams Application](https://docs.confluent.io/platform/7.8/streams/developer-guide/config-streams.html)
- [Red Hat Streams for Apache Kafka — Kafka Streams configuration properties](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/3.1/html/kafka_configuration_properties/kafka-streams-configuration-properties-str)

문제는 대화에서 풀어요.
