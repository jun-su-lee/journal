---
title: "14장 Kafka Streams — 토폴로지 · KStream/KTable · 상태 없는 변환 · 조인 · 윈도우 · 상태 저장소"
chapter: 14
days: [D21, D22]
updated: 2026-12-08
---

# 14장 Kafka Streams 1부 — 토폴로지 · KStream/KTable/GlobalKTable · 상태 없는 변환

!!! abstract "오늘 목표"
    1. Streams 앱이 **그냥 컨슈머+프로듀서를 감싼 라이브러리**라는 것, 그리고 `application.id`가 무슨 일을 하는지 말할 수 있다.
    2. **KStream / KTable / GlobalKTable**을 "이벤트 vs 최신 상태 vs 전체 복제본"으로 구분한다.
    3. 상태 없는 변환(`filter`, `mapValues`, `map`, `selectKey`, `split`)에서 **어떤 연산이 리파티션을 부르는지** 안다.

**지난 진도와의 연결**: D13~D14 정확히 한 번에서 `processing.guarantee=exactly_once_v2`를 봤죠. 그 설정이 사는 곳이 오늘 배우는 Kafka Streams예요.

!!! note "오늘은 개념 3개만"
    밀린 복습이 많아서(복습 우선 규칙) 14장 1부를 핵심 3개로 압축했어요. 조인·윈도우·상태 저장소·테스트는 2·3부에서.

## 큰 그림

```mermaid
flowchart LR
  IN[("입력 토픽<br/>orders")] --> S["소스 프로세서<br/>builder.stream()"]
  S --> F["filter()<br/>상태 없음"]
  F --> MV["mapValues()<br/>키 유지"]
  MV --> SK["selectKey()<br/>키 변경 ⚠️"]
  SK -. "다음에 groupBy/join이 오면" .-> RP[("내부 리파티션 토픽<br/>APPID-...-repartition")]
  RP --> AGG["groupByKey().count()<br/>(2부: 상태 있음)"]
  MV --> SINK["싱크 프로세서<br/>.to()"]
  SINK --> OUT[("출력 토픽")]
```

- Streams는 **별도 클러스터가 아니라 라이브러리(JAR)**. 내 앱 프로세스 안에서 돌아가고, 확장은 같은 `application.id`로 인스턴스를 더 띄우면 된다.
- 내부적으로 **컨슈머 그룹 = application.id**. 파티션이 인스턴스·스레드에 나뉘어 할당된다(D7 컨슈머 그룹과 같은 원리).

---

## 1. Streams 앱의 뼈대 — 토폴로지와 `application.id`

**한 줄 정의**: 토폴로지 = 소스 → 프로세서들 → 싱크로 이어진 **처리 그래프(DAG)**. `application.id`는 이 앱의 **이름표이자 컨슈머 그룹 ID**.

**비유**: 공장 컨베이어 벨트. 소스는 **원자재 입고구**, 프로세서는 **작업대**, 싱크는 **출고구**. `application.id`는 **공장 이름** — 같은 이름의 공장을 하나 더 지으면 일을 나눠 맡는다.

| 구성요소 | 하는 일 | 코드 |
|---|---|---|
| 소스 프로세서 | 토픽에서 레코드를 읽음 | `builder.stream("orders")` |
| 스트림 프로세서 | 변환·집계 | `.filter(...)`, `.mapValues(...)` |
| 싱크 프로세서 | 결과를 토픽에 씀 | `.to("big-orders")` |
| 태스크(Task) | **입력 파티션 1개당 1개** 생기는 실행 단위 | 파티션 6개 → 태스크 6개 |
| 스트림 스레드 | 태스크를 실제로 돌리는 스레드 | `num.stream.threads` |

```mermaid
flowchart TB
  subgraph A["인스턴스 A (num.stream.threads=2)"]
    T1["스레드1: 태스크 0_0, 0_1"]
    T2["스레드2: 태스크 0_2"]
  end
  subgraph B["인스턴스 B (같은 application.id)"]
    T3["스레드1: 태스크 0_3, 0_4, 0_5"]
  end
```

- 최대 병렬성 = **입력 파티션 수**(= 태스크 수). 태스크보다 스레드가 많으면 남는 스레드는 논다.

### 핵심 설정

| 설정 | 기본값 | 의미 |
|---|---|---|
| `application.id` | **없음(필수)** | 컨슈머 그룹 ID, 내부 토픽 이름 접두어, 상태 디렉터리 이름 |
| `bootstrap.servers` | 없음(필수) | 접속할 브로커 |
| `num.stream.threads` | **1** | 인스턴스당 스트림 스레드 수 |
| `processing.guarantee` | `at_least_once` | `exactly_once_v2`로 EOS (D14) |
| `commit.interval.ms` | 30000 (EOS면 100) | 진행 상황 커밋 주기 |
| `replication.factor` | -1 (브로커 기본값 사용) | **내부 토픽**(리파티션·changelog)의 복제 계수 |
| `state.dir` | `${java.io.tmpdir}` 아래 | 로컬 상태 저장소 위치 |

```java
Properties props = new Properties();
props.put(StreamsConfig.APPLICATION_ID_CONFIG, "order-filter");
props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "b1:9092");
StreamsBuilder builder = new StreamsBuilder();
builder.stream("orders").filter((k, v) -> isBig(v)).to("big-orders");
KafkaStreams streams = new KafkaStreams(builder.build(), props);
streams.start();
```

!!! warning "시험 함정"
    - `application.id`를 바꾸면 **새 컨슈머 그룹**이 된다 → 커밋된 오프셋·내부 토픽·로컬 상태를 이어받지 못하고 처음부터(또는 `auto.offset.reset` 기준) 다시 처리.
    - "Streams 앱을 확장하려면 별도 클러스터를 늘린다" ❌ → **같은 application.id로 인스턴스를 더 띄운다** ✅
    - 병렬성 상한은 스레드 수가 아니라 **입력 파티션 수**.

!!! tip "실무 연결"
    MSK에서 Streams 앱을 쓰면 내부 토픽(`<application.id>-...-repartition`, `-changelog`)이 자동 생성된다. 브로커에서 `auto.create.topics.enable=false`여도 Streams는 AdminClient로 직접 만들기 때문에 괜찮지만, **ACL은 `application.id` 접두어 토픽에 CREATE 권한**이 필요하다.

**Kafka 4.x 변화**: `processing.guarantee`의 옛 값 `exactly_once`·`exactly_once_beta`는 4.0에서 제거, `exactly_once_v2`만 남음. 새 Streams 전용 리밸런스 프로토콜(KIP-1071)이 `group.protocol=streams`로 추가됨(기본은 `classic`).

---

## 2. KStream vs KTable vs GlobalKTable

**한 줄 정의**: KStream = **모든 이벤트의 흐름**(insert), KTable = **키별 최신 값**(upsert), GlobalKTable = **모든 인스턴스가 전체 파티션을 다 가진 KTable**.

**비유**: 은행.
- KStream = **거래 내역서**(입금 1만, 출금 3천… 한 줄도 버리지 않음)
- KTable = **현재 잔액**(같은 계좌의 새 값이 오면 덮어씀)
- GlobalKTable = **지점마다 비치된 전체 환율표 사본**(어느 지점이든 전부 갖고 있음)

| | KStream | KTable | GlobalKTable |
|---|---|---|---|
| 의미 | 이벤트(사실의 기록) | 키별 최신 상태 | 키별 최신 상태(전체 복제) |
| 같은 키 두 번 오면 | **둘 다** 남음 | 뒤 값이 **덮어씀** | 덮어씀 |
| `null` 값(tombstone) | 그냥 레코드 | 그 키 **삭제** | 삭제 |
| 각 인스턴스가 가진 데이터 | 할당된 파티션만 | 할당된 파티션만 | **모든 파티션** |
| 조인 시 코-파티셔닝 필요 | 예 | 예 | **아니오** |
| 만드는 법 | `builder.stream()` | `builder.table()` | `builder.globalTable()` |
| 어울리는 토픽 | 클릭·주문 이벤트 | 컴팩션 토픽(고객 정보) | 작은 참조 데이터(국가 코드) |

```mermaid
sequenceDiagram
  participant T as 토픽 (key=u1)
  participant S as KStream
  participant K as KTable
  T->>S: (u1, 서울)
  T->>K: (u1, 서울)
  T->>S: (u1, 부산)
  T->>K: (u1, 부산)
  Note over S: [서울, 부산] 둘 다 흐름
  Note over K: u1 = 부산 (덮어씀)
  T->>K: (u1, null)
  Note over K: u1 삭제
```

**스트림-테이블 이중성**: 스트림을 키별로 모으면 테이블이 되고(집계), 테이블의 변경을 하나씩 흘리면 스트림이 된다(`table.toStream()`). KTable의 백업이 **컴팩션된 changelog 토픽**인 이유가 이것(D10 로그 컴팩션과 연결).

!!! warning "시험 함정"
    - "같은 키의 이전 값이 필요 없고 최신만 필요" → **KTable**. "모든 이벤트를 세야 함" → **KStream**.
    - GlobalKTable은 **입력 토픽 파티션 수가 달라도** 조인 가능(코-파티셔닝 불필요). 대신 **모든 인스턴스가 전체 데이터를 복제**하므로 작은 데이터에만.
    - KTable에서 `null` 값은 "값이 없음"이 아니라 **삭제**.

!!! tip "실무 연결"
    Debezium CDC 토픽(키 = PK, 값 = 행 이후 상태)은 그대로 **KTable**로 읽으면 "테이블의 현재 상태"가 된다. DELETE 이벤트 뒤에 오는 tombstone이 KTable에서 행 삭제로 반영되는 것도 같은 원리.

---

## 3. 상태 없는 변환과 리파티션

**한 줄 정의**: 레코드 하나만 보고 결과가 정해지는 변환. 이전 레코드를 기억할 필요가 없어서 **상태 저장소가 없다**.

**비유**: 공항 검색대. 앞사람이 누군지 몰라도 내 짐만 보고 통과/불통(`filter`), 라벨 다시 붙이기(`mapValues`)를 할 수 있다. 하지만 **목적지 라벨(키)을 바꾸면** 다른 게이트로 다시 보내야 한다(리파티션).

| 연산 | 하는 일 | 키 변경? | 리파티션 유발? |
|---|---|---|---|
| `filter` / `filterNot` | 조건에 맞는 것만 통과 | 아니오 | 아니오 |
| `mapValues` | 값만 변환 | 아니오 | **아니오** |
| `map` | 키·값 모두 변환 | **예(가능)** | 다음에 그룹·조인 오면 **예** |
| `selectKey` | 새 키 지정 | **예** | 다음에 그룹·조인 오면 **예** |
| `flatMap` / `flatMapValues` | 1개 → 0~N개 | flatMap만 예 | flatMap만 예 |
| `split().branch()` | 조건별로 여러 스트림으로 나눔 | 아니오 | 아니오 |
| `peek` / `foreach` | 부수효과(로그 등) | 아니오 | 아니오 (`foreach`는 종단 연산) |
| `merge` | 두 스트림 합치기 | 아니오 | 아니오 |

### 리파티션은 언제, 왜?

```mermaid
flowchart LR
  A["stream (key=userId)"] --> B["selectKey(→ country)"]
  B --> C{"다음이 groupByKey / join?"}
  C -- 예 --> D[("내부 토픽<br/>APPID-...-repartition<br/>새 키로 다시 파티셔닝")]
  D --> E["count() 등"]
  C -- 아니오 --> F["그대로 진행 (리파티션 없음)"]
```

1. 키를 바꾸면, 같은 새 키를 가진 레코드가 **여러 태스크에 흩어져** 있다.
2. 그 상태로 키별 집계를 하면 결과가 쪼개진다.
3. 그래서 Streams가 **내부 리파티션 토픽**에 새 키로 다시 써서(=프로듀서) 다시 읽는다(=컨슈머).
4. 리파티션은 네트워크·디스크 비용이 크다 → **키를 안 바꿀 거면 `map` 대신 `mapValues`**.

!!! warning "시험 함정"
    - `map`과 `mapValues` 결과가 같아 보여도, `map`은 키 변경 가능성 때문에 **이후 그룹·조인에서 리파티션을 강제**한다. 값만 바꿀 땐 `mapValues`.
    - 리파티션은 키를 바꾼 **즉시가 아니라**, 그 뒤에 `groupByKey`·`join` 같은 **키 기반 연산이 올 때** 일어난다.
    - 옛 `branch()`는 deprecated → **`split()` + `Branched`** 를 쓴다(4.0에서 옛 API 제거).

!!! tip "실무 연결"
    CDC 이벤트를 고객 ID 기준으로 집계하려고 `selectKey(customerId)`를 하면 리파티션 토픽이 생긴다. MSK 디스크·처리량 계획에 이 내부 토픽도 넣어야 한다. 입력 토픽을 처음부터 원하는 키로 쓰면(Debezium `message.key.columns`) 리파티션을 피할 수 있다.

```java
KStream<String, Order> orders = builder.stream("orders");
orders.filter((k, o) -> o.amount() > 100)
      .mapValues(o -> o.withCurrency("KRW"))   // 키 유지 → 리파티션 없음
      .split()
        .branch((k, o) -> o.isDomestic(), Branched.withConsumer(s -> s.to("domestic")))
        .defaultBranch(Branched.withConsumer(s -> s.to("overseas")));
```

---

# 14장 Kafka Streams 2부 — 조인 · 코-파티셔닝 · 윈도우 · 상태 저장소 (D22)

## 4. 조인 4종 — "누가 방아쇠를 당기나"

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

## 5. 코-파티셔닝 (co-partitioning)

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

## 6. 윈도우 4종 — 시간을 자르는 방법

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

## 7. 늦게 온 데이터 — grace period와 `suppress`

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

## 8. 상태 저장소 · changelog 토픽 · standby 복제본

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

# 14장 Kafka Streams 3부 — 처리 보장 · Processor API · TopologyTestDriver (D23)

```mermaid
flowchart LR
  IN[("입력 토픽")] --> P["Processor 노드<br/>process() → forward()"] --> OUT[("출력 토픽")]
  P <--> SS[("상태 저장소")]
  G{{"processing.guarantee"}} -.-> P
  T["TopologyTestDriver<br/>(브로커 없음)"] -. "같은 Topology 실행" .-> P
```

## 9. 처리 보장 — `processing.guarantee`

- **한 줄 정의**: 장애 후 재처리 때 결과가 겹칠 수 있는지(at_least_once, 기본) / 정확히 한 번인지(exactly_once_v2).
- **비유**: 송금 + 장부 + 도장을 한 봉투(트랜잭션)에 넣어 한 번에 제출.
- **동작**: 스레드당 트랜잭션 프로듀서 → 결과·changelog 쓰기 + sendOffsetsToTransaction → commit.interval.ms마다 commitTransaction. 내부 컨슈머는 read_committed 자동.

| 설정 | 기본값 | 메모 |
|---|---|---|
| `processing.guarantee` | at_least_once | EOS = exactly_once_v2 (v1·beta 4.0 제거) |
| `commit.interval.ms` | 30000 | EOS면 100 |

- **시험 함정**: EOS 범위는 카프카 안(외부 DB/HTTP 호출은 보장 밖). Connect의 exactly.once.source.support와 다른 설정.
- **실무 연결**: Streams EOS 출력을 Iceberg sink로 받을 땐 sink 소비자 isolation.level=read_committed.

## 10. Processor API

- **한 줄 정의**: DSL 대신 노드를 직접 구현하는 저수준 API. `init(context)` → `process(Record)` → `context.forward(record)`.
- **비유**: DSL = 레고 세트, Processor API = 조각칼.

| 요소 | 역할 |
|---|---|
| `process(Record)` | 레코드마다 호출, 반환값 void |
| `context.forward(r)` | 하류로 보냄. 안 부르면 drop |
| `context.schedule(interval, type, punctuator)` | 주기 작업 |
| STREAM_TIME | 레코드 타임스탬프로 진행. 입력 없으면 안 불림 |
| WALL_CLOCK_TIME | 실제 시계. 입력 없어도 불림 |
| DSL 혼용 | `process()`, `processValues()` (4.0에서 transform 계열 제거) |

- **실무 연결**: CDC 중복 제거, "N분간 결제 없으면 알림" = Processor + 상태 저장소 + WALL_CLOCK 펑추에이터.

## 11. TopologyTestDriver

- **한 줄 정의**: `kafka-streams-test-utils`의 테스트 도구. 브로커 없이 Topology에 레코드를 넣고 출력·상태를 검사.
- **비유**: 도로 대신 운전 시뮬레이터.
- **흐름**: `new TopologyTestDriver(topology, props)` → `createInputTopic` → `pipeInput(k, v[, ts])` → `createOutputTopic` → `readKeyValue()`·`readValuesToList()`·`isEmpty()` → `getKeyValueStore()` → `close()`.

| 움직일 시간 | 방법 |
|---|---|
| 스트림 시간 | `pipeInput(k, v, timestamp)` |
| 벽시계 | `driver.advanceWallClockTime(Duration)` |

- 단일 Processor만 테스트 = `MockProcessorContext`(forwarded(), 펑추에이터는 직접 호출). 실제 브로커가 필요한 통합 테스트 = 임베디드/Testcontainers.
- **시험 함정**: 레코드 1건씩 동기 처리, 벽시계는 저절로 안 감, close() 필수.

## 내가 헷갈렸던 점
- (D30 아침 복습 Q11 Don't know → 변형 ✅) TopologyTestDriver가 무엇을 하는지 → **브로커 없이** 토폴로지를 메모리에서 동기 실행하는 단위 테스트 도구. TestInputTopic.pipeInput → TestOutputTopic.readKeyValue, 상태 저장 연산(count 등)도 `getKeyValueStore`로 확인. EmbeddedKafkaCluster는 통합 테스트. (같은 날 모의고사 Q26 standby·Q27 IQ는 ✅ — 4회 오답 극복)
- (D29 아침 모의고사 Q14·Q15, 첫 변형도 모름 → changelog 설명 뒤 ✅) **standby replica vs application.server**. changelog 토픽 = 메모장 변경을 적는 백업 일기장(브로커에 있음, compact·복제) → 복원과 standby 모두 여기서 읽음. 장면: 서버 A·B가 파티션을 나눠 맡고, 각자 로컬 메모장(RocksDB)을 가짐. B가 죽으면 A가 changelog를 처음부터 읽어 메모장을 복원(수십 분) → `num.standby.replicas=1`이면 A가 B 메모장 복사본을 미리 갖고 있어 바로 재개. 'key 42는 B에 있음' → B의 주소를 알려면 각 인스턴스가 `application.server=host:port`를 설정(Interactive Queries, `queryMetadataForKey`). 요령: **standby=예비 메모장, application.server=내 명함**.
- (D29 아침 질문) 'Streams가 뭐 하는 애?' → 앱 안에 넣는 라이브러리(컨슈머+가공+프로듀서+로컬 메모장). 커밋 1번 = 입력 오프셋 저장 + 메모장 flush + 출력 확정. 'v2는 왜?' → v1은 태스크(파티션)마다 트랜잭션 프로듀서(파티션 100개면 100개), v2(KIP-447)는 그룹 세대로 좀비를 막아 **스레드당 1개**. 4.x에선 v2만 남음.
- (D27 저녁 모의고사 Q18) 12파티션 스트림 + 3파티션 작은 테이블을 코-파티셔닝 없이 → KTable 조인으로 ❌. KStream-KTable 조인은 **파티션 수·키·파티셔너가 같아야** 함(다르면 시작 시 TopologyException). **GlobalKTable**은 인스턴스마다 전체 사본 + key selector라 코-파티셔닝 불필요(대신 작은 테이블). 요령: small table + without co-partitioning → GlobalKTable.
- (D26 저녁) TopologyTestDriver에서 WALL_CLOCK 펑추에이터 트리거 방법을 잊음 → 드라이버 안의 시계는 가짜라 `Thread.sleep()`은 소용없음. 번호표(STREAM_TIME)는 **더 늦은 타임스탬프 레코드**로, 벽시계(WALL_CLOCK_TIME)는 **`advanceWallClockTime(Duration)`**으로 민다. 질문 '토폴로지가 뭐냐' → source→processor(+state store)→sink로 이어진 공장 설계도(`builder.build()`), 태스크 = 파티션마다 한 벌씩 복사한 작업 라인.
- (D24 저녁) 8파티션·2인스턴스×2스레드 → 태스크 4로 답함(스레드 수와 혼동). **태스크 수 = 입력 파티션 수(8)**, 스레드 4개가 2개씩 나눠 맡는다.

- **map vs mapValues** (D21 아침 ❌): 키를 그대로 돌려주는 `map()`도 Streams는 "키가 바뀌었을 수 있음"으로 보고 뒤의 `groupByKey()`에서 리파티션한다. 값만 바꿀 땐 `mapValues()`. 요령: **Values가 붙으면 키는 안전**.
- **EOS commit.interval.ms** (D22 아침 Don't know): EOS면 기본 30000→**100 ms**. 커밋 1번=트랜잭션 1번 → 키우면 처리량↑, read_committed 소비자 지연↑. 요령: 택배 봉인 주기.
- **리파티션 조합** (D23 아침 ❌): mapValues+groupByKey에 리파티션이 생긴다고 착각 → 키를 바꿀 수 있는 연산(selectKey·map·flatMap) 뒤에만 생긴다.
- **EOS commit.interval.ms 재확인** (D23 아침 ❌ 5000으로 답함): 30000 → 100.
- **펑추에이션 종류** (D23 아침 모름·변형 ❌): STREAM_TIME은 입력이 끊기면 시간이 멈춰 0번 실행 → 입력 없어도 돌아야 하면 WALL_CLOCK_TIME. 요령: 번호표 vs 벽시계.
- **forward** (D23 아침 모름, D24 아침 또 모름 → 변형 ✅): process()는 void라 `return`으로 못 보냄, 직접 Producer도 아님 → `context.forward(r)`를 불러야만 하류로 감(조건부면 `if (...) context.forward(r)`). 요령: 우체통에 넣어야 배달.
- **브로커 없는 테스트** (D23 아침 ❌ EmbeddedKafka로 답함): `kafka-streams-test-utils`의 TopologyTestDriver. 벽시계 펑추에이터는 `advanceWallClockTime()`.
- **태스크 수** (D21 저녁 ❌): 파티션 4·인스턴스 2×스레드 1을 태스크 2개로 착각 → 태스크 수 = **입력 파티션 수**(스레드·인스턴스 수 무관). 스레드가 태스크보다 많으면 남는 스레드는 논다. 요령: 작업표 수 = 일감 수.

## 관련 노트

- [4장 컨슈머](04-consumer.md) — 컨슈머 그룹·파티션 할당 (Streams 태스크 할당의 바탕)
- [6장 내부 메커니즘](06-internals.md) — 로그 컴팩션 (KTable changelog)
- [8장 정확히 한 번](08-exactly-once.md) — `processing.guarantee=exactly_once_v2`

## 한눈에 요약

1. Streams = **라이브러리**. 확장은 같은 `application.id`로 인스턴스 추가, 병렬성 상한은 **입력 파티션 수(태스크 수)**.
2. `application.id` = 컨슈머 그룹 ID + 내부 토픽·상태 디렉터리 접두어. 바꾸면 새 앱.
3. KStream = 모든 이벤트, KTable = 키별 최신(null=삭제), GlobalKTable = 모든 인스턴스에 전체 복제(코-파티셔닝 불필요).
4. `mapValues`는 키 유지, `map`·`selectKey`는 키 변경 → 뒤에 그룹·조인이 오면 **리파티션 토픽**.
5. (2부) 스트림-스트림만 윈도우 필수, 스트림-테이블은 스트림 쪽만 결과, 코-파티셔닝=같은 키·파티션 수, 윈도우 4종·grace 후 drop, 상태=RocksDB+compact changelog·standby.
6. 4.x: `exactly_once_v2`만 남음, `branch()` 대신 `split()`, Streams 전용 리밸런스 프로토콜(`group.protocol=streams`) 추가.
7. (3부) EOS=exactly_once_v2·commit 100ms, Processor는 forward로만 전달, STREAM_TIME vs WALL_CLOCK_TIME, TopologyTestDriver로 브로커 없이 테스트.

## 출처

- [Apache Kafka 4.3 — Kafka Streams Configs](https://kafka.apache.org/43/configuration/kafka-streams-configs/)
- [Apache Kafka — Configuring a Streams Application](https://kafka.apache.org/43/streams/developer-guide/config-streams/)
- [Apache Kafka — Streams DSL (Developer Guide)](https://kafka.apache.org/documentation/streams/developer-guide/dsl-api.html)
- [Apache Kafka — Testing a Streams Application](https://kafka.apache.org/43/streams/developer-guide/testing/)
- [KIP-820: Extend KStream process with new Processor API](https://cwiki.apache.org/confluence/display/KAFKA/KIP-820%3A+Extend+KStream+process+with+new+Processor+API)


### D25 저녁 복습에서 헷갈린 점 (윈도우 grace)

- 윈도우 문제 상황 자체를 이해 못함 → **목적 = 5분마다 주문 수 세기**, 문제 = 늦게 오는 레코드. 닫힘 = 칸 끝 + grace, 판단 시계 = stream time(본 것 중 최대 event time). 닫힌 뒤 온 레코드는 **버림**(새 칸을 열지 않음 — 원래 칸 소속). 비유: 시험 종료 + 추가 제출 1분.

## 내가 헷갈렸던 점 (모의고사·복습)

- (D33 저녁 모의 Q13) 호핑 윈도우(size 5분, advance 1분) → 레코드 1건이 창 5개에 들어감(size÷advance). 1개는 텀블링.
- (D34 저녁 Q15) KStream(6)–KTable(4) 조인 → 시작 시 **TopologyException(not co-partitioned)**. 같은 키가 hash%6, hash%4로 다른 번호에 가서 태스크가 로컬 조인을 못 함. 해결: `repartition(numberOfPartitions(4))` 또는 GlobalKTable. 자동 repartition은 selectKey/map/groupBy 뒤에만. 변형 V8 ✅
- (D34 저녁 Q16·V9) suppress(untilWindowCloses) 출력: 닫힘 = 창 끝 + grace. 늦은 레코드는 **도착 순간의 stream time**으로 판정 — Q16(10:07 뒤 10:04 → 닫힌 뒤라 drop, count 2), V9(09:11 뒤 09:08 → 닫힘 09:12 전이라 받아 줌, count 3)을 반대로 답함. 질문: 윈도우로 뭘 하나 → 끝없는 스트림 집계에 "기간"을 붙임(SQL WHERE dt + GROUP BY 시간대). 윈도우 5종·suppress 두 모드·emitStrategy 설명
- (D38 저녁 모의 Q16·Q22) TopologyTestDriver는 레코드마다 처리·커밋 → count 출력이 갱신마다 한 줄([a=1,b=1,a=2]). 상태 직접 조회는 driver.getKeyValueStore("counts")(윈도 getWindowStore).
- (D38 저녁 복습 Q35·V11·R2) application.id 그대로 = group.id 하나, 앞에 붙임 = 내부 토픽(<app.id>-<store>-changelog, -repartition). client.id·transactional.id는 뒤에 UUID·스레드가 붙는 파생('exactly/as-is' 보기는 함정). R2 Select two에서 group.id만 고름 🔺.
- (D38 저녁 Q34 질문) mapValues = 값만 변환(키 유지) → repartition 없음. map/selectKey/flatMap은 키 변경 가능 → 다음 groupByKey에서 repartition. …Values 짝(flatMapValues, processValues).
