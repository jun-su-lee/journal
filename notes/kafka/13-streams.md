---
title: "14장 Kafka Streams — 토폴로지 · KStream/KTable/GlobalKTable · 상태 없는 변환"
chapter: 14
days: [D21]
updated: 2026-12-07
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

## 내가 헷갈렸던 점

- **map vs mapValues** (D21 아침 ❌): 키를 그대로 돌려주는 `map()`도 Streams는 "키가 바뀌었을 수 있음"으로 보고 뒤의 `groupByKey()`에서 리파티션한다. 값만 바꿀 땐 `mapValues()`. 요령: **Values가 붙으면 키는 안전**.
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
5. 4.x: `exactly_once_v2`만 남음, `branch()` 대신 `split()`, Streams 전용 리밸런스 프로토콜(`group.protocol=streams`) 추가.

## 출처

- [Apache Kafka 4.3 — Kafka Streams Configs](https://kafka.apache.org/43/configuration/kafka-streams-configs/)
- [Apache Kafka — Configuring a Streams Application](https://kafka.apache.org/43/streams/developer-guide/config-streams/)
- [Apache Kafka — Streams DSL (Developer Guide)](https://kafka.apache.org/documentation/streams/developer-guide/dsl-api.html)

