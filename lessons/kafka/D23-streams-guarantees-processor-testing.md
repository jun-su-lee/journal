# D23 · Kafka Streams 3부: 처리 보장 · Processor API 맛보기 · TopologyTestDriver

!!! abstract "오늘 목표"
    1. `processing.guarantee`의 두 값(`at_least_once` / `exactly_once_v2`)이 **무엇을 보장하고 무엇을 보장하지 않는지** 말할 수 있다.
    2. Processor API의 뼈대(`process(Record)`, `context.forward()`, 펑추에이터 2종)를 그림으로 설명한다.
    3. **브로커 없이** 토폴로지를 테스트하는 `TopologyTestDriver`의 입력→출력 흐름을 안다.

**지난 진도와의 연결**: 어제(D22)는 조인·윈도우·상태 저장소로 "무엇을 계산하나"를 봤어요. 오늘은 그 계산이 **장애에도 정확한지(처리 보장)**, DSL로 안 되는 걸 **직접 짜는 법(Processor API)**, 그리고 **어떻게 테스트하나**를 봐요. 오늘은 밀린 복습이 많아서 개념을 3개로 줄였어요.

## 큰 그림

```mermaid
flowchart LR
  subgraph APP["Streams 앱 (application.id)"]
    DSL["DSL<br/>filter·join·count"] --> PAPI["Processor API<br/>process()·forward()·punctuate"]
  end
  IN[("입력 토픽")] --> APP --> OUT[("출력 토픽")]
  APP <--> SS[("상태 저장소 + changelog")]
  G{{"processing.guarantee<br/>at_least_once / exactly_once_v2"}} -.-> APP
  T["TopologyTestDriver<br/>(브로커 없음, 테스트용)"] -. "같은 Topology 객체를 실행" .-> APP
```

- DSL은 결국 **Processor 노드들의 그래프(Topology)** 로 바뀐다. Processor API는 그 노드를 직접 쓰는 것.
- 처리 보장은 그 그래프 전체(읽기→상태→쓰기→오프셋)를 **한 덩어리로 묶을지** 정하는 설정.
- 테스트 드라이버는 그 Topology를 **카프카 없이** 메모리에서 돌린다.

---

## 1. 처리 보장 — `processing.guarantee`

**한 줄 정의**: 장애가 나서 태스크가 다시 실행될 때 **결과가 중복될 수 있는지(at-least-once)**, **정확히 한 번 반영되는지(exactly-once)** 를 정하는 Streams 설정.

**비유**: 은행 이체 기록.

- **at_least_once**: 송금은 했는데 "처리 완료" 도장(오프셋 커밋)을 찍기 전에 쓰러지면, 다시 와서 **한 번 더 송금**할 수 있다. 빠지지는 않지만 **겹칠 수 있다**.
- **exactly_once_v2**: 송금 + 장부 기록 + 도장을 **하나의 봉투(트랜잭션)** 에 넣고 한 번에 제출. 봉투가 안 들어가면 셋 다 없던 일.

### 동작 원리

```mermaid
sequenceDiagram
  participant T as Streams 태스크
  participant TC as 트랜잭션 코디네이터
  participant OUT as 출력·changelog 토픽
  participant OFF as __consumer_offsets
  T->>TC: beginTransaction (스레드당 프로듀서 1개, v2)
  T->>OUT: 결과 레코드 + 상태 변경(changelog) 쓰기
  T->>OFF: sendOffsetsToTransaction (입력 오프셋)
  T->>TC: commitTransaction (commit.interval.ms마다)
  TC-->>OUT: 커밋 마커 → read_committed 소비자에게 보임
```

D14에서 배운 **read-process-write 트랜잭션**을 Streams가 알아서 해 주는 것이에요. 우리가 `beginTransaction()`을 직접 부르지 않아요.

### 설정·기본값

| 설정 | 기본값 | 메모 |
|---|---|---|
| `processing.guarantee` | **`at_least_once`** | `exactly_once_v2`로 바꾸면 EOS. (`exactly_once`, `exactly_once_beta`는 **4.0에서 제거**) |
| `commit.interval.ms` | **30000** (at_least_once) | **EOS를 켜면 기본 100** — 트랜잭션을 자주 커밋해야 하류 지연이 작아서 |
| 내부 프로듀서 `enable.idempotence` | (EOS에서 자동) | 직접 켤 필요 없음 |
| 내부 컨슈머 `isolation.level` | (EOS에서 `read_committed` 자동) | 입력 토픽도 커밋된 것만 읽음 |
| `replication.factor` (내부 토픽) | -1 (브로커 기본) | 운영에선 3 + 브로커 `min.insync.replicas=2` 권장 |

### 무엇을 보장하지 **않나**

| 보장함 ✅ | 보장 안 함 ❌ |
|---|---|
| 카프카 입력 → 상태 저장소 → 카프카 출력 사이의 정확히 한 번 | `process()` 안에서 부른 **외부 DB·HTTP 호출**(재시도 시 또 불림) |
| 출력 토픽을 `read_committed`로 읽는 소비자 기준 | `read_uncommitted` 소비자(중단된 트랜잭션 데이터도 봄) |
| 장애 후 상태 복원도 커밋된 changelog 기준 | 다른 클러스터로 쓰는 경우(같은 클러스터 안에서만) |

!!! warning "시험 함정"
    - EOS 값의 이름은 **`exactly_once_v2`**. `exactly_once`(v1)는 4.0에서 없어졌다.
    - EOS를 켜면 `commit.interval.ms` 기본이 **30000 → 100**으로 바뀐다. "EOS 켰더니 지연이 줄었다/처리량이 줄었다"의 원인.
    - Connect의 `exactly.once.source.support`(KIP-618)와 **다른 설정**이다. Streams는 `processing.guarantee`.
    - 외부 시스템 부작용은 EOS 범위 밖 → 멱등하게 짜야 한다.

!!! tip "실무 연결"
    Debezium CDC 토픽을 Streams로 가공해서 Iceberg sink로 보낼 때, Streams를 `exactly_once_v2`로 두고 **sink 커넥터 소비자를 `read_committed`** 로 두지 않으면 중단된 트랜잭션 레코드까지 적재될 수 있다. MSK는 트랜잭션을 지원하므로 그대로 쓸 수 있다.

---

## 2. Processor API 맛보기

**한 줄 정의**: DSL 대신 **노드(Processor)를 직접 구현**해서 레코드 하나하나, 상태 저장소, **시간 기반 작업(펑추에이션)** 을 마음대로 다루는 저수준 API.

**비유**: DSL은 **레고 세트**(정해진 블록: filter, join, count), Processor API는 **조각칼**(원하는 모양을 직접 깎음).

### 뼈대

```java
class DedupProcessor implements Processor<String, Order, String, Order> {
  private ProcessorContext<String, Order> ctx;
  private KeyValueStore<String, Long> seen;

  @Override public void init(ProcessorContext<String, Order> ctx) {
    this.ctx = ctx;
    this.seen = ctx.getStateStore("seen-store");
    // 1분마다(스트림 시간 기준) 오래된 키 정리
    ctx.schedule(Duration.ofMinutes(1), PunctuationType.STREAM_TIME, ts -> cleanup(ts));
  }

  @Override public void process(Record<String, Order> r) {
    if (seen.get(r.key()) == null) {
      seen.put(r.key(), r.timestamp());
      ctx.forward(r);              // 다음 노드로 보냄
    }                              // forward 안 하면 = 버림
  }
}
```

```mermaid
flowchart LR
  S["Source 노드<br/>addSource('orders')"] --> P["Processor 노드<br/>DedupProcessor"]
  P --> K["Sink 노드<br/>addSink('orders-dedup')"]
  P <--> ST[("seen-store")]
```

### 핵심 요소 표

| 요소 | 역할 |
|---|---|
| `init(context)` | 시작 시 1번: 상태 저장소 꺼내기, 펑추에이터 등록 |
| `process(Record)` | 레코드마다 호출 |
| `context.forward(record)` | 하류 노드로 내보내기 (0번·1번·여러 번 모두 가능) |
| `context.schedule(interval, type, punctuator)` | 주기 작업 등록 |
| `PunctuationType.STREAM_TIME` | **레코드 타임스탬프**가 흐를 때만 진행. 데이터가 안 오면 **안 불림** |
| `PunctuationType.WALL_CLOCK_TIME` | **실제 시계** 기준. 데이터가 없어도 불림 |
| DSL에서 섞기 | `stream.process(...)`, `stream.processValues(...)` (키를 안 바꾸면 processValues → 리파티션 표시 안 됨) |

!!! warning "시험 함정"
    - 데이터가 끊긴 동안에도 돌아야 하는 작업(타임아웃 알림 등)은 **WALL_CLOCK_TIME**. STREAM_TIME은 새 레코드가 와야 시간이 흐른다.
    - **4.0에서 `transform()`, `transformValues()`, `flatTransform()` 등 transformer 계열은 제거**됐다(KIP-820 대체) → `process()` / `processValues()`를 쓴다. 옛 문제집에 transform이 나오면 "예전 방식"으로 이해.
    - `process()`에서 `forward()`를 안 부르면 그 레코드는 하류로 **안 간다**(필터처럼 동작).

!!! tip "실무 연결"
    CDC 이벤트 중복 제거, "30분 동안 결제 이벤트가 안 오면 알림" 같은 로직은 DSL로 어렵다 → Processor + 상태 저장소 + WALL_CLOCK 펑추에이터가 정석.

---

## 3. TopologyTestDriver — 브로커 없이 테스트

**한 줄 정의**: `kafka-streams-test-utils` 라이브러리의 클래스로, **카프카 클러스터 없이** Topology에 레코드를 넣고 출력과 상태 저장소를 검사하는 **단위 테스트 도구**.

**비유**: 실제 도로(카프카 클러스터)에 나가지 않고 **운전 시뮬레이터**에서 같은 차(Topology)를 몰아 보는 것.

### 테스트 흐름

```mermaid
sequenceDiagram
  participant Test as JUnit 테스트
  participant D as TopologyTestDriver
  participant In as TestInputTopic
  participant Out as TestOutputTopic
  Test->>D: new TopologyTestDriver(topology, props)
  Test->>In: driver.createInputTopic("orders", 직렬화기…)
  Test->>Out: driver.createOutputTopic("orders-dedup", 역직렬화기…)
  Test->>In: pipeInput("k1", order)
  Note over D: 레코드 1건을 즉시·동기로<br/>토폴로지 끝까지 처리
  Test->>Out: readKeyValue() / readValuesToList() / isEmpty()
  Test->>D: getKeyValueStore("seen-store") 로 상태 확인
  Test->>D: close()  (꼭! 상태 디렉터리 정리)
```

```java
TopologyTestDriver driver = new TopologyTestDriver(builder.build(), props);
TestInputTopic<String, String> in =
    driver.createInputTopic("in", new StringSerializer(), new StringSerializer());
TestOutputTopic<String, Long> out =
    driver.createOutputTopic("out", new StringDeserializer(), new LongDeserializer());

in.pipeInput("a", "x");
in.pipeInput("a", "y");
assertEquals(new KeyValue<>("a", 2L), out.readKeyValue()); // 최신 결과 확인
driver.close();
```

### 도구 비교

| 도구 | 범위 | 브로커 필요? | 언제 |
|---|---|---|---|
| `TopologyTestDriver` | **토폴로지 전체**(DSL·Processor API) | ❌ | 대부분의 Streams 단위 테스트 |
| `MockProcessorContext` | **Processor 하나** | ❌ | 커스텀 Processor만 따로 검사 (`forwarded()`로 내보낸 레코드 확인, 펑추에이터는 직접 호출) |
| 임베디드/Testcontainers 카프카 | 앱 전체 + 실제 브로커 | ✅ | 통합 테스트(리밸런스·EOS 동작 등) |

### 시간 다루기

| 메서드 | 효과 |
|---|---|
| `pipeInput(key, value, timestamp)` | 레코드 타임스탬프 지정 → **스트림 시간** 진행 → STREAM_TIME 펑추에이터·윈도우 닫힘 |
| `driver.advanceWallClockTime(Duration)` | 가짜 **벽시계** 진행 → WALL_CLOCK_TIME 펑추에이터 실행 |

!!! warning "시험 함정"
    - 필요한 의존성은 **`kafka-streams-test-utils`** (test 스코프). 브로커·ZooKeeper·KRaft 컨트롤러 모두 필요 없다.
    - 출력 확인은 **`TestOutputTopic`** 에서 `readKeyValue()`, `readValue()`, `readValuesToList()`, `readKeyValuesToMap()`, `isEmpty()`. (옛 `OutputVerifier`·`ConsumerRecordFactory`는 제거된 구 API)
    - WALL_CLOCK 펑추에이터는 **`advanceWallClockTime()` 을 불러야** 실행된다. 레코드를 넣는다고 실행되지 않는다.
    - 끝나면 **`driver.close()`** — 안 하면 상태 저장소 파일이 남아 다음 테스트가 꼬인다.
    - 드라이버는 레코드를 **한 건씩 동기**로 처리 → 같은 키 집계라면 갱신마다 출력이 나온다(캐시로 합쳐지길 기대하면 안 됨).

!!! tip "실무 연결"
    CI에서 MSK에 붙지 않고도 Streams 로직(중복 제거, 조인 결과)을 밀리초 단위로 검증할 수 있다. 진짜 MSK와의 IAM 인증·리밸런스 확인만 Testcontainers 통합 테스트로 나눈다.

---

## 한눈에 요약

1. `processing.guarantee` 기본 **`at_least_once`**, EOS는 **`exactly_once_v2`**(v1·beta는 4.0 제거). EOS면 `commit.interval.ms` 기본 **100**.
2. Streams EOS = 카프카→상태→카프카 범위만. 외부 호출은 보장 밖, 출력 소비자는 `read_committed`.
3. Processor API: `init`에서 저장소·펑추에이터, `process(Record)`에서 `context.forward()`. STREAM_TIME은 레코드가 와야, WALL_CLOCK_TIME은 실제 시간으로.
4. 4.0에서 `transform()` 계열 제거 → `process()` / `processValues()`.
5. `TopologyTestDriver`(kafka-streams-test-utils): 브로커 없이 `createInputTopic → pipeInput → createOutputTopic → readKeyValue`, 벽시계는 `advanceWallClockTime`, 끝나면 `close()`.

## 출처

- [Apache Kafka — Testing a Streams Application](https://kafka.apache.org/43/streams/developer-guide/testing/)
- [Apache Kafka — TopologyTestDriver Javadoc](https://kafka.apache.org/44/javadoc/org/apache/kafka/streams/TopologyTestDriver.html)
- [Apache Kafka — Configuring a Streams Application](https://kafka.apache.org/documentation/streams/developer-guide/config-streams.html)
- [KIP-820: Extend KStream process with new Processor API](https://cwiki.apache.org/confluence/display/KAFKA/KIP-820%3A+Extend+KStream+process+with+new+Processor+API)
- [KAFKA-16339: Remove deprecated transformer methods (4.0)](https://issues.apache.org/jira/browse/KAFKA-16339)

문제는 대화에서 풀어요.
