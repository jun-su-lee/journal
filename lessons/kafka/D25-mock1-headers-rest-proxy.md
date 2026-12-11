# D25 · 모의고사 1회 준비 — 시험 전략 + Headers + REST Proxy

!!! abstract "오늘 목표"
    1. CCDAK 문제를 **어떤 순서로 읽고 어떻게 보기를 지울지** 안다.
    2. 옛 문제 은행이 틀리게 말하는 **4.x 변경점**을 표 한 장으로 구분한다.
    3. 아직 안 다룬 두 칸 — **Record Headers**, **Confluent REST Proxy** — 를 한 줄로 설명할 수 있다.

**지난 진도와의 연결**: D24에서 ksqlDB까지 마치고 범위 점검표를 봤어요. 오늘부터는 **모의고사**예요. 이 페이지는 짧게 읽고(10분), 나머지는 대화에서 **모의고사 20문항**을 풀어요.

## 큰 그림

```mermaid
flowchart LR
  A["문제 읽기<br/>(마지막 문장 먼저)"] --> B["키워드 표시<br/>ordering? loss? duplicate? latency?"]
  B --> C["보기 지우기<br/>극단·옛 기본값·범위 착각"]
  C --> D{"2개 남음?"}
  D -- 예 --> E["'보장(semantics)을 지키는 쪽' 선택"]
  D -- 아니오 --> F["표시하고 넘어가기<br/>(나중에 복귀)"]
```

- 시험: **90분, 약 55~60문항**, 영어, 객관식(단일·복수) + 매칭·순서 배열.
- 문항당 약 **1분 30초**. 한 문제에 3분 넘게 쓰면 표시하고 넘어간다.

---

## 1. 시험 풀이 전략 — "보장을 지키는 보기"를 고른다

**한 줄 정의**: CCDAK 문제는 대부분 "**순서 / 유실 / 중복 / 지연** 중 무엇을 지키려 하나?"를 묻는다.

**비유**: 택배 문제. "순서대로 도착해야 해요"(ordering), "잃어버리면 안 돼요"(no loss), "두 번 오면 안 돼요"(no duplicate), "빨리 와야 해요"(latency). 질문이 어느 걱정인지 먼저 찾으면 보기 절반이 지워져요.

| 문제 속 키워드 | 떠올릴 것 |
|---|---|
| "same customer in order", "per key ordering" | **같은 키 → 같은 파티션**, 순서는 파티션 안에서만 |
| "no data loss", "durable" | `acks=all` + `min.insync.replicas≥2` + RF 3, unclean 선출 off |
| "duplicates after retry" | 멱등 프로듀서(4.x 기본 켜짐), 여러 파티션·오프셋까지면 **트랜잭션** |
| "side effect in DB, crash" | 처리 **후** 커밋(at-least-once) → DB 쪽 멱등 처리 |
| "consumer is slow / kicked out" | `max.poll.interval.ms`, `max.poll.records`, 처리 시간 |
| "schema change breaks consumers" | 호환성 모드 + **업그레이드 순서** |

**보기 지우기 3규칙**

1. **극단 보기**: `acks=0`, `retries=0`, "random key", "disable replication" — 편해지지만 보장을 버리므로 거의 오답.
2. **범위 착각**: "topic 전체 순서 보장", "Kafka가 DB 쓰기 성공을 안다" — 카프카는 **파티션 단위 순서**, **오프셋만** 안다.
3. **옛 기본값**: 아래 표의 왼쪽 값을 정답처럼 내세우는 보기.

### 옛 문제 은행 vs Kafka 4.x

| 항목 | 옛 문제 은행(2.x 시절) | 지금(4.x) |
|---|---|---|
| 메타데이터 | ZooKeeper | **KRaft만** (ZooKeeper 모드 제거, 4.0) |
| CLI 연결 | `--zookeeper` | **`--bootstrap-server`** |
| `acks` 기본값 | 1 | **all** (3.0~) |
| `enable.idempotence` 기본값 | false | **true** (3.0~) |
| `session.timeout.ms` 기본값 | 10 s | **45 s** (3.0~) |
| 기본 파티셔너 | `DefaultPartitioner` 클래스 | **`partitioner.class=null` → 내장 sticky** (3.3~) |
| Streams EOS | `exactly_once` | **`exactly_once_v2`** (옛 값은 4.0에서 제거) |
| 컨슈머 그룹 프로토콜 | classic만 | classic + **KIP-848 `group.protocol=consumer`** (4.0 GA, 기본은 아직 classic) |
| 미러링 | MirrorMaker 1 | **MirrorMaker 2** (MM1 4.0에서 제거) |

!!! warning "시험 함정"
    실제 시험은 버전별 세부 기본값보다 **개념**을 더 묻지만, 보기에 옛 기본값이 섞여 나올 수 있어요. "since 3.0"이라는 표현이 보이면 위 표를 떠올리세요.

!!! tip "실무 연결"
    MSK 버전을 올릴 때 클라이언트 라이브러리 버전도 같이 오르면 `acks`·멱등성 기본값이 바뀌어요. Debezium 커넥터가 쓰는 프로듀서 설정이 "명시"인지 "기본값 의존"인지 확인하는 습관이 이 표에서 나와요.

---

## 2. Record Headers — 값(value)을 건드리지 않고 붙이는 꼬리표

**한 줄 정의**: 레코드마다 붙는 **(String 키, byte[] 값) 목록**. 0.11(KIP-82)부터. 본문(value)을 바꾸지 않고 메타데이터를 싣는다.

**비유**: 택배 상자 위 **송장 스티커**. 내용물(value)을 열지 않아도 "어디서 왔는지, 추적번호"를 읽을 수 있어요.

```mermaid
flowchart LR
  subgraph R["Record"]
    K["key"]
    V["value (본문)"]
    TS["timestamp"]
    H["headers<br/>trace-id=ab12<br/>source=debezium<br/>trace-id=cd34 (같은 키 여러 번 가능)"]
  end
```

| 특징 | 내용 |
|---|---|
| 형태 | `Header` = (`String key`, `byte[] value`) — 값 직렬화는 **직접** 해야 함 |
| 같은 키 여러 개 | **허용** (리스트). 마지막 것은 `lastHeader(key)` |
| 쓰는 곳 | 추적 ID(tracing), 출처·버전 표시, 라우팅 힌트, 암호화 메타데이터 |
| 파티셔닝·컴팩션 | 헤더는 **파티션 결정에 쓰이지 않음**(키만), 컴팩션도 키 기준 |
| Connect | `InsertHeader`, `DropHeaders`, `HeaderFrom` SMT, `header.converter` |
| Streams | Processor API에서 `record.headers()`로 읽고 쓰기 |

```java
ProducerRecord<String, String> rec = new ProducerRecord<>("orders", "o-1", "{...}");
rec.headers().add("trace-id", "ab12".getBytes(StandardCharsets.UTF_8));
producer.send(rec);

// 컨슈머 쪽
for (ConsumerRecord<String, String> r : records) {
    Header h = r.headers().lastHeader("trace-id");   // 없으면 null
}
```

!!! warning "시험 함정"
    - "헤더로 파티션을 고른다" ❌ — 기본 파티셔너는 **키**만 본다(헤더를 보려면 커스텀 파티셔너).
    - "헤더 값은 String" ❌ — **byte[]**. 키만 String.
    - "같은 헤더 키는 하나만" ❌ — 여러 개 가능.

!!! tip "실무 연결"
    Debezium은 `__debezium.*` 같은 헤더나 SMT로 메타데이터를 헤더에 옮길 수 있어요. Iceberg sink에서 "어느 커넥터에서 왔는지"를 본문 스키마를 바꾸지 않고 전달할 때 헤더가 편해요.

---

## 3. Confluent REST Proxy — HTTP로 카프카 쓰기

**한 줄 정의**: 카프카 클라이언트 라이브러리를 못 쓰는 곳(다른 언어, 방화벽 밖, 웹훅)에서 **HTTP(REST)로 produce·consume·관리**하게 해 주는 Confluent 서버.

**비유**: **은행 창구**. 금고(브로커)에 직접 못 들어가는 손님은 창구 직원(REST Proxy)에게 요청서를 낸다. 직원이 대신 넣고 꺼내 준다.

```mermaid
sequenceDiagram
  participant App as HTTP 클라이언트
  participant RP as REST Proxy 인스턴스 A
  participant K as Kafka
  App->>RP: POST /consumers/g1 (인스턴스 생성)
  RP-->>App: instance_id, base_uri (A를 가리킴)
  App->>RP: POST .../instances/c1/subscription {topics}
  App->>RP: GET .../instances/c1/records
  RP->>K: poll()
  RP-->>App: 레코드 묶음
  App->>RP: POST .../instances/c1/offsets (커밋)
  App->>RP: DELETE .../instances/c1 (정리)
```

| | API v2 | API v3 |
|---|---|---|
| 성격 | 옛 API, produce + **consume(컨슈머 인스턴스)** | 관리(admin) 중심 + produce, `/v3/clusters/{cluster_id}/...` |
| Content-Type | `application/vnd.kafka.{binary\|json\|avro\|protobuf\|jsonschema}.v2+json` | `application/json` |
| Produce 경로 | `POST /topics/{topic}` | `POST /v3/clusters/{id}/topics/{topic}/records` |
| Consume | 컨슈머 인스턴스 생성 → subscribe → `GET records` → 커밋 → 삭제 | 컨슈머 엔드포인트 없음 → v2 사용 |

**embedded format**(본문 형식): binary(base64), json, avro, protobuf, jsonschema. avro/protobuf/jsonschema는 **Schema Registry**와 함께 쓴다.

!!! warning "시험 함정"
    - REST Proxy의 컨슈머는 **상태가 있다**: 인스턴스를 만든 **바로 그 REST Proxy 서버**로 이후 요청을 보내야 한다(로드밸런서가 다른 서버로 보내면 실패).
    - 쓰지 않는 컨슈머 인스턴스는 일정 시간(`consumer.instance.timeout.ms`) 지나면 정리된다 → 다 쓰면 **DELETE**로 직접 지우는 게 정석.
    - binary 형식은 값을 **base64**로 보낸다.

!!! tip "실무 연결"
    MSK에는 REST Proxy가 내장돼 있지 않아요(직접 띄우거나 API Gateway + Lambda 등). 외부 파트너가 웹훅으로 이벤트를 넣어야 할 때 후보가 됩니다.

---

## 모의고사 1회 오답 다시 보기 (D25 저녁)

1회 결과 **15/20**. 틀린 5개는 아래 네 묶음이에요.

### 윈도우 grace — "언제 칸이 닫히나"

하고 싶은 일은 **"5분마다 주문 수 세기"**. 늦게 도착한 주문을 언제까지 받아 줄지가 grace예요.

```mermaid
flowchart LR
  A["칸 10:00~10:05"] --> B["10:05 칸 끝"] --> C["+ grace 1분<br/>10:06 닫힘"]
  C --> D{"도착 시점의<br/>stream time"}
  D -- "10:06 전" --> E["칸에 더함"]
  D -- "10:06 이후" --> F["버림(late)"]
```

| 용어 | 뜻 |
|---|---|
| event time | 주문이 실제 일어난 시각(레코드 타임스탬프) |
| stream time | 지금까지 본 레코드 중 **가장 큰** event time (벽시계 아님) |
| 닫힘 시각 | 칸 끝 + grace |

비유: 시험 종료 10:05 + 추가 제출 1분 → 10:06 지나 온 답안지는 안 받음. 늦은 레코드는 **새 칸을 열지 않아요** — 원래 칸 소속이라 갈 곳이 없어요.

### 프로듀서 기본값 — 멱등은 이미 켜져 있다

| 버전 | enable.idempotence | acks | 재시도 중복 |
|---|---|---|---|
| 3.0 이전 | false | 1 | 가능(순서 보장하려면 in-flight=1) |
| **3.0+ / 4.x** | **true** | **all** | **없음**, in-flight ≤ 5까지 순서도 안전 |

### ISR — 개수가 아니라 시간

`replica.lag.time.max.ms`(기본 **30 s**) 동안 리더 로그 끝까지 못 따라오면 ISR에서 빠져요. 트래픽 폭주로 몇만 개 뒤처져도 30초 안에 따라잡으면 그대로 ISR.

### REST Proxy — 번호표 받은 창구로

- 컨슈머 인스턴스는 **만든 프록시 노드 메모리**에만 있음 → 응답의 `base_uri`로 계속 호출(또는 LB sticky 세션). 다른 노드로 가면 404.
- Content-Type 공식: `application/vnd.kafka.{binary|json|avro|protobuf|jsonschema}.v2+json`
- 라이선스: Confluent Community License(자체 설치·사용 무료, 경쟁 SaaS 금지). Apache Kafka 본체엔 없음.

### pull vs push (ksqlDB)

pull = `SELECT ... WHERE key=...;` 지금 값 한 번 받고 끝 / push = `... EMIT CHANGES;` 계속 흘러옴.

## 한눈에 요약

1. 문제는 **순서/유실/중복/지연** 중 무엇을 지키는지 먼저 찾고, 그 보장을 지키는 보기를 고른다.
2. 극단 보기(`acks=0`, retries 0), 범위 착각(토픽 전체 순서), 옛 기본값 보기는 지운다.
3. 4.x: KRaft만, `acks=all`·멱등 기본, `session.timeout.ms` 45 s, `exactly_once_v2`, MM2.
4. Headers = (String, byte[]) 꼬리표, 같은 키 여러 개 가능, 파티셔닝엔 안 쓰임.
5. REST Proxy = HTTP 창구. v2 컨슈머 인스턴스는 **만든 서버에 붙어 있다**, 다 쓰면 DELETE.

## 출처

- [Confluent — REST Proxy API Reference (v2/v3)](https://docs.confluent.io/platform/current/kafka-rest/api.html)
- [Apache Kafka — Producer configs / Upgrade notes (4.0)](https://kafka.apache.org/documentation/#upgrade)
- [KIP-82 — Add Record Headers](https://cwiki.apache.org/confluence/display/KAFKA/KIP-82+-+Add+Record+Headers)
- [Confluent Certification (시험 형식)](https://confluent.io/certification)
- 출제 경향 참고: [Tech Exam Lexicon — CCDAK sample questions](https://techexamlexicon-com.pages.dev/confluent/ccdak/sample-questions/)

문제는 대화에서 풀어요.
