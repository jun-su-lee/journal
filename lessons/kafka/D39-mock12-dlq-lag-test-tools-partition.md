# D39 · 모의고사 12회 — 오답 재정리: DLQ 헤더 · lag 지표 · 테스트 도구 · 파티션 결정 · 내부 이름

!!! abstract "오늘 목표"
    1. 모의 11회에서 놓친 **Connect DLQ 맥락 헤더**와 **컨슈머 lag 지표**를 "증상 → 설정·지표 이름"으로 꺼낸다.
    2. **MockConsumer · TopologyTestDriver** 준비 순서와 출력 모양을 그림으로 기억한다.
    3. 복습에서 계속 흔들린 **명시 파티션 우선 · 소켓 버퍼 기본값 · application.id 파생 이름 · latest 리셋 유실**을 한 장씩 정리한다.

**지난 진도와의 연결**: 모의 11회 13/20(65%). 시나리오는 거의 다 맞혔고, **이름을 직접 쓰는 문제 4개를 모두 비웠어요.** 오늘은 난이도를 한 단계 낮춰 이름을 그림에 묶어 둬요. 10~12분.

## 큰 그림

```mermaid
flowchart TB
  M["모의 11회 오답·흔들린 곳"] --> A["Connect<br/>DLQ에 '왜 실패?' 붙이기"]
  M --> B["관측<br/>컨슈머가 얼마나 밀렸나"]
  M --> C["테스트<br/>MockConsumer · TTD"]
  M --> D["프로듀서<br/>파티션 결정 · 소켓 버퍼"]
  M --> E["컨슈머 커밋·리셋<br/>유실 vs 중복"]
  M --> F["Streams<br/>application.id에서 나오는 이름"]
```

---

## 1. Connect DLQ — 레코드만 가면 "왜"를 모른다

**한 줄 정의**: `errors.tolerance=all` + DLQ 토픽만 켜면 나쁜 레코드는 옮겨지지만, **실패 이유는 헤더로 따로 켜야** 붙어요.

**비유**: 반송 우편함(DLQ)에 편지만 넣으면 왜 반송됐는지 몰라요. "수취인 불명" 스티커(헤더)를 붙이는 스위치가 따로 있어요.

```
싱크 태스크 ── 변환·컨버터 실패 ──▶ errors.tolerance=all ?
                                      ├─ 아니오(none, 기본) → 태스크 FAILED
                                      └─ 예 → errors.deadletterqueue.topic.name 토픽으로
                                               + context.headers.enable=true 면
                                                 __connect.errors.topic / partition / offset
                                                 __connect.errors.exception.class.name ... 헤더
```

| 설정 | 기본값 | 역할 |
|---|---|---|
| `errors.tolerance` | `none` | `all`이면 나쁜 레코드를 건너뛰고 계속 |
| `errors.deadletterqueue.topic.name` | `""`(끔) | 싱크 커넥터 전용 DLQ 토픽 |
| `errors.deadletterqueue.context.headers.enable` | `false` | 실패 원인·원래 위치를 **헤더**로 |
| `errors.log.enable` / `errors.log.include.messages` | `false` / `false` | 워커 **로그**에 남기기(토픽 아님) |

!!! warning "시험 함정"
    - "DLQ 레코드에 원인이 없다" → `errors.log.*`가 아니라 **`errors.deadletterqueue.context.headers.enable=true`**.
    - DLQ는 **싱크** 커넥터만 지원해요. 소스 커넥터 실패는 DLQ로 못 보내요.

!!! tip "실무 연결"
    Iceberg 싱크에서 스키마가 안 맞는 레코드를 DLQ로 돌릴 때 헤더를 켜 두면 원래 토픽·오프셋으로 바로 찾아가 재처리할 수 있어요.

## 2. 컨슈머가 얼마나 밀렸나 — `records-lag-max`

**한 줄 정의**: 컨슈머 클라이언트의 `consumer-fetch-manager-metrics` 그룹에 있는 **할당 파티션 중 가장 큰 lag(레코드 수)**.

| 무엇을 보나 | 지표 / 도구 | 어디서 |
|---|---|---|
| 가장 밀린 파티션의 lag | **`records-lag-max`** | 컨슈머 클라이언트 JMX |
| 파티션별 lag | `records-lag` (topic·partition 태그) | 컨슈머 클라이언트 JMX |
| 읽는 속도 | `records-consumed-rate` | 컨슈머 클라이언트 JMX |
| 그룹 전체 lag 표 | `kafka-consumer-groups.sh --describe` | CLI (커밋 오프셋 기준) |

```
LEO(로그 끝) ──────────────────────────▶ 1000
컨슈머 위치 ──────────────────▶ 940
                               └─ lag 60 → records-lag (이 파티션)
여러 파티션 중 최댓값 = records-lag-max
```

!!! warning "시험 함정"
    `records-consumed-rate`(속도)나 `fetch-latency-avg`(지연 시간)는 lag가 아니에요. **lag = 레코드 개수**, 이름에 `lag`가 들어가요.

## 3. 테스트 도구 — MockConsumer 준비 2단계, TTD 출력은 레코드마다

**MockConsumer**: 브로커가 없으니 "어느 파티션을 가졌는지"와 "어디서부터 읽을지"를 직접 알려 줘야 `poll()`이 레코드를 돌려줘요.

```java
MockConsumer<String,String> c = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
TopicPartition tp = new TopicPartition("orders", 0);
c.assign(List.of(tp));                         // ① 파티션 할당
c.updateBeginningOffsets(Map.of(tp, 0L));      // ② 시작 오프셋 (커밋 오프셋이 없으니)
c.addRecord(new ConsumerRecord<>("orders", 0, 0L, "k", "v"));
c.poll(Duration.ofMillis(10));                 // → 1건
```

| 도구 | 준비 | 확인 |
|---|---|---|
| `MockProducer` | `new MockProducer<>(true, ser, ser)` (autoComplete) | `history()` |
| `MockConsumer` | `assign` + `updateBeginningOffsets` + `addRecord` | `poll()` 결과 |
| `TopologyTestDriver` | `createInputTopic` / `createOutputTopic` | `readKeyValuesToList()`, `getKeyValueStore("이름")` |

**TopologyTestDriver 출력 모양**: TTD는 입력 1건을 넣을 때마다 끝까지 처리하고 커밋하는 것처럼 동작해서, `count()` 같은 집계도 **입력마다 갱신 결과가 하나씩** 나와요.

```
pipeInput: a, b, a
count 상태:  a=1   b=1   a=2
출력 토픽:  [a=1, b=1, a=2]      ← 마지막 값만 나오지 않음
상태 저장소: driver.getKeyValueStore("counts").get("a") → 2
```

!!! warning "시험 함정"
    - TTD는 `close()`를 기다리지 않아요. `pipeInput` 직후 바로 읽을 수 있어요.
    - 저장소는 `readOutput`이 아니라 **`getKeyValueStore`**(윈도우면 `getWindowStore`).

## 4. 프로듀서 — 파티션은 누가 정하나, 소켓 버퍼 기본값

```
send(ProducerRecord)
  ├─ partition 필드가 있다?  ─ 예 → 그 파티션 (파티셔너는 아예 호출 안 됨)
  └─ 아니오 → partitioner.class 가 있다? ─ 예 → 커스텀 파티셔너
                                          └─ 아니오(기본) → 키 있음: murmur2(키) % N
                                                            키 없음: sticky(배치 단위로 한 파티션)
```

| 설정 | 프로듀서 기본값 | 컨슈머 기본값 | 의미 |
|---|---|---|---|
| `send.buffer.bytes` | **131072 (128 KB)** | 131072 (128 KB) | TCP 송신 버퍼, `-1` = OS 기본값 |
| `receive.buffer.bytes` | **32768 (32 KB)** | **65536 (64 KB)** | TCP 수신 버퍼, `-1` = OS 기본값 |

```
외우기: "보내는 건 크게 128, 받는 건 프로듀서 32 · 컨슈머 64(컨슈머는 받는 게 일이니 두 배)"
```

!!! warning "시험 함정"
    커스텀 파티셔너가 있어도 **레코드에 파티션 번호를 직접 적으면 그게 이겨요.** 두 번 연속 틀린 곳이에요 — "봉투에 주소가 적혀 있으면 분류원(파티셔너)은 보지도 않는다."

## 5. 컨슈머 — 유실과 중복을 가르는 두 곳

| 상황 | 결과 | 이유 |
|---|---|---|
| 새 그룹 + `auto.offset.reset=latest`(기본) | 컨슈머 시작 **전** 레코드는 읽지 않음 | 커밋 오프셋이 없으면 **끝**에서 시작 |
| 새 그룹 + `earliest` | 처음부터 읽음 | |
| 처리 **후** 커밋(수동) | 유실 0, 장애 시 중복 가능 = at-least-once | |
| 처리 **전** 커밋 / 자동 커밋 + 비동기 처리 | 유실 가능 | 처리 안 끝난 오프셋이 먼저 커밋됨 |
| `onPartitionsRevoked`에서 `commitSync` | 중복을 **줄임** | 넘기기 직전 진도를 저장 (유실 방지가 목적은 아님) |

## 6. Streams — `application.id` 하나에서 나오는 이름들

| 만들어지는 것 | 이름 규칙 (application.id = `wc`) |
|---|---|
| 컨슈머 그룹 `group.id` | `wc` |
| 상태 저장소 changelog 토픽 | `wc-<저장소 이름>-changelog` → `wc-counts-changelog` |
| repartition 토픽 | `wc-<연산자 이름>-repartition` |
| `client.id` | `wc-<UUID>-StreamThread-1-...` (파생, 그대로 아님) |
| `transactional.id` (EOS) | 파생된 이름, 그대로 아님 |

## 한눈에 요약

1. DLQ 원인 헤더 = `errors.deadletterqueue.context.headers.enable=true`(기본 false).
2. 컨슈머 lag 경보 = `records-lag-max`(레코드 수).
3. MockConsumer = assign + updateBeginningOffsets, TTD = 입력마다 출력 1건 + `getKeyValueStore`.
4. 레코드에 파티션 번호가 있으면 파티셔너는 호출되지 않는다. 소켓 버퍼 128 KB / 32 KB(컨슈머 수신 64 KB).
5. `latest` 리셋은 시작 전 데이터를 건너뛴다, changelog = `<app.id>-<store>-changelog`.

## 출처

- [Apache Kafka — Connect 오류 처리 설정 (sink connector configs)](https://kafka.apache.org/documentation/#sinkconnectconfigs)
- [Apache Kafka — Consumer fetch metrics](https://kafka.apache.org/documentation/#consumer_fetch_monitoring)
- [Apache Kafka — Producer configs](https://kafka.apache.org/documentation/#producerconfigs) · [Consumer configs](https://kafka.apache.org/documentation/#consumerconfigs)
- [Apache Kafka — Kafka Streams testing (TopologyTestDriver)](https://kafka.apache.org/documentation/streams/developer-guide/testing.html)
- [Confluent — Kafka Connect error handling and DLQ](https://docs.confluent.io/platform/current/connect/index.html#dead-letter-queue)

문제는 대화에서 풀어요.
