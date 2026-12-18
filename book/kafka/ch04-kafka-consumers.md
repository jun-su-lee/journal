# 4장 · Kafka Consumers — 카프카에서 데이터 읽기

!!! abstract "이 장 한 줄"
    컨슈머가 **그룹**으로 파티션을 나눠 갖고, **`poll()` 루프**로 읽고, **오프셋을 커밋**해 진도를 남기며, 멤버가 바뀌면 **리밸런스**로 다시 나누는 흐름을 다뤄요. 프로듀서(3장)와 함께 CCDAK에서 **가장 많이 나오는 장**이에요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x 기본값과 새 그룹 프로토콜(KIP-848)을 반영했어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 컨슈머와<br/>컨슈머 그룹"] --> B["② 리밸런스<br/>eager · cooperative · static"]
  B --> C["③ 컨슈머 만들기<br/>구독"]
  C --> D["④ poll 루프"]
  D --> E["⑤ 설정들"]
  E --> F["⑥ 커밋과 오프셋"]
  F --> G["⑦ 리밸런스 리스너<br/>seek"]
  G --> H["⑧ 종료 · 역직렬화<br/>· standalone"]
```

---

## ① 컨슈머 그룹 — 파티션 하나는 그룹 안에서 한 명만

```
토픽 orders (파티션 4개)
 그룹 A: C1[p0,p1]  C2[p2,p3]          ← 둘이 나눠 읽음
 그룹 B: C3[p0,p1,p2,p3]                ← 다른 그룹은 전부 따로 읽음
 그룹 A에 C4,C5,C6 추가 → 4명만 일하고 나머지는 대기
```

- 같은 `group.id` = 일을 **나눠** 처리, 다른 그룹 = 같은 데이터를 **각자** 처리.
- 그룹 안 컨슈머 수가 파티션 수보다 많으면 남는 컨슈머는 놀아요 → 확장 상한 = 파티션 수.

## ② 리밸런스 — 파티션 다시 나누기

| 방식 | 동작 | 4.x |
|---|---|---|
| Eager | 모두 반납 → 전부 멈춤 → 다시 배정 | Range·RoundRobin 배정기 |
| Cooperative | 옮길 파티션만 반납, 나머지는 계속 읽음 | `CooperativeStickyAssignor` |
| Static membership | `group.instance.id` 지정 → `session.timeout.ms` 안에 같은 ID로 돌아오면 리밸런스 없음 | KIP-345 |
| 새 프로토콜 | `group.protocol=consumer` → 브로커가 배정, 항상 점진적 | **4.0 정식** (KIP-848) |

생존 판정 두 가지: 하트비트가 끊김(`session.timeout.ms` 45 s) / `poll()` 간격 초과(`max.poll.interval.ms` 5 min).

## ③ 컨슈머 만들기와 구독

- 필수: `bootstrap.servers`, `key.deserializer`, `value.deserializer` (+ 그룹으로 쓰면 `group.id`).
- `subscribe(List)` 또는 정규식 `subscribe(Pattern)` → 새 토픽이 생기면 자동 포함.

## ④ poll 루프 — 컨슈머의 심장

```java
try {
  while (running) {
    var records = consumer.poll(Duration.ofMillis(100));
    for (var r : records) process(r);
    consumer.commitAsync();          // 평소엔 비동기
  }
} catch (WakeupException e) {        // 다른 스레드가 wakeup() 호출
} finally {
  consumer.commitSync();             // 마지막은 동기로 확실히
  consumer.close();                  // 그룹에 바로 알림 → 빠른 리밸런스
}
```

- `KafkaConsumer`는 **스레드 안전하지 않음** → 스레드 하나에 컨슈머 하나. 예외는 `wakeup()`.
- `poll()`이 리밸런스·커밋·메타데이터 갱신도 함께 처리해요.

## ⑤ 설정 — 세 묶음으로 기억

| 묶음 | 설정 | 4.x 기본값 |
|---|---|---|
| fetch | `fetch.min.bytes` / `fetch.max.wait.ms` | 1 B / 500 ms |
| | `fetch.max.bytes` / `max.partition.fetch.bytes` | 50 MB / 1 MB |
| | `max.poll.records` | 500 |
| 생존 | `session.timeout.ms` / `heartbeat.interval.ms` | 45 s / 3 s |
| | `max.poll.interval.ms` | 5 min |
| 오프셋 | `enable.auto.commit` / `auto.commit.interval.ms` | true / 5 s |
| | `auto.offset.reset` | latest (earliest · none · `by_duration:` 4.0) |
| 기타 | `partition.assignment.strategy` | [Range, CooperativeSticky] |
| | `isolation.level` | read_uncommitted |
| | `client.rack` | 가까운 팔로워에서 읽기(KIP-392) |

## ⑥ 커밋과 오프셋

| 방식 | 특징 |
|---|---|
| 자동 커밋 | 다음 `poll()` 때 **받은 것까지** 커밋 → 루프 안 처리면 중복 가능, 다른 스레드로 넘기면 유실 가능 |
| `commitSync()` | 성공·재시도 불가 오류까지 대기 |
| `commitAsync()` | 기다리지 않음, 재시도 안 함(순서 꼬임 방지) → 콜백으로 확인 |
| 특정 오프셋 | `commitSync(Map<TopicPartition, OffsetAndMetadata>)` — **다음에 읽을 오프셋(+1)** |

커밋 위치는 `__consumer_offsets` 토픽(압축)에 저장돼요.

## ⑦ 리밸런스 리스너와 seek

- `onPartitionsRevoked` → 반납 **전** 커밋. `onPartitionsLost` → 이미 남의 것, 커밋 금지. `onPartitionsAssigned` → 시작 위치 `seek()`.
- `seek(TopicPartition, long)`, `seekToBeginning`, `seekToEnd`, `offsetsForTimes()`로 원하는 위치부터 읽기. 외부 DB에 오프셋을 같이 저장하는 패턴이 여기서 나와요.

## ⑧ 종료 · 역직렬화 · standalone 컨슈머

- 깔끔한 종료: 다른 스레드(셧다운 훅)에서 `wakeup()` → 루프의 `poll()`이 `WakeupException` → `close()`.
- 역직렬화기는 프로듀서 직렬화기와 짝이 맞아야 해요(Avro면 `KafkaAvroDeserializer` + Schema Registry).
- **standalone**: 그룹 없이 `assign(파티션 목록)`으로 직접 지정 → 리밸런스 없음, 새 파티션 자동 반영 없음. `subscribe`와 섞어 쓸 수 없어요.

!!! warning "2판 → 4.x에서 달라진 점"
    - `session.timeout.ms` 기본 10 s → **45 s** (3.0, KIP-735).
    - 기본 배정기: Range → **[Range, CooperativeSticky]** 목록(3.0+), 롤링 재시작으로 cooperative로 갈아탈 수 있음.
    - **새 그룹 프로토콜**(KIP-848, 4.0 정식): `group.protocol=consumer`면 배정·세션·하트비트가 브로커(`group.consumer.*`) 쪽으로.
    - `auto.offset.reset`에 `by_duration:<ISO 기간>` 추가(4.0, KIP-1106).
    - 2판의 ZooKeeper 오프셋 저장 얘기는 이미 오래전 사라졌고, 지금은 `__consumer_offsets`만.

!!! tip "실무 연결"
    Iceberg 싱크 컨슈머처럼 외부에 쓰는 앱은 `enable.auto.commit=false`로 두고 **쓰기가 확정된 뒤** 커밋해요. MSK에서 AZ 간 전송 비용을 줄이려면 `client.rack`(AZ ID) + 브로커 `replica.selector.class=RackAwareReplicaSelector`. Debezium 이벤트를 읽는 컨슈머는 키(PK)별 순서가 파티션 안에서만 지켜진다는 점을 전제로 짜요.

## 시험 포인트 (CCDAK)

1. 그룹 안 파티션 하나 = 컨슈머 하나, 컨슈머 > 파티션이면 놀고 있음.
2. 처리 느림 → `max.poll.interval.ms`/`max.poll.records`, 하트비트 끊김 → `session.timeout.ms`.
3. `auto.offset.reset`은 **커밋이 없을 때만** 적용, `none`은 예외.
4. 커밋 값 = **다음에 읽을 오프셋**, `commitAsync`는 재시도 안 함.
5. `wakeup()`만 다른 스레드에서 부를 수 있음, `assign`은 그룹·리밸런스 없음.

## 더 보기

- 개념 노트: [4장 컨슈머](../../notes/kafka/04-consumer.md)
- 다음 요약: 5장 Managing Apache Kafka Programmatically (AdminClient로 토픽·설정·그룹 관리)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka 4.4 — Consumer configs](https://kafka.apache.org/44/configuration/consumer-configs/) · [KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol) · [KIP-1106](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/327978036/KIP-1106+Add+duration+based+offset+reset+option+for+consumer+clients)
