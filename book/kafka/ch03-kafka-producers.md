# 3장 · Kafka Producers — 카프카에 메시지 쓰기

!!! abstract "이 장 한 줄"
    프로듀서가 `send()` 한 번으로 레코드를 **직렬화 → 파티션 선택 → 배치에 담기 → 백그라운드 스레드가 전송 → 응답·재시도**하는 흐름과, 그 흐름의 손잡이(설정)들, 그리고 직렬화·파티셔너·헤더·인터셉터·쿼터를 다뤄요. CCDAK에서 **가장 많이 나오는 장** 중 하나예요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x 기본값으로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 프로듀서 개요<br/>send 흐름"] --> B["② 프로듀서 만들기<br/>필수 설정 3개"]
  B --> C["③ 보내는 3가지 방법"]
  C --> D["④ 설정들<br/>acks · 시간 · 배치"]
  D --> E["⑤ 직렬화<br/>Avro · Schema Registry"]
  E --> F["⑥ 파티션"]
  F --> G["⑦ 헤더 · 인터셉터"]
  G --> H["⑧ 쿼터와 스로틀링"]
```

---

## ① 프로듀서 개요 — `send()` 안에서 일어나는 일

```
send(record)
  │ 1. Serializer: key/value → byte[]
  │ 2. Partitioner: 파티션 정하기 (지정했으면 그대로)
  │ 3. RecordAccumulator: 파티션별 배치에 담기 (buffer.memory 안)
  ▼
Sender 스레드 (백그라운드)
  │ 4. 브로커별로 배치 묶어 Produce 요청
  ▼
리더 브로커 → (acks 만큼 복제 확인) → 응답
  │ 성공: RecordMetadata(토픽, 파티션, 오프셋, 타임스탬프)
  │ 재시도 가능한 오류: 자동 재시도 (delivery.timeout.ms 안에서)
  └ 재시도 불가 오류: 예외를 콜백/Future로 전달
```

`send()`는 **배치에 담고 바로 리턴**해요. 실제 전송은 Sender 스레드가 해요.

## ② 프로듀서 만들기 — 필수 3개

| 설정 | 의미 |
|---|---|
| `bootstrap.servers` | 처음 붙을 브로커 몇 개(전부 적을 필요 없음, 2개 이상 권장) |
| `key.serializer` | 키를 바이트로 |
| `value.serializer` | 값을 바이트로 |

## ③ 보내는 3가지 방법

| 방법 | 코드 | 특징 |
|---|---|---|
| 보내고 잊기 | `send(r)` | 가장 빠름, 실패를 모름 |
| 동기 | `send(r).get()` | 응답까지 대기, 느림 |
| 비동기 + 콜백 | `send(r, (md, e) -> …)` | 실무 기본. 콜백은 **Sender(I/O) 스레드**에서 돌아서 무거운 작업 금지 |

## ④ 설정 — 세 묶음으로 기억

| 묶음 | 설정 | 4.x 기본값 |
|---|---|---|
| 내구성 | `acks` | **all** (3.0+) |
| | `enable.idempotence` | **true** (3.0+) |
| 시간 | `max.block.ms` | 60 s (`send()`가 버퍼·메타데이터 기다리는 한도) |
| | `delivery.timeout.ms` | 120 s (send~성공/실패 **전체** 한도, ≥ linger + request.timeout) |
| | `request.timeout.ms` | 30 s (요청 1번 응답 대기) |
| | `retries` / `retry.backoff.ms` | MAX_INT / 100 ms |
| 배치·처리량 | `linger.ms` | **5 ms** (4.0, 이전 0) |
| | `batch.size` | 16 KB (파티션별 배치 목표 크기) |
| | `buffer.memory` | 32 MB (가득 차면 `max.block.ms`까지 블록) |
| | `compression.type` | none (snappy·lz4·zstd·gzip) |
| | `max.in.flight.requests.per.connection` | 5 (멱등이면 ≤5에서도 순서 보장) |
| | `max.request.size` | 1 MB |

## ⑤ 직렬화 — 왜 Avro + Schema Registry인가

- 직접 만든 Serializer는 필드가 바뀔 때마다 프로듀서·컨슈머를 같이 고쳐야 해요.
- **Avro + Schema Registry**: 스키마는 레지스트리에 한 번 등록, 메시지에는 **매직 바이트(0) + 4바이트 스키마 ID**만 붙여 보내요. 컨슈머는 ID로 스키마를 받아 역직렬화.
- 호환성 규칙(BACKWARD 등)이 "바꿔도 되는 변경"을 막아 줘요.

## ⑥ 파티션

| 상황 | 4.x 동작 |
|---|---|
| 파티션 직접 지정 | 그대로 |
| 키 있음 | `murmur2(key) % 파티션 수` — 같은 키 = 같은 파티션(파티션 수가 안 바뀌는 동안) |
| 키 없음 | **sticky**: 한 파티션 배치를 채우고 다음으로, 느린 브로커는 덜 받음(adaptive, 3.3+) |
| 직접 규칙 | `Partitioner` 구현 → `partitioner.class` |

## ⑦ 헤더와 인터셉터

- **헤더**: 값을 건드리지 않고 key-value 메타데이터(추적 ID, 출처 등)를 붙임. 라우팅·추적용.
- **인터셉터**: `ProducerInterceptor`의 `onSend()`(보내기 전)·`onAcknowledgement()`(응답 시)로 코드 수정 없이 공통 처리. 설정은 `interceptor.classes`(**복수**, 쉼표 리스트).

## ⑧ 쿼터와 스로틀링

- 브로커가 클라이언트(`client.id`/사용자)별 **produce·fetch 바이트율, 요청 비율**을 제한할 수 있어요.
- 넘으면 오류가 아니라 **응답을 늦춰서**(throttle) 속도를 맞추고, 클라이언트는 `produce-throttle-time-avg` 같은 지표로 확인해요.
- 비동기로 너무 빨리 보내면 버퍼가 차서 `max.block.ms` 후 `TimeoutException`.

!!! warning "2판 → 4.x에서 달라진 점"
    - `acks` 기본 1 → **all**, `enable.idempotence` 기본 false → **true** (3.0).
    - `linger.ms` 기본 0 → **5 ms** (4.0, KIP-1030).
    - 키 없는 레코드: 라운드 로빈(2판 설명) → **sticky + adaptive**. `DefaultPartitioner`·`UniformStickyPartitioner` 클래스는 **4.0에서 제거**(설정 안 하면 내장 로직).
    - 트랜잭션은 4.0부터 **Transactions V2**(KIP-890)로 서버 쪽 방어가 강화됨(8장).

!!! tip "실무 연결"
    Debezium은 Connect 워커의 프로듀서로 쓰므로 `producer.override.*`(커넥터별) 또는 워커 `producer.*`로 `compression.type=zstd`·`linger.ms`를 손봐 처리량을 올려요. MSK는 클라이언트 쪽 설정이라 이 장의 기본값이 그대로 적용돼요. Iceberg 싱크로 갈 토픽은 키(예: PK)를 꼭 넣어야 같은 행의 변경 순서가 파티션 안에서 지켜져요.

## 시험 포인트 (CCDAK)

1. `send()`는 비동기 — 콜백은 I/O 스레드에서, `get()`은 동기.
2. 시간 설정 3형제: `max.block.ms` 60 s · `request.timeout.ms` 30 s · `delivery.timeout.ms` 120 s.
3. 배치는 `batch.size` 가득 **또는** `linger.ms` 경과 중 먼저.
4. 기본 멱등 + `acks=all`, in-flight ≤ 5면 중복·순서 안전.
5. `partitioner.class`(단수) vs `interceptor.classes`(복수).

## 더 보기

- 개념 노트: [3장 프로듀서](../../notes/kafka/03-producer.md)
- 다음 요약: 4장 Kafka Consumers (그룹·리밸런스, poll 루프, 커밋, 리밸런스 리스너)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka — Producer configs](https://kafka.apache.org/documentation/#producerconfigs) · [KIP-1030 — 4.0 기본값 변경](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1030%3A+Change+constraints+and+default+values+for+various+configurations) · [Confluent — Schema Registry wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format)
