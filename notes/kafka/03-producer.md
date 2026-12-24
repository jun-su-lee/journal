---
title: Kafka 프로듀서 개념 노트
chapter: "3장 Kafka Producers"
days: [D3, D4, D5]
updated: 2026-12-05
---

# 3장 Kafka 프로듀서

## 개요

프로듀서는 `send()` 한 번에 레코드를 인터셉터 → 직렬화 → 파티셔너 → RecordAccumulator(파티션별 배치)로 넘기고, 실제 네트워크 전송은 별도의 Sender(I/O) 스레드가 브로커별로 묶어서 한다. 그래서 "언제 블록되나(max.block.ms)", "언제 나가나(batch.size·linger.ms)", "언제 포기하나(delivery.timeout.ms)", "중복·순서는 누가 지키나(acks·멱등성)", "어느 파티션으로 가나(파티셔너)"가 시험의 뼈대다. 이 노트는 Kafka 4.x 기본값을 기준으로 하며, 2판 원서(acks=1, linger.ms=0 시절)와 다른 점을 짚는다.

## 그림으로 보기

```mermaid
flowchart TB
  A["send(record)"] --> I["interceptor.onSend"] --> S["Serializer<br/>key·value → byte[]"] --> PT["Partitioner<br/>파티션 결정"] --> ACC["RecordAccumulator<br/>파티션별 배치 (buffer.memory)"]
  ACC -- "batch.size 차거나<br/>linger.ms 경과" --> SND["Sender (I/O 스레드)"]
  SND -- "ProduceRequest" --> BR["리더 브로커"]
  BR -- "ack (acks 설정)" --> SND
  SND --> CB["onAcknowledgement<br/>+ Callback"]
```

## 목차

- 1 전송 흐름 · 2 전송 방식·Callback · 3 acks · 4 재시도·타임아웃 · 5 in-flight와 순서 · 6 멱등 프로듀서
- 7 배치 · 8 buffer.memory·max.block.ms · 9 압축 · 10 파티셔닝 · 11 파티션 증설과 순서 · 12 직렬화
- 13 헤더·인터셉터 · 14 Avro + Schema Registry · 14-1 스키마 호환성·subject 이름(D19) · 15 client.id · 16 소켓 버퍼 · 17 쿼터·스로틀링

```
 [앱 스레드: send() 호출 스레드]                       [Sender = I/O 스레드]
 send(record)
   │  ① interceptor.onSend()   (레코드 변경 가능)
   │  ② key/value Serializer   (실패 → SerializationException, 재시도 없음)
   │  ③ Partitioner            (지정 partition > partitioner.class > 키 해시/sticky)
   │  ④ RecordAccumulator      (파티션별 배치, 전체 buffer.memory 32MB)
   │     └ 버퍼 가득·메타데이터 없음 → 최대 max.block.ms(60초) 블록
   ▼                                   ──▶  배치 ready(batch.size 또는 linger.ms)
 Future 반환                                 → 브로커별 ProduceRequest (in-flight ≤ 5)
                                             → 응답/재시도 (delivery.timeout.ms 안에서)
                                             → onAcknowledgement() + Callback 실행
```

## 1. 전송 흐름

**한 줄 정의**: `send()`는 레코드를 메모리의 파티션별 배치에 넣고 바로 돌아오며, 실제 전송은 Sender 스레드가 한다.

**동작 원리**
- 순서: `onSend` → Serializer → Partitioner → RecordAccumulator → Sender 스레드 → 브로커 응답 → 콜백/Future 완료.
- 직렬화가 파티셔닝보다 먼저인 이유: 파티셔너는 **직렬화된 키 바이트**로 해시한다.
- 앞의 네 단계는 `send()`를 호출한 앱 스레드에서, 네트워크 전송·재시도·콜백은 Sender(I/O) 스레드에서 실행된다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| buffer.memory | 33554432 (32MB) | 프로듀서 **전체** 버퍼 |
| batch.size | 16384 (16KB) | **파티션별** 배치 단위 |
| max.block.ms | 60000 (60초) | send() 호출 스레드 블록 상한 |

**시험 함정**
- "비동기 send()는 절대 블록되지 않는다" → 틀림. 메타데이터 대기·버퍼 가득이면 블록된다(8장 참고).

**실무 연결**
- Debezium/Connect 워커 안에서도 같은 KafkaProducer가 돈다. 소스 lag만 오르고 커넥터는 RUNNING이면, 브로커 쪽 쓰기 지연이 send() 블록(역압)으로 올라온 것일 수 있다.

**내가 헷갈렸던 점**
- "32MB가 파티션별?" → 아니다. `buffer.memory`는 프로듀서 전체, 파티션별 단위는 `batch.size`(16KB).

## 2. 전송 방식과 Callback

**한 줄 정의**: fire-and-forget(결과 무시) / 동기(`send().get()`) / 비동기(Callback) 세 가지.

**동작 원리**
- 동기 `get()`은 레코드마다 왕복 지연. 비동기 `send(record, callback)`은 성공 시 RecordMetadata, 실패 시 Exception을 콜백으로 받는다.
- Callback은 **Sender(I/O) 스레드**에서 실행 → 무거운 작업은 다른 스레드로 넘긴다.
- 재시도 가능 에러(NotLeaderOrFollower, NotEnoughReplicas, 타임아웃, 연결 끊김)는 Sender가 자동 재시도, 불가 에러(RecordTooLarge, 직렬화 오류, 인증 오류)는 바로 실패.

**시험 함정**
- "Callback은 send()를 호출한 스레드에서 실행" → 틀림, I/O 스레드.
- 재시도 불가 예시를 고르라면 RecordTooLargeException.

**실무 연결**
- 콜백에서 DB 기록·HTTP 호출을 하면 그 프로듀서의 모든 전송이 느려진다. 메트릭 카운트 정도만.

## 3. acks

**한 줄 정의**: 리더가 "받았다"고 응답하기 전에 몇 개 복제본에 기록돼야 하는지 정하는 설정.

**비유**: 접수 도장. `min.insync.replicas`는 접수 완료로 인정할 최소 도장 수이고, acks=all일 때만 도장을 센다(금고 2인 규칙).

**동작 원리**
- `acks=0`: 응답을 기다리지 않음 → 유실 가능, 재시도 근거 없음.
- `acks=1`: 리더만 기록하면 OK → 리더가 팔로워 복제 전에 죽으면 유실.
- `acks=all`(=-1): ISR 전체가 기록해야 OK. **Kafka 3.0+ 기본값**(2판은 1로 설명).
- acks=all이어도 ISR이 리더 하나로 줄면 리더 혼자 쓰고 OK → `min.insync.replicas=2`가 짝(RF=3/minISR=2가 표준).
- ISR 수 < minISR이면 리더가 `NotEnoughReplicas` 반환 → **재시도 가능 에러**라 delivery.timeout.ms까지 재시도 후 실패.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| acks | all (3.0+) | 이전 클라이언트는 1 |
| min.insync.replicas (브로커·토픽) | 1 | acks=all일 때만 적용 |

**시험 함정**
- acks=0/1은 minISR을 **아예 보지 않는다** → ISR=1이어도 acks=1 쓰기는 성공.
- RF=1 + minISR=2 + acks=all → 즉시 실패가 아니라 재시도 반복 후 delivery.timeout.ms에 실패.
- ISR·minISR은 **파티션 단위** 개념이다.

**실무 연결**
- MSK는 RF=3(3AZ)이 보통 → 토픽 minISR=2 + acks=all 조합.
- 오래된 클라이언트(3.0 미만)는 acks=1이 기본이었다. Debezium(Connect) 프로듀서는 기본 acks=all.

**내가 헷갈렸던 점**
- "RF=1, minISR=2, acks=all이면 즉시 실패" → NotEnoughReplicas는 재시도 가능 에러라 delivery.timeout.ms까지 재시도한다.
- "ISR=1, acks=1이면 NotEnoughReplicas" → minISR은 acks=all에서만 검사, acks=1은 성공.
- "RF에 해당하지 않는 브로커는 상관없나?" → 맞다. ISR·minISR은 그 파티션의 복제본끼리만 센다.

## 4. 재시도·타임아웃

**한 줄 정의**: 재시도 "횟수"가 아니라 **시간**(`delivery.timeout.ms`)이 재시도를 끝낸다.

**비유**: 시험 시간. 문제 하나 붙잡는 시간 = request.timeout, 시험 전체 시간 = delivery.timeout.

**동작 원리**
- `retries`는 사실상 무한(2147483647). 실제로 포기시키는 건 `delivery.timeout.ms`(send 이후 성공/실패 보고까지 전체 상한).
- `request.timeout.ms`: 요청 하나의 응답 대기. 초과하면 그 요청만 실패 → 남은 delivery 시간 안에서 재시도.
- 재시도 간격: `retry.backoff.ms`부터 `retry.backoff.max.ms`까지 지수 백오프.
- 제약: `delivery.timeout.ms >= linger.ms + request.timeout.ms`. 위반하면 **KafkaProducer 생성 시점**에 ConfigException.
- `max.block.ms`는 send() 호출 스레드가 막히는 시간이라 delivery.timeout.ms에 포함되지 않는 별개 시계.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| retries | 2147483647 | 실제 상한은 delivery.timeout.ms |
| retry.backoff.ms | 100 | |
| retry.backoff.max.ms | 1000 | 지수 백오프 상한 |
| request.timeout.ms | 30000 (30초) | 요청 하나 |
| max.block.ms | 60000 (60초) | send() 블록 |
| delivery.timeout.ms | 120000 (120초) | ≥ linger.ms + request.timeout.ms |

**시험 함정**
- "send()가 재시도 포함 최대 얼마나 걸리나 / 더 빨리 포기시키려면" → `delivery.timeout.ms`.
- delivery=20000·request=30000 같은 조합 → 전송 시점이 아니라 **생성 시점** ConfigException.
- 외우기: 타임아웃 30 → 60 → 120 = request → max.block → delivery.

**실무 연결**
- 브로커 롤링 재시작(MSK 패치) 중 NotLeaderOrFollower는 재시도로 흡수된다. 2분 넘게 리더가 없으면 delivery.timeout으로 실패한다.

## 5. in-flight와 순서

**한 줄 정의**: 한 연결에서 응답을 기다리는 요청을 최대 몇 개까지 동시에 보낼지 정하는 설정이며, 재시도와 만나면 순서가 깨질 수 있다.

**동작 원리**
- `max.in.flight.requests.per.connection`=5.
- 멱등성 OFF + in-flight>1 + 재시도: 배치1 실패·재시도, 그 사이 배치2 성공 → **파티션 내 순서 뒤집힘**.
- 멱등성 ON(기본)이면 시퀀스 번호로 in-flight ≤5에서도 순서·중복을 보장한다(in-flight=1·retries=0은 처리량·가용성을 버리는 옛 해법).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| max.in.flight.requests.per.connection | 5 | 멱등성은 ≤5에서 순서 보장 |

**시험 함정**
- "enable.idempotence=false, in-flight=5, retries>0의 위험" → reordering within a partition.

**실무 연결**
- Debezium은 같은 PK의 c/u/d 순서가 생명이다. 프로듀서 override로 멱등성이 꺼지면 이 보장이 사라진다(6장).

## 6. 멱등 프로듀서

**한 줄 정의**: PID와 파티션별 시퀀스 번호로 **재시도로 생긴 중복**만 브로커가 걸러 내는 기능.

**비유**: 택배 송장번호. 같은 번호가 또 오면 버리고 "받았음" 응답. (EOS 식당 비유: 같은 서버의 재주문 중복 체크, 교대하면 번호 리셋.)

**동작 원리**
- 시작 시 브로커에게 **PID(Producer ID)**와 epoch를 받고, 배치마다 파티션별 시퀀스를 붙인다.
- 리더는 (PID, 파티션)별 마지막 시퀀스를 기억한다: 이미 받은 번호 → 버리고 성공 응답 / 건너뛴 번호 → `OutOfOrderSequenceException`.
- 범위: **한 프로듀서 세션 + 한 파티션**. 앱이 같은 데이터를 두 번 `send()`하거나 재시작(새 PID)한 경우는 못 막는다 → 트랜잭션(`transactional.id`)으로.
- 조건: `acks=all`, `retries>0`, `max.in.flight.requests.per.connection ≤ 5`. 3.0+ 기본 ON.
- acks=all이 필요한 이유: acks=1에서 리더가 죽으면 새 리더에 시퀀스 장부가 없어 유실·순서 꼬임이 생기고, acks=0은 재시도 근거 자체가 없다.
- **명시 vs 묵시 충돌**: 미설정 + 충돌 설정(acks=1, retries=0, in-flight>5) → **조용히 OFF**(3.2+) / `enable.idempotence=true` 명시 + 충돌 → **ConfigException**.
- 로그에서 보이는 흔적: `kafka-dump-log.sh`로 배치 헤더에 `producerId / producerEpoch / baseSequence`. 멱등성 OFF면 `producerId: -1`.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| enable.idempotence | true (3.0+) | 미설정+충돌 → 조용히 OFF, 명시 true+충돌 → ConfigException |
| transactional.id | null | 설정 시 멱등성 자동 on (8장 노트) |

**시험 함정**
- 멱등 프로듀서인데 앱이 send를 두 번 → 토픽에 **2개**.
- 동일 payload인데 producerId가 4001, 4002로 다름 → **프로듀서 재시작 후 재전송**(멱등성으로 못 막음).
- `enable.idempotence=true` + in-flight=6 → ConfigException. 미설정 + in-flight=10 → 조용히 OFF, 정상 기동.

**실무 연결**
- Debezium 커넥터에 `producer.override.acks=1`을 넣으면 멱등성이 조용히 꺼진다.
- Iceberg sink까지 오는 중복은 대부분 커넥터 재시작·오프셋 재처리(at-least-once) 쪽이지 프로듀서 재시도 쪽이 아니다.

**내가 헷갈렸던 점**
- "acks=1만 넣으면 왜 조용히 꺼지나?" → 기본값 ON은 "양보하는 켜짐"이다. 부탁하지 않은 덤은 빼 주고, 명시로 주문한 메뉴를 못 만들면 주문을 거절(ConfigException)한다.
- "명시 true + in-flight 6 / 명시 true + acks=1 → 조용히 off"로 두 번 오답(D3 저녁, D11 저녁) → **명시면 ConfigException**, 미설정일 때만 조용히 off.

## 7. 배치: batch.size·linger.ms

**한 줄 정의**: 파티션별 배치는 `batch.size`가 차거나 `linger.ms`가 지나면, **먼저 오는 쪽**에 전송 가능 상태가 된다.

**비유**: 엘리베이터·버스. 꽉 차면 바로 출발하고, 안 차도 출발 시각(linger)이 되면 출발.

**동작 원리**
- linger는 "최대 대기 시간"이다. 시계는 **그 파티션 배치에 첫 레코드가 들어간 순간**부터 돈다.
- 고트래픽: 배치가 먼저 차서 linger를 다 기다리지 않는다 → 배치는 크고 요청 수는 적음.
- 저트래픽: 배치가 안 차서 linger만큼 **지연만** 늘고 배치는 레코드 1개 정도.
- batch.size는 상한이지 하한이 아니다. 너무 크면 파티션마다 메모리를 잡아 낭비한다.
- batch.size보다 큰 **단일 레코드**는 혼자 배치가 되어 바로 준비된다(max.request.size 이하일 때). 작은 레코드 여러 개는 16KB에서 배치가 마감된다.
- 기본 linger 5ms인 이유: 파이프라인 지연 단위(Iceberg 커밋은 수십 초~분)에서는 무시할 만하고, 피크 대비 보험이 되며, 요청 수가 줄어 브로커 큐잉 지연도 준다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| batch.size | 16384 (16KB) | 파티션별, 상한 |
| linger.ms | 5 (4.0+, 이전 0) | KIP-1030 |
| max.request.size | 1048576 (1MB) | 큰 레코드는 여기서 먼저 막힘 |

**시험 함정**
- 저트래픽에서 linger 0→50 "처리량 개선" → 효과 없이 ~50ms 지연만 늘어난다.
- 고트래픽 + linger 100, 배치가 3ms에 참 → ~3ms에 전송(100ms 기다리지 않음).
- linger↑ → 배치↑ → 압축률↑.

**실무 연결**
- 처리량이 목표면 linger↑ batch.size↑, 지연 최소화가 목표면 linger=0. Debezium은 `producer.override.linger.ms`·`batch.size`로 조정한다.

**내가 헷갈렸던 점**
- "레코드마다 바로 나간다"(D4 아침 Q2), "linger 20이면 항상 20ms 뒤"(D3 저녁 Q8) → 오답. 배치가 차면 linger 전에 나가고, 안 차면 linger까지 기다린다.
- 저트래픽에 linger를 올리면 "아무 변화 없음" → 오답. 지연이 늘어난다.
- "20KB 레코드가 오면 바로 출발해야 하지 않나?" → 큰 **단일** 레코드라면 맞다. 작은 레코드 여러 개로 20KB가 들어온다면 16KB에서 마감된다.

## 8. buffer.memory와 max.block.ms

**한 줄 정의**: RecordAccumulator 전체 메모리가 `buffer.memory`이고, 가득 차면 send()가 `max.block.ms`까지 블록된다.

**비유**: 주차장. buffer.memory = 주차장 크기 32MB, max.block.ms = 만차일 때 입구 대기 60초. 크기는 memory, 기다림은 block.

**동작 원리**
- send()가 막히는 두 경우(둘 다 max.block.ms): ① **메타데이터 대기**(토픽 오타 + auto-create off, 브로커 불통) ② **buffer.memory 가득**(send가 전송보다 빠름).
- 시간이 지나도 풀리지 않으면 send()가 `TimeoutException`을 던진다("Failed to allocate memory within the configured max blocking time").
- 파티션 수 × 큰 batch.size도 버퍼 고갈 원인이다. 실무 기준은 batch.size × 활성 파티션 < buffer.memory.
- batch.size가 buffer.memory보다 크면 할당이 불가능해 send()에서 예외가 난다.
- 메트릭: `buffer-available-bytes`↓, `bufferpool-wait-ratio`↑.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| buffer.memory | 33554432 (32MB) | 프로듀서 전체 |
| max.block.ms | 60000 (60초) | 메타데이터 대기 + 버퍼 가득 |

**시험 함정**
- 브로커는 정상인데 send()가 60초 블록 후 TimeoutException → 토픽 오타로 인한 **메타데이터 대기**.
- 200 파티션 × batch.size 1MB, buffer 32MB → 버퍼 고갈 → send() 블록.

**실무 연결**
- 입구는 send() 호출이다. 앱 스레드가 막히면 소스를 더 읽지 못한다 → Debezium source lag 상승(역압).

**내가 헷갈렸던 점**
- 이름을 묻는 주관식에서 "max."까지만 씀(D5 저녁), 이름은 맞고 기본값 60000 누락(D6 저녁) → `max.block.ms` = 60000.
- "버퍼링 총 메모리 설정 이름"에 max.block.ms로 답함(D7 저녁 카드) → `buffer.memory`. 다음 회차에서 해소.

## 9. 압축

**한 줄 정의**: 프로듀서가 **배치 단위**로 압축하고, 보통 브로커는 그대로 저장하며, **컨슈머가 해제**한다.

**비유**: 진공 압축팩. 넣는 쪽(프로듀서)이 압축, 꺼내 쓰는 쪽(컨슈머)이 푼다. 창고(브로커)는 팩째 보관.

**동작 원리**
- 프로듀서 `compression.type` 기본 `none`. 선택지: `gzip`, `snappy`, `lz4`, `zstd`. 코덱 이름은 배치 헤더에 기록된다.
- 배치가 클수록 압축률이 좋다 → linger·batch.size와 연결.
- 토픽/브로커 `compression.type` 기본 `producer` → 받은 코덱 그대로 저장.
- 토픽 코덱이 프로듀서와 다르면(예: 토픽 zstd, 프로듀서 lz4) **브로커가 풀어서 재압축**(CPU 사용). 프로듀서 none + 토픽 lz4 → 브로커가 lz4로 압축해 저장.
- zstd/gzip은 압축률↑ CPU↑, lz4/snappy는 빠르다. 3.8+에서 `compression.gzip.level` 등 레벨 설정 추가(KIP-390).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| compression.type (프로듀서) | none | 배치 단위 |
| compression.type (토픽/브로커) | producer | 다르면 브로커 재압축 |
| message.max.bytes (브로커) | 1048588 (~1MB) | 압축 후 배치 크기 기준(프로듀서 max.request.size는 압축 전 기준으로 먼저 검사) |

**시험 함정**
- "기본 설정에서 누가 압축을 푸나" → 컨슈머(브로커 아님).
- "브로커가 재압축하는 조건" → 토픽 코덱이 `producer`가 아니고 프로듀서 코덱과 다를 때.

**실무 연결**
- MSK 네트워크·디스크 절약용으로 Debezium에 `producer.override.compression.type=lz4/zstd`를 흔히 건다.

**내가 헷갈렸던 점**
- "토픽 compression.type=producer, 해제는 브로커" → 오답(D4 저녁). 브로커는 그대로 저장·전달하고 컨슈머가 푼다.

## 10. 파티셔닝

**한 줄 정의**: 레코드가 갈 파티션은 **지정 partition → 커스텀 partitioner.class → 내장 로직** 순서로 정해진다.

**비유**: 우체국 분류 담당자. 키가 있으면 주민번호 끝자리로 창구 배정(해시), 키가 없으면 버스 한 대 꽉 채우고 다음 버스(sticky). 외우기: 심판 1명 = `partitioner.class`(단수), 검색대 여러 개 = `interceptor.classes`(복수).

**동작 원리**
- 결정 3단계
  1. `ProducerRecord`에 partition 직접 지정 → 그대로 사용, **파티셔너는 호출조차 안 됨**
  2. `partitioner.class`로 커스텀 `Partitioner` 지정 → 그 구현이 결정
  3. 내장 로직(`partitioner.class`=null)
     - 키 있음 → `murmur2(직렬화된 키 바이트) % 파티션 수`(양수화)
     - 키 null 또는 `partitioner.ignore.keys=true` → sticky
- 같은 키 → 같은 파티션 → 그 키의 순서 보장.
- 커스텀 파티셔너를 쓰면 `partitioner.ignore.keys`와 adaptive 설정은 **효과 없음**(4.0 문서).
- 커스텀 파티셔너는 null 키를 직접 처리해야 한다(murmur2(null)은 NPE).
- **키 null 동작의 버전별 변화**
  - ~2.3: 라운드로빈(레코드마다 다른 파티션 → 작은 배치 다수)
  - 2.4 (KIP-480): sticky. 배치가 닫혀 나갈 때 전환 → 느린 브로커의 파티션은 배치가 늦게 나가 그동안 계속 붙어 있으니 **느린 쪽에 더 몰림**. linger가 전환 시점에 직접 영향.
  - 3.3+ (KIP-794): strictly uniform sticky. 파티션당 **batch.size 바이트**만큼 보낸 뒤 전환하고, adaptive(기본 true)면 느린 브로커 쪽에 덜 보냄. 전환은 바이트 수, linger는 전송 시점만 결정. 4.x도 동일.
- 내장 대안 클래스: 문서가 이름을 대는 것은 `org.apache.kafka.clients.producer.RoundRobinPartitioner`뿐(키가 같아도 여러 파티션으로 퍼짐). 명시해야만 쓴다.
- `DefaultPartitioner`·`UniformStickyPartitioner`는 3.3에서 deprecated, **4.0에서 제거**. UniformSticky(키 무시)의 대체는 `partitioner.ignore.keys=true`.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| partitioner.class | null (내장) | 단수. 지정하면 아래 두 옵션 무효 |
| partitioner.ignore.keys | false | true면 키 무시, sticky |
| partitioner.adaptive.partitioning.enable | true | 느린 브로커에 덜 보냄 |
| partitioner.availability.timeout.ms | 0 (끔) | |

**시험 함정**
- partition=3 지정 + 키 해시는 P1 → **P3**. 커스텀 파티셔너가 항상 0을 반환해도 지정이 이긴다.
- 키 null + 4.x 기본 → 라운드로빈이 아니라 sticky(batch.size 단위).
- 커스텀 `partitioner.class` + `ignore.keys=true` → ignore.keys는 아무 효과 없음.
- 핫 키 하나가 트래픽 70% → 키 스큐(sticky 버그 아님). 해결은 복합 키·salting, 대신 그 키의 전역 순서를 포기.
- 컴팩션 토픽에 키 null 전송 → 브로커가 INVALID_RECORD로 거부(재시도 불가, KIP-135).

**실무 연결**
- Debezium 키 = 테이블 PK → 같은 행의 변경이 한 파티션에 순서대로 쌓인다. CDC 토픽에서 해시 파티셔닝을 건드리는 설정은 위험하다.

**내가 헷갈렸던 점**
- 지정 partition보다 키 해시가 우선이라고 답함(D5 아침) → 지정이 최우선, 파티셔너는 호출되지 않는다.
- 커스텀 파티셔너 + ignore.keys=true → "sticky"로 답함 → 무효, 커스텀 결과(예: 파티션 0) 그대로.
- 2.4 sticky + 느린 브로커 → "균등"으로 두 번 오답(3.3 동작과 혼동) → 2.4는 **느린 쪽에 더 몰림**, 3.3+는 균등 + adaptive로 빠른 쪽에 더.
- "UniformStickyPartitioner가 기본 아님?" → 3.3+ 기본은 null(내장 로직). UniformSticky는 키를 무시하는 별도 클래스였고 4.0에서 제거.
- 설정 이름 주관식을 여러 번 모름, `partition.class` 오타 → `partitioner.class` / `interceptor.classes`. RoundRobin 설정 줄도 모름 → `partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner`.
- "sticky에서 linger는 왜 빠지나?" → 4.x 전환 기준은 바이트(batch.size)뿐. 저트래픽이면 4KB 배치 여러 개가 같은 파티션으로 간다.

## 11. 파티션 증설과 순서

**한 줄 정의**: 파티션 수를 늘리면 `hash % N`이 바뀌어 같은 키의 새 레코드가 다른 파티션으로 갈 수 있고, 파티션 간 순서는 보장되지 않으므로 키별 순서가 깨질 수 있다.

**동작 원리**
- 기존 레코드는 원래 파티션에 그대로 있다(이동하지 않음). 새 레코드만 새 매핑을 따른다.
- 카프카는 **파티션 안에서만** 순서를 보장한다 → 컨슈머가 새 파티션을 먼저 읽으면 새 이벤트가 옛 이벤트보다 먼저 보인다.
- 컴팩션 토픽이면 같은 키가 두 파티션에 남는다.
- 파티션은 늘리기만 가능하다(줄이면 InvalidPartitionsException).
- 회피: 처음부터 넉넉히 잡거나, 충분한 파티션의 새 토픽으로 이전(재적재)한다.

**시험 함정**
- 서술형은 두 고리가 다 있어야 정답이다: ① hash%N 변경 ② 파티션 간 순서 무보장.

**실무 연결**
- MSK에서 Debezium CDC 토픽의 파티션 증설이 위험한 이유가 이것이다. 같은 PK의 u/d가 다른 파티션으로 갈라져 sink 적용 순서가 꼬인다.

**내가 헷갈렸던 점**
- "나머지 연산 결과가 달라진다"까지만 쓰고 "파티션 간 순서 보장 없음" 고리를 빠뜨림(D5 점심, 부분 정답) → D5 저녁에 두 요소 모두 서술해 정답.

## 12. 직렬화

**한 줄 정의**: 객체를 바이트로 바꾸는 단계이며, 브로커는 바이트만 안다.

**비유**: 택배 포장.

**동작 원리**
- `key.serializer`, `value.serializer`는 **기본값 없음(필수)** → 빠지면 생성자에서 ConfigException.
- 내장: `StringSerializer`, `ByteArraySerializer`, `IntegerSerializer`, `LongSerializer`, `UUIDSerializer` 등. send() 호출 스레드에서 파티셔닝 **전에** 실행.
- 실패 시 `SerializationException`이 send()에서 바로 던져지고 **재시도하지 않는다**(retries와 무관).
- 키 해시는 직렬화된 바이트 기준 → 키 serializer를 바꾸면(String→JSON/Avro) 같은 논리 키도 다른 파티션으로 갈 수 있다.
- 컨슈머 Deserializer와 짝이 안 맞으면 컨슈머에서 `RecordDeserializationException` 반복(poison pill) → seek(offset+1)로 건너뛰거나 DLQ로. 근본 해결은 Schema Registry.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| key.serializer / value.serializer | 없음(필수) | 빠지면 ConfigException |

**시험 함정**
- value.serializer 누락 → 전송 시점이 아니라 **생성 시점** ConfigException.
- "직렬화 예외를 재시도하나" → 아니다, 호출자에게 즉시 던진다.

**실무 연결**
- Connect/Debezium에서는 serializer 대신 **converter**(JsonConverter, AvroConverter)가 같은 역할을 한다.

## 13. 헤더와 인터셉터

**한 줄 정의**: 헤더는 레코드에 붙는 key/value 메타데이터이고, 인터셉터는 send 전후에 끼어드는 훅이다.

**비유**: 공항 수하물. 헤더는 가방에 붙인 태그, 인터셉터는 보안 검색대(여러 개를 순서대로 통과).

**동작 원리**
- **Headers**: key/value(byte[]) 메타데이터, 같은 키 여러 개 허용. **파티셔닝·컴팩션에 영향 없음**. 예: trace-id, 소스 시스템명.
- **ProducerInterceptor** (`interceptor.classes`, 쉼표 리스트, 적힌 순서대로 실행, 예외는 로그만 남고 전파 안 됨)
  - `onSend()`: send() 호출 스레드에서, 직렬화·파티셔닝 **전에** 실행. 레코드 변경(헤더 추가 등) 가능.
  - `onAcknowledgement()`: ack 또는 실패 시, **프로듀서 I/O(Sender) 스레드**에서 실행 → 무거운 작업 금지.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| interceptor.classes | "" (빈 리스트) | 복수, 쉼표 리스트, 순서대로 실행 |

**시험 함정**
- onAcknowledgement에서 동기 HTTP/DB 호출(~200ms) → 프로듀서 전체 처리량 저하·지연 증가.
- 같은 키, 다른 헤더 → 같은 파티션.

**실무 연결**
- Connect/Debezium의 DLQ 에러 정보도 헤더로 붙는다. 컨슈머에서 `print.headers=true`로 확인한다.

**내가 헷갈렸던 점**
- "Headers와 ProducerInterceptor가 뭔데" → 공항 수하물 비유와 코드 예시로 기초부터 다시 봄.
- 콜백 두 개 중 onSend만 쓰고 onAcknowledgement와 "I/O 스레드라서 가벼워야 함" 이유를 누락(D5 저녁, 부분 정답).
- 설정 카드에서 interceptor.classes 기본값(빈 리스트)을 두 번 누락.
- (D25 모의고사) 헤더 특성 모름 → 값은 **byte[]**(키만 String), **같은 키 여러 개 허용**(`lastHeader(key)`로 마지막 것), 기본 파티셔너는 헤더 안 봄. Connect SMT: InsertHeader·DropHeaders·HeaderFrom. KIP-82(0.11).

## 14. Avro + Schema Registry

**한 줄 정의**: 스키마를 Registry에 등록하고 메시지에는 **스키마 ID만** 붙여 보내는 직렬화 방식.

**비유**: 도서관 청구기호. 책(스키마) 전체를 들고 다니지 않고 번호만 적는다.

**동작 원리**
- Confluent wire format: `magic byte(0, 1바이트) + schema ID(4바이트) + Avro 바이너리` → 앞 5바이트.
- 프로듀서: `value.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer`, `schema.registry.url` 필수.
- 기본 subject 이름(TopicNameStrategy): `<topic>-value`, `<topic>-key`.
- 컨슈머: KafkaAvroDeserializer가 ID로 조회. `specific.avro.reader=true`면 생성 클래스, 아니면 GenericRecord.
- 캐시: 프로듀서(스키마→ID)·컨슈머(ID→스키마) 각자 **프로세스 메모리**(CachedSchemaRegistryClient). 디스크 저장 없음, 재시작 시 재조회. Registry 원본은 `_schemas` 토픽.
- Registry가 죽어도 캐시된 ID는 계속 동작하고, 새 스키마 등록만 실패한다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| auto.register.schemas | true | 운영에선 false 권장 |
| schema.registry.url | — | 필수 |

**시험 함정**
- "Avro 페이로드 앞에 붙는 것" → magic byte + 4바이트 schema ID(스키마 전체 아님).
- 토픽 `orders`의 value subject → `orders-value`.

**실무 연결**
- Debezium + AvroConverter도 같은 5바이트 포맷을 쓴다. Connect AvroConverter의 캐시도 같은 방식이다.

**내가 헷갈렸던 점**
- "어디에 캐시되나? 프로듀서가?" → 프로듀서·컨슈머 각자 메모리에 캐시하고, 디스크에는 저장하지 않는다.
- auto.register.schemas 의미는 맞혔으나 기본값 true 누락(D18 아침 카드).

## 14-1. 스키마 호환성 · 업그레이드 순서 · subject 이름 (D19 보충)

**한 줄 정의**: 새 스키마를 등록할 때 레지스트리가 subject 안의 이전 버전과 "같이 읽을 수 있나"를 정해진 방향으로 검사하는 규칙.

**비유**: 사전 개정판. BACKWARD = 새 사전으로 옛 책 읽기(독자=컨슈머 먼저), FORWARD = 옛 사전으로 새 책 읽기(작가=프로듀서 먼저).

```mermaid
flowchart LR
  P["프로듀서 v2"] -- "등록 요청" --> SR{"호환성 검사<br/>(subject 단위)"}
  SR -- "통과 → 새 ID" --> P
  SR -- "실패 → 409" --> X["등록 거부"]
```

| 모드 | 검사 | 허용 변경(Avro) | 먼저 배포 |
|---|---|---|---|
| BACKWARD (기본) | 새 스키마로 옛 데이터 읽기 | 필드 삭제, default 있는 필드 추가 | 컨슈머 |
| FORWARD | 옛 스키마로 새 데이터 읽기 | 필드 추가, default 있는 필드 삭제 | 프로듀서 |
| FULL | 둘 다 | default 있는 필드만 추가·삭제 | 순서 무관 |
| NONE | 검사 없음 | 무엇이든 | — |
| *_TRANSITIVE | 직전 1개가 아니라 **모든 이전 버전**과 검사 | | |

| 설정 | 기본값 | 메모 |
|---|---|---|
| schema.compatibility.level (레지스트리 서버) | backward | subject별로 `PUT /config/<subject>` |
| key.subject.name.strategy / value.subject.name.strategy (직렬화기) | TopicNameStrategy | `<topic>-key` / `<topic>-value` |
| RecordNameStrategy / TopicRecordNameStrategy | — | 한 토픽 여러 이벤트 타입 |

**시험 함정**
- BACKWARD에서 default 없는 필드 추가 → 거부, 필드 삭제 → 허용. FORWARD는 거울상.
- 직전 버전과만 호환돼도 v1 데이터를 못 읽을 수 있음 → 긴 리플레이 토픽은 TRANSITIVE.

**실무 연결**
- Debezium: NULL 허용 컬럼 추가 → `default: null`로 BACKWARD 통과. NOT NULL·기본값 없는 컬럼 추가 → 등록 거부로 태스크 실패 가능. subject는 `서버.스키마.테이블-value`.

**내가 헷갈렸던 점**
- (D0 저녁) BACKWARD에서 필드 추가 시 default 필요 → D5·D19에서 연속 정답으로 약점 해제.

학습자료: [D19 Schema Registry 심화](../../lessons/kafka/D19-schema-registry.md)

## 15. client.id

**한 줄 정의**: 브로커 로그·메트릭·**쿼터**에서 클라이언트를 식별하는 문자열.

**동작 원리**
- 비워 두면 `producer-1` 식으로 자동 생성. 같은 client.id를 쓰는 인스턴스들은 client.id 쿼터를 **공유**한다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| client.id | "" | 비우면 producer-N 자동 |

**시험 함정**
- 로그·메트릭·client-id 쿼터용 이름 → `client.id`(group.id·transactional.id와 구분).

**실무 연결**
- MSK 브로커 메트릭에서 어느 커넥터/앱인지 구분하려면 의미 있는 client.id를 준다.

**내가 헷갈렸던 점**
- 이름은 맞혔으나 "빈 값이면 producer-N 자동 생성"을 누락(D5 보너스, 부분 정답).

## 16. 소켓 버퍼

**한 줄 정의**: `send.buffer.bytes`/`receive.buffer.bytes`는 OS 커널의 TCP 소켓 버퍼(SO_SNDBUF/SO_RCVBUF) 크기다.

**비유**: 회선은 제한속도, 버퍼는 통행 허가증. 처리량 ≈ min(회선 대역폭, 버퍼 ÷ RTT).

**동작 원리**
- Sender 다음 층. TCP ACK 전 사본을 보관하고 확인이 오면 비운다. RTT가 길면 확인이 늦게 와서 버퍼가 차고 전송이 멈춘다 → 필요한 버퍼 ≈ 대역폭 × RTT(BDP).
- 크로스 리전처럼 지연이 큰 링크에서 키운다. `-1`이면 OS 기본값.
- batch.size가 소켓 버퍼보다 커도 나눠 쓰므로 문제없다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| send.buffer.bytes (프로듀서) | 131072 (128KB) | -1 = OS 기본 |
| receive.buffer.bytes (프로듀서) | 32768 (32KB) | |
| receive.buffer.bytes (컨슈머) | 65536 (64KB) | |

**시험 함정**
- 서울 → us-east-1(RTT 180ms) 처리량 저하, TCP 층 설정 → send/receive.buffer.bytes.

**실무 연결**
- 서울 앱이 us-east-1 클러스터로 보내는 식의 크로스 리전 전송에서 체감한다. 같은 리전 MSK 안에서는 기본값으로 충분한 편이다.

**내가 헷갈렸던 점**
- "관이 빈다", "Sender까지 간 건가" 등으로 4회 재설명을 들은 뒤 스스로 정리: 버퍼에 수신 확인 전 사본을 보관하고, 확인이 오면 비우며, 회선 한도 안에서 버퍼가 클수록 계속 보낼 수 있다.

## 17. 쿼터와 스로틀링

**한 줄 정의**: 브로커가 클라이언트별 사용량을 제한하며, 넘으면 에러 대신 **응답을 지연(throttle)**시킨다.

**비유**: 고속도로 하이패스 차선 제한.

**동작 원리**
- 종류: `producer_byte_rate`, `consumer_byte_rate`, `request_percentage`, `controller_mutation_rate`. 대상: user(principal), client-id, (user, client-id) 조합. 기본은 무제한.
- 동적 설정(재시작 불필요), **브로커별** 적용: `kafka-configs.sh --alter --add-config 'producer_byte_rate=1048576' --entity-type clients --entity-name app-1`
- 위반 시(KIP-219): 브로커가 응답에 throttle time을 담아 바로 보내고, 클라이언트는 그 시간만큼 해당 브로커로 보내기를 멈춘다.
- 확인 지표: 프로듀서 `produce-throttle-time-avg/max`, 컨슈머 `fetch-throttle-time-avg/max`.

**시험 함정**
- "쿼터 초과 시 프로듀서가 보는 것" → 에러가 아니라 느려짐(throttle) + throttle-time 지표 증가.

**실무 연결**
- 같은 client.id를 여러 커넥터 태스크가 쓰면 쿼터를 나눠 먹는다(15장).

## 복습에서 새로 헷갈린 점

- (D20 저녁 복습) FULL 모드에서 'default 없는 필드 추가'를 허용으로 고름 → FULL = BACKWARD+FORWARD라 **default 있는 필드의 추가·삭제만** 허용. default 없는 필드 추가는 새 스키마로 옛 데이터를 못 읽어 BACKWARD 위반.

- (D25 모의고사 Q12) "기본 설정 재시도 → in-flight=1 아니면 중복 가능"으로 ❌ → 3.0+는 **enable.idempotence=true·acks=all이 기본**이라 중복 없음, in-flight ≤ 5까지 순서도 안전. in-flight=1은 멱등 없던 시절 해법.
- (D25 오답 해설 질문) "바이트가 뭐냐" → 1바이트=0~255 숫자 하나, 글자·숫자·사진 모두 바이트 줄. 카프카는 바이트만 저장, 해석은 Serializer/Deserializer 약속. JSON은 글자만 담으니 날 바이트는 base64로(REST Proxy binary 형식).
- (D25 질문) "헤더"는 3종: 요청 헤더(api_key 등) / 배치 헤더(PID·epoch·baseSequence — 멱등 중복 판정은 여기) / Record Headers(개발자가 붙이는 메타데이터).
- (D28 아침 복습) null 키 파티션 선택을 레코드별 round-robin으로 고름 → 4.x 기본은 내장 adaptive sticky(배치 하나 채우고 다음 파티션). round-robin은 2.3 이전 동작이거나 `RoundRobinPartitioner`를 직접 지정할 때.

## 관련 노트

- [01 카프카 기본 개념](01-kafka-basics.md)
- [02 브로커·토픽·KRaft](02-broker-topic-kraft.md)
- [04 컨슈머](04-consumer.md)
- [06 내부 구조](06-internals.md)
- [07 신뢰성](07-reliability.md)
- [08 Exactly-Once·트랜잭션](08-exactly-once.md)
- [09 Kafka Connect](09-connect.md)

## 출처

- Kafka 4.0 Producer Configs: https://kafka.apache.org/40/configuration/producer-configs/
- Kafka 4.0 Topic Configs: https://kafka.apache.org/40/configuration/topic-configs/
- Kafka 4.0 Broker Configs: https://kafka.apache.org/40/configuration/broker-configs/
- Confluent Producer Configuration Reference: https://docs.confluent.io/platform/8.0/installation/configuration/producer-configs.html
- Confluent Platform 8.1 Producer: https://docs.confluent.io/platform/8.1/clients/producer.html
- Producer monitoring metrics: https://kafka.apache.org/documentation/#producer_monitoring
- ProducerInterceptor javadoc: https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/producer/ProducerInterceptor.html
- KIP-98 (멱등 프로듀서, PID·시퀀스): https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging
- KIP-679 (3.0 기본 멱등성·acks=all): https://cwiki.apache.org/confluence/display/KAFKA/KIP-679%3A+Producer+will+enable+the+strongest+delivery+guarantee+by+default
- KIP-1030 (linger.ms 5ms): https://cwiki.apache.org/confluence/display/KAFKA/KIP-1030%3A+Change+constraints+and+default+values+for+various+configurations
- KIP-390 (압축 레벨): https://cwiki.apache.org/confluence/display/KAFKA/KIP-390%3A+Support+Compression+Level
- KIP-794 Strictly Uniform Sticky Partitioner: https://cwiki.apache.org/confluence/spaces/KAFKA/pages/191336857/KIP-794+Strictly+Uniform+Sticky+Partitioner
- Confluent blog, sticky partitioner (KIP-480): https://www.confluent.io/blog/apache-kafka-producer-improvements-sticky-partitioner/
- partitioner.ignore.keys: https://kafka-options-explorer.conduktor.io/config/partitioner-ignore-keys/
- partitioner.adaptive.partitioning.enable: https://kafka-options-explorer.conduktor.io/config/partitioner-adaptive-partitioning-enable/
- KIP-135 (컴팩션 토픽 null 키): https://cwiki.apache.org/confluence/display/KAFKA/KIP-135+%3A+Send+of+null+key+to+a+compacted+topic+should+throw+non-retriable+error+back+to+user
- INVALID_RECORD: https://kafka-options-explorer.conduktor.io/error/INVALID_RECORD/
- Quotas: https://kafka.apache.org/documentation/#design_quotas
- KIP-219 (throttle 동작): https://cwiki.apache.org/confluence/display/KAFKA/KIP-219+-+Improve+quota+communication
- Schema Registry wire format: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format
- Avro serializer configs (auto.register.schemas): https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/serdes-avro.html

## 내가 헷갈렸던 점 (모의고사·복습)

- (D33 저녁 모의 Q7) 없는 토픽에 send() → 즉시 예외가 아니라 메타데이터를 기다리며 max.block.ms(60s) 블록 후 TimeoutException('not present in metadata'). 버퍼(RecordAccumulator)에 들어가기 전 단계. 콜백으로 오는 'Expiring … since batch creation'은 delivery.timeout.ms.
- (D33 저녁 복습 Q32) 같은 키 헤더 2개 → 둘 다 남음(순서 있는 리스트), lastHeader()는 두 번째.
- (D38 저녁 복습 Q31·변형 V9) ProducerRecord에 partition을 직접 적으면 partitioner.class가 있어도 파티셔너는 호출조차 안 됨(KafkaProducer.partition()이 record.partition()부터 확인). 순서: 손으로 쓴 주소 > 분류기(커스텀) > 우편번호(키 해시) > 아무 칸(sticky). 재도전 R1 ✅
