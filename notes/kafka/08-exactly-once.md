---
title: 정확히 한 번(Exactly-Once Semantics) 개념 노트
chapter: "8장 Exactly-Once Semantics"
days: [D13, D14]
updated: 2026-12-05
---

# 8장 정확히 한 번 (Exactly-Once Semantics)

## 개요

멱등 프로듀서(PID + 시퀀스)는 **클라이언트 안에서 재시도할 때 생기는 중복**만 막는다. 프로듀서가 재시작하거나 앱이 `send()`를 두 번 부르면 막지 못한다. 트랜잭션은 read-process-write 앱에서 **출력 토픽 쓰기와 입력 오프셋 커밋을 한 덩어리로** 묶어서, 둘 다 반영되거나 둘 다 취소되게 한다. 범위는 **카프카에서 카프카로 가는 흐름**뿐이다. 프로듀서 쪽 설정은 고정된 `transactional.id`이고, 같은 id로 다시 시작하면 epoch가 올라가 옛 인스턴스(좀비)가 막힌다. 컨슈머 쪽은 `isolation.level=read_committed`로 LSO까지만 읽는다. 브로커 쪽은 트랜잭션 코디네이터가 `__transaction_state`에 진행 상황을 적고 2단계 커밋으로 각 파티션에 마커를 남긴다. Streams에서는 `processing.guarantee=exactly_once_v2` 설정 하나로 이 과정 전체를 대신 처리한다.
**외울 한 줄**: 멱등성 = 재시도 중복만 / 트랜잭션 = 쓰기와 오프셋을 한 묶음으로(카프카 안에서만) / 읽는 쪽은 read_committed.

## 그림으로 보기

```mermaid
sequenceDiagram
  participant P as 트랜잭셔널 프로듀서
  participant TC as 트랜잭션 코디네이터
  participant OUT as 출력 토픽 파티션
  participant CO as __consumer_offsets
  P->>TC: initTransactions (transactional.id → PID, epoch+1)
  P->>TC: beginTransaction / 파티션 등록
  P->>OUT: send (아직 미확정)
  P->>TC: sendOffsetsToTransaction
  TC->>CO: 오프셋 (트랜잭션 일부)
  P->>TC: commitTransaction
  TC->>TC: __transaction_state에 PREPARE_COMMIT
  TC->>OUT: COMMIT 마커
  TC->>CO: COMMIT 마커
  Note over OUT: read_committed 컨슈머는<br/>마커가 찍혀야(LSO 이동) 읽음
```

## 목차

1. [멱등 프로듀서의 한계](#1-멱등-프로듀서의-한계)
2. [왜 트랜잭션이 필요한가 — read-process-write](#2-왜-트랜잭션이-필요한가--read-process-write)
3. [transactional.id와 좀비 펜싱(epoch)](#3-transactionalid와-좀비-펜싱epoch)
4. [트랜잭션 API 흐름](#4-트랜잭션-api-흐름)
5. [isolation.level과 LSO](#5-isolationlevel과-lso)
6. [트랜잭션 코디네이터와 __transaction_state](#6-트랜잭션-코디네이터와-__transaction_state)
7. [2단계 커밋과 컨트롤 마커](#7-2단계-커밋과-컨트롤-마커)
8. [성능과 한계](#8-성능과-한계)
9. [Kafka 4.x에서 달라진 점 (KIP-447, KIP-890)](#9-kafka-4x에서-달라진-점-kip-447-kip-890)
10. [Kafka Streams의 정확히 한 번 (exactly_once_v2)](#10-kafka-streams의-정확히-한-번-exactly_once_v2)

## 코드 한눈에: 트랜잭션 read-process-write 루프

```java
// 프로듀서: transactional.id만 주면 멱등성 자동 on
p.put("transactional.id", "orders-enricher-0");   // 고정 이름(재시작해도 같게)
// 컨슈머: 오프셋은 직접 커밋하지 않음 + 커밋된 것만 읽기
c.put("enable.auto.commit", "false");
c.put("isolation.level", "read_committed");

producer.initTransactions();                       // 시작 시 1번: 코디네이터 찾기 + epoch+1(펜싱)
while (true) {
  ConsumerRecords<String,String> recs = consumer.poll(Duration.ofMillis(500));
  if (recs.isEmpty()) continue;
  producer.beginTransaction();
  try {
    Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
    for (ConsumerRecord<String,String> r : recs) {
      producer.send(new ProducerRecord<>("out", r.key(), transform(r.value())));
      offsets.put(new TopicPartition(r.topic(), r.partition()),
                  new OffsetAndMetadata(r.offset() + 1));   // 다음에 읽을 위치
    }
    producer.sendOffsetsToTransaction(offsets, consumer.groupMetadata()); // 오프셋도 같은 묶음에
    producer.commitTransaction();                  // 확정은 마지막에 한 번
  } catch (ProducerFencedException e) {
    producer.close(); break;                       // 치명적: 내가 좀비 → 종료
  } catch (KafkaException e) {
    producer.abortTransaction();                   // 일반 에러: 취소 후 재시도
  }
}
```

> 요령: "보내고(send) 오프셋도 보내고(sendOffsets) 확정은 마지막에 한 번(commit)."

## 1. 멱등 프로듀서의 한계

**한 줄 정의**: 브로커가 (PID, 파티션)별 시퀀스 번호를 보고 **클라이언트 재시도로 생긴 중복**만 버리는 기능이다.

**비유**: 택배 송장 번호. 같은 송장 번호가 또 오면 창고(브로커)가 "이미 받았어요" 하고 버린다. 하지만 **기사가 바뀌면(프로듀서 재시작 → 새 PID) 송장 번호도 처음부터 다시 매겨져서** 중복을 알아보지 못한다. (식당 비유: 같은 서버가 받은 재주문은 걸러 내지만, 서버가 교대하면 번호가 리셋된다.)

**동작 원리**
- 프로듀서는 시작할 때 PID(Producer ID)와 epoch를 받고, 파티션마다 배치에 시퀀스 번호를 붙인다.
- 브로커는 파티션별로 마지막 시퀀스를 기억한다. 이미 받은 번호는 버리고, 번호가 건너뛰면 `OutOfOrderSequenceException`을 낸다.
- **막지 못하는 경우 3가지**
  1. 프로듀서 재시작: 새 PID를 받으므로 재시작 전후 중복을 걸러 내지 못한다.
  2. 범위 밖: 보장 범위는 파티션 하나와 프로듀서 세션 하나다. 여러 파티션을 원자적으로 쓰지 못한다.
  3. 앱이 `send()`를 두 번 부른 경우: 시퀀스가 다른 두 레코드가 되므로 둘 다 저장된다.
- 멱등성을 켜 두면 in-flight 요청이 5개 이하일 때 파티션 안 순서도 지켜진다.
- 흔적: `kafka-dump-log.sh`로 보면 배치마다 `producerId / producerEpoch / baseSequence`가 찍혀 있다. 같은 내용인데 producerId가 다르면 재시작 때문에 생긴 중복이다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `enable.idempotence` | true (3.0+) | 충돌 설정만 넣으면 조용히 OFF, 명시 true+충돌이면 ConfigException |
| `acks` | all (3.0+) | 멱등성 조건 |
| `max.in.flight.requests.per.connection` | 5 | 멱등성은 ≤5에서 순서 보장 |
| `producer.id.expiration.ms` (브로커) | 86400000 (1일) | 멱등 프로듀서 PID 상태 만료 (KIP-854) |

**시험 함정**
- "prevents duplicates due to retries" → 멱등성. "atomic writes across multiple partitions", "read-process-write" → 트랜잭션.
- 멱등 프로듀서가 ack를 받기 전에 죽고, 재시작 후 같은 레코드를 다시 보내면? 두 번 저장될 수 있다(새 PID).
- 앱 버그로 같은 레코드를 `send()` 두 번 → 2건이 저장된다.

**실무 연결**
- Debezium 커넥터 재시작 뒤 생기는 중복은 멱등성 범위 밖이다. 다운스트림(Iceberg sink 등)은 upsert나 멱등 쓰기로 받아야 한다.

**내가 헷갈렸던 점**
- ❌ 진단(D0)에서 멱등 프로듀서의 보장 범위를 트랜잭션과 섞었다. → ✅ 멱등성 = 파티션 하나 + 세션 하나에서 생긴 **재시도 중복**만. 여러 파티션을 묶는 건 트랜잭션이다.
- ❓ "enable.idempotence로 안 되는 이슈가 중복 send 때문?" → ✅ 맞다. 멱등성은 클라이언트 **내부 재시도**만 걸러 낸다. 앱이 다시 `send()`하면 같은 세션에서는 새 시퀀스가 붙고, 재시작 후에는 새 PID가 붙어서 걸러 내지 못한다.
- ❌ 앱 재시작 뒤 재전송, `send()` 두 번 호출을 브로커가 걸러 준다고 답했다(D47). → ✅ 막는 건 ack를 못 받은 프로듀서가 **스스로 다시 보낼 때**뿐이다(PID와 시퀀스가 그대로).

## 2. 왜 트랜잭션이 필요한가 — read-process-write

**한 줄 정의**: 트랜잭션은 **여러 파티션 쓰기와 컨슈머 오프셋 커밋**을 원자적으로 묶어, 모두 반영되거나 모두 취소되게 한다.

**비유**: 은행 이체. "A에서 빼기"와 "B에 넣기"는 둘 다 되거나 둘 다 안 되어야 한다. 또는 묶음 배송: 상자 3개를 서로 다른 집 3곳에 보내되, 하나라도 실패하면 이미 도착한 상자에도 "취소" 스티커가 붙는다. (식당 비유: 음식을 내보내는 일과 주문서에 도장 찍는 일을 한 번에 처리한다.)

**동작 원리**
- read-process-write: 입력 토픽 읽기 → 처리 → 출력 토픽 쓰기 → 입력 오프셋 커밋.
- 트랜잭션이 없으면 출력은 썼는데 오프셋을 커밋하기 전에 죽는 경우가 생긴다. 재시작하면 같은 레코드를 다시 처리하므로 **출력이 중복**된다.
- 트랜잭션은 출력 쓰기와 오프셋 커밋(`sendOffsetsToTransaction`)을 하나의 묶음으로 만들어, 둘 다 커밋되거나 둘 다 abort되게 한다.
- **범위는 카프카에서 카프카로 가는 흐름뿐이다.** 외부 DB·이메일 같은 부수 효과는 트랜잭션에 들어가지 않는다.
- 보내는 쪽과 읽는 쪽이 **둘 다** 맞춰야 한다. 프로듀서만 트랜잭션을 쓰고 컨슈머가 기본값이면 abort된 메시지도 읽힌다. 프로듀서가 일반 프로듀서면 컨슈머만 read_committed여도 걸러 낼 묶음이 없다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `transactional.id` (프로듀서) | null | 넣어야 트랜잭션 프로듀서가 됨 |
| `enable.auto.commit` (컨슈머) | true | 트랜잭션 앱은 false로 (오프셋은 프로듀서가 커밋) |
| `isolation.level` (컨슈머) | read_uncommitted | 읽는 쪽은 read_committed |

**시험 함정**
- "트랜잭션이면 외부 DB까지 정확히 한 번" → ❌. 카프카 트랜잭션을 abort해도 PostgreSQL에 넣은 행은 그대로 남는다.
- 외부 시스템 쪽 해결책은 멱등 upsert(키 기반)이거나, 오프셋을 DB에 같이 저장하는 방식이다.
- 커밋 시점과 시멘틱: 처리 **전** 커밋 = at-most-once(유실 가능), 처리 **후** 커밋 = at-least-once(중복 가능 → 멱등 처리).

**실무 연결**
- Iceberg sink는 카프카 밖에 쓰므로 카프카 트랜잭션으로는 EOS가 되지 않는다. 커넥터가 외부 커밋과 오프셋을 함께 저장하는 자체 방식(커밋 코디네이터·control 토픽)으로 해결한다.
- Debezium 소스의 exactly-once(`exactly.once.support`)는 내부적으로 트랜잭션 프로듀서를 쓴다. Iceberg sink가 이 토픽을 read_committed로 읽지 않으면 롤백된 이벤트가 섞일 수 있다.

**내가 헷갈렸던 점**
- ❌ 진단(D0 저녁)에서 read-process-write의 오프셋 커밋도 트랜잭션에 넣어야 한다는 점을 놓쳤다. → ✅ 오프셋을 따로 커밋하면 "출력은 커밋됐는데 오프셋 커밋 전에 죽는" 틈이 생긴다. 오프셋도 같은 트랜잭션에 넣고, auto commit은 끈다.
- ❓ "보내는 쪽도 트랜잭션으로 보내야 하나?" → ✅ 그렇다. 프로듀서에 `transactional.id`가 있어야 마커가 생기고, 그래야 read_committed가 걸러 낼 수 있다.
- ❌ poll → commitSync → process 순서에서 크래시가 나는 경우를 "아무 시멘틱 아님"이라고 답했다. → ✅ **at-most-once**(처리 전에 커밋했으므로 유실)이다.

## 3. transactional.id와 좀비 펜싱(epoch)

**한 줄 정의**: `transactional.id`는 **내가 직접 적는 고정 이름**이다. 같은 이름으로 다시 등록할 때마다 epoch가 올라가서, 옛 인스턴스(좀비)의 요청은 거부된다.

**비유**: 가게 자물쇠 교체. 새 점장이 오면 자물쇠 번호(epoch)를 올리므로, 옛 점장(좀비)이 가진 열쇠로는 문이 열리지 않는다. 다른 비유로 차량 번호판(transactional.id)과 등록 버전(epoch)이 있다. 번호판은 그대로 두고, 코디네이터에 다시 등록할 때마다 버전이 +1 된다. 사원증 번호가 같아도 재발급 차수가 낮으면 출입이 막히는 것과 같다.

**동작 원리**
- `transactional.id`를 설정해야 트랜잭션을 쓸 수 있고, 설정하면 멱등성이 자동으로 켜진다.
- `initTransactions()`를 부르면 코디네이터가 같은 id의 **epoch를 +1** 하고 PID를 돌려준다. 끝나지 않은 이전 트랜잭션은 abort되거나 마무리된다.
- epoch가 낮은 옛 인스턴스가 쓰거나 커밋하려 하면 `ProducerFencedException`이 난다.
- 실제 순서 예: 파드 A가 epoch 0으로 동작 → A가 긴 GC로 멈춤 → 같은 id로 파드 B가 시작해 epoch 1 → 깨어난 A가 커밋하려다 `ProducerFencedException`.
- **transactional.id와 PID 비교**

| | transactional.id | PID (+epoch) |
|---|---|---|
| 누가 정하나 | 사용자가 설정 | 코디네이터(브로커)가 발급 |
| 재시작하면 | **그대로** (같아야 함) | PID는 새로 받고, epoch는 +1 |
| 용도 | 좀비 펜싱, 트랜잭션 복구의 기준 | 멱등성 시퀀스, 세대 구분(epoch) |

- 이름 짓는 규칙: **동시에 살아 있는 인스턴스끼리는 다르게, 같은 자리를 이어받는 재시작은 같게.** K8s라면 StatefulSet 파드 이름(-0, -1, -2)을 쓰면 된다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `transactional.id` (프로듀서) | null | 고정 이름. 설정 시 멱등성 자동 on |
| `enable.idempotence` | true (3.0+) | transactional.id와 함께 false를 명시하면 ConfigException |

**시험 함정**
- `transactional.id` + `enable.idempotence=false`를 명시하면 프로듀서를 만들 때 **ConfigException**이 난다.
- `ProducerFencedException`은 **치명적(fatal)** 에러다. 프로듀서를 `close()`하고 종료하거나 새로 만든다. abort 후 재시도하면 안 된다(이미 더 높은 epoch의 인스턴스가 있다는 뜻). 일반 `KafkaException`이면 `abortTransaction()` 후 재시도한다.
- 인스턴스마다 랜덤 UUID를 id로 쓰면 재시작 후 펜싱이 안 되고, 코디네이터에 쓰지 않는 id가 쌓인다(7일 뒤 만료).
- `transactional.id`는 **프로듀서** 설정이다. 컨슈머는 group.id와 groupMetadata를 쓴다.

**실무 연결**
- 트랜잭션 프로듀서에 필요한 ACL은 Topic WRITE + **TransactionalId WRITE**다. read-process-write라면 Group READ도 필요하다.

**내가 헷갈렸던 점**
- ❓ "transactional.id??" (정체가 뭔지) → ✅ 내가 적는 고정 문자열이다. PID는 브로커가 발급하고 재시작마다 바뀐다(위 비교표).
- ❌ "transactional.id = 트랜잭션 유효 단위, PID = 프로듀서 간 세대 구분"이라고 답했다(부분 정답). → ✅ 핵심은 **누가 정하나**(사용자 vs 브로커)와 **재시작해도 유지되나**다. 세대를 구분하는 건 PID가 아니라 **epoch**다.
- ❓ "번호판/epoch 비유가 이해 안 됨" → ✅ 위의 실제 순서(epoch 0 → GC로 멈춤 → 새 파드가 epoch 1 → 좀비 거부)로 이해하면 된다.
- ❓ "파드마다 id를 다르게?" → ✅ 동시에 살아 있는 파드끼리는 다르게, 재시작은 같게 한다.

## 4. 트랜잭션 API 흐름

**한 줄 정의**: `initTransactions` → { `beginTransaction` → `send`… → `sendOffsetsToTransaction` → `commitTransaction` } 순서이고, 실패하면 `abortTransaction`을 부른다.

**비유**: 주문 환산 앱의 0~6단계(D13 점심). 입력을 읽고, 처리하고, 결과를 내보내고, "어디까지 읽었는지(책갈피)"도 같은 봉투에 넣은 다음, 마지막에 봉투를 한 번 봉인(commit)한다.

**동작 원리**
- `initTransactions()`: 시작할 때 **1번**만 부른다. 코디네이터를 찾고, PID를 받고, epoch를 올린다.
- `beginTransaction()`: 클라이언트 안의 상태만 바꾼다(브로커 요청 없음).
- `send()`: 여러 토픽·파티션에 쓸 수 있다.
- `sendOffsetsToTransaction(offsets, consumer.groupMetadata())`: 컨슈머 오프셋을 **프로듀서가** 트랜잭션 안에서 커밋한다. offsets는 `Map<TopicPartition, OffsetAndMetadata>`이고 값은 마지막으로 처리한 오프셋 + 1이다.
- `commitTransaction()`: 이 시점에 실제로 확정된다. 에러가 나면 `abortTransaction()`.
- 컨슈머는 `enable.auto.commit=false`로 두고, `consumer.commitSync()`를 부르지 않는다.
- 트랜잭션이 `transaction.timeout.ms` 안에 끝나지 않으면 코디네이터가 abort한다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `transaction.timeout.ms` (프로듀서) | 60000 | 이 안에 commit하지 않으면 코디네이터가 abort |
| `transaction.max.timeout.ms` (브로커) | 900000 (15분) | 프로듀서 값이 이보다 크면 initTransactions 실패 |
| `enable.auto.commit` (컨슈머) | true | 트랜잭션 앱은 false |

**시험 함정**
- 오프셋 커밋은 `consumer.commitSync()`가 아니라 `producer.sendOffsetsToTransaction(...)`으로 한다. 순서도 `commitTransaction()` **전**이다.
- `transaction.timeout.ms=1800000`(30분)처럼 브로커 상한 15분을 넘기면 `initTransactions()`에서 `InvalidTxnTimeoutException`이 난다. 브로커가 조용히 깎아 주지 않는다.

**실무 연결**
- Streams와 Connect(EOS 소스)는 이 API를 대신 불러 준다. 직접 짜는 경우는 주로 커스텀 consume-transform-produce 서비스(K8s 파드)다.

**내가 헷갈렸던 점**
- ❌ 주관식으로 `sendOffsetsToTransaction(offsets, consumer.groupMetadata())`를 쓰지 못했다(D13 점심). → ✅ 이름은 "send + Offsets + To + Transaction"을 그대로 읽으면 된다. 짝은 `consumer.groupMetadata()`다.
- ❌ 이름을 `commitOffsetToTransaction`이라고 썼다(D13 저녁, 인자는 맞음). → ✅ 오프셋은 **보내기만(send)** 하고, 확정은 마지막 `commitTransaction()` 한 번이다.

## 5. isolation.level과 LSO

**한 줄 정의**: 컨슈머 `isolation.level`의 기본값은 `read_uncommitted`다. `read_committed`로 바꾸면 **LSO(Last Stable Offset)** 직전까지만 읽고, abort된 레코드는 건너뛴다.

**비유**: 공사 중 펜스. read_committed 컨슈머는 펜스(아직 끝나지 않은 트랜잭션) 앞에서 멈춘다. 다른 비유로, 받는 사람의 습관이 있다. read_uncommitted는 "취소" 스티커가 붙은 상자도 뜯어 보고, read_committed는 확정된 상자만 뜯는다. (식당 비유: 완성된 접시만 손님에게 낸다.)

**동작 원리**
- **LSO** = 아직 끝나지 않은 가장 이른 트랜잭션의 첫 오프셋이다. 열린 트랜잭션이 없으면 HW와 같다.
- 세 오프셋의 관계는 **LSO ≤ HW ≤ LEO**다.
  - LEO(Log End Offset): 다음에 쓸 위치.
  - HW(High Watermark): ISR 전원이 가진 지점. 일반(read_uncommitted) 컨슈머는 HW 직전까지 읽는다.
  - LSO: read_committed 컨슈머가 읽을 수 있는 한계.
- 열린 트랜잭션이 오래 지속되면 LSO가 멈춘다. 그동안 HW는 계속 앞으로 가므로 read_committed 컨슈머의 lag만 쌓인다.
- read_committed 컨슈머는 abort된 레코드와 마커를 내부에서 걸러 내고 앱에는 넘기지 않는다.

```
오프셋:  ... 97  98  99 | 100 101 102 ... 149 | 150 151 152 | (153)
              커밋 완료   | 열린 트랜잭션 T 시작 → | HW 이후(ISR 미복제)|
                          ^                     ^             ^
                         LSO=100               HW=150        LEO=153

read_uncommitted 컨슈머 → 149까지 읽음 (HW 직전, T의 레코드 포함)
read_committed   컨슈머 → 99까지 읽음  (LSO 직전, T가 끝나야 전진)
```

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `isolation.level` (컨슈머) | read_uncommitted | read_committed = LSO까지, abort된 것 숨김 |
| `transaction.timeout.ms` (프로듀서) | 60000 | 열린 트랜잭션이 LSO를 붙잡는 최대 시간을 정함 |

**시험 함정**
- 기본값은 **read_uncommitted**다. 프로듀서가 3건을 쓰고 abort해도, 기본 컨슈머는 3건을 모두 본다.
- read_committed가 읽을 수 있는 한계는 HW도 LEO도 아니고 **LSO**다. 예: HW=150이고 열린 트랜잭션이 100에서 시작했다면 99까지 읽는다.
- read_committed 컨슈머만 lag가 늘고 HW는 계속 앞으로 간다면? 오래 열려 있는 트랜잭션이 LSO를 붙잡고 있는 것이다(`fetch.min.bytes`나 ISR 문제가 아니다).

**실무 연결**
- Debezium EOS 소스 토픽을 읽는 Iceberg sink나 다른 컨슈머는 `isolation.level=read_committed`를 명시해야 한다.
- MSK에서 read_committed 컨슈머 lag만 튀면 hanging transaction을 의심한다(→ 9절 kafka-transactions.sh).

**내가 헷갈렸던 점**
- ❌ 진단(D0)에서 isolation.level 기본값을 틀렸다. → ✅ read_uncommitted다. (D5 저녁·D13 점심 연속 정답으로 약점 해소)
- ❌ read_committed의 읽기 한계를 **LEO**라고 답했고(D1 저녁), D5 저녁에도 LSO를 떠올리지 못했다. → ✅ LSO다. 순서는 LSO ≤ HW ≤ LEO로 외운다. (D13 저녁 offset 99 문제를 맞혀 약점 해소)
- ❓ LSO / LEO / High Watermark라는 이름의 뜻 → ✅ **L**ast **S**table = 마지막으로 "안정된(트랜잭션이 끝난)" 지점, Log **E**nd = 로그 끝, High Watermark = 모두가 받은 수위선.

## 6. 트랜잭션 코디네이터와 __transaction_state

**한 줄 정의**: `transactional.id`를 해시해 고른 `__transaction_state` 파티션의 **리더 브로커**가 그 프로듀서의 트랜잭션 코디네이터가 된다.

**비유**: 은행 이체를 맡는 **담당 창구 직원**과 **업무 일지**. 손님(transactional.id)마다 담당 창구가 정해져 있고, 직원은 진행 상황을 일지에 적는다. 직원이 쓰러져도 다른 직원이 일지를 보고 이어 받는다.

**동작 원리**
- 코디네이터 = `hash(transactional.id) % 50`번 `__transaction_state` 파티션의 리더다. 컨슈머 그룹 코디네이터가 `__consumer_offsets`로 정해지는 것과 같은 구조다.
- `initTransactions()` = FindCoordinator → InitProducerId(PID 발급, epoch +1로 펜싱).
- 일지(키 = transactional.id)에 적는 내용: PID, epoch, 상태, 참여 파티션 목록.
- 상태 흐름: Empty → Ongoing → PrepareCommit / PrepareAbort → CompleteCommit / CompleteAbort.
- `__transaction_state`는 **컴팩션 토픽**이다. 결국 키마다 최신 상태만 남는다.
- 오랫동안 쓰지 않은 transactional.id는 `transactional.id.expiration.ms`가 지나면 코디네이터가 삭제한다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `transaction.state.log.num.partitions` (브로커) | 50 | 해시 → 이 토픽 파티션 리더 = 코디네이터 |
| `transaction.state.log.replication.factor` (브로커) | 3 | 브로커 3대 미만이면 트랜잭션 초기화 실패 |
| `transaction.state.log.min.isr` (브로커) | 2 | "50·3·2" = __consumer_offsets와 같은 패턴 |
| `transactional.id.expiration.ms` (브로커) | 604800000 (7일) | 오래 안 쓴 transactional.id 삭제 |

**시험 함정**
- 코디네이터는 "아무 브로커"나 "KRaft active controller"가 아니다. **해시로 고른 `__transaction_state` 파티션의 리더**다.
- 단일 브로커(Docker)에서 `initTransactions()`가 멈추고 타임아웃 나는 이유: `__transaction_state` 기본 RF 3을 만들 수 없기 때문이다. 해결은 `transaction.state.log.replication.factor=1`, `transaction.state.log.min.isr=1`.
- `transactional.id.expiration.ms`(7일, transactional.id)와 `producer.id.expiration.ms`(1일, 멱등 PID)를 헷갈리지 말 것.

**실무 연결**
- MSK는 브로커가 3대 이상이면 기본값 그대로 괜찮다. 2대 클러스터라면 같은 문제가 생긴다.
- 일지를 직접 보는 방법: `kafka-console-consumer.sh --topic __transaction_state --formatter org.apache.kafka.tools.consumer.TransactionLogMessageFormatter` (4.0에서 tools 모듈로 이동).

**내가 헷갈렸던 점**
- ❓ "번호판을 새로 등록한다는데, 어디에?" → ✅ 트랜잭션 코디네이터에 등록한다. `initTransactions()`가 `__transaction_state`에 epoch +1을 기록한다.

## 7. 2단계 커밋과 컨트롤 마커

**한 줄 정의**: 코디네이터가 일지에 **PrepareCommit을 먼저 적고**(이 순간 결과가 확정됨), 그다음 참여한 모든 파티션에 **커밋 마커(컨트롤 레코드)** 를 쓰고, 마지막에 CompleteCommit을 적는다.

**비유**: 결혼식 청첩장 방식. ① 일지에 "결혼 확정(PrepareCommit)"을 적고 → ② 참여한 모든 파티션에 "축 커밋" 도장(마커)을 찍고 → ③ 일지에 "완료(CompleteCommit)"를 적는다. 마커는 **결재 도장**이기도 하다. 도장도 서류철에서 한 칸을 차지하지만 본문은 아니다.

**동작 원리**
- 전체 요청 흐름
  1. `beginTransaction`: 클라이언트 안의 상태만 바뀐다.
  2. 파티션에 처음 쓰기 전에 AddPartitionsToTxn으로 "이 파티션이 참여한다"고 등록한다.
  3. `send`로 레코드를 쓴다.
  4. `sendOffsetsToTransaction`: AddOffsetsToTxn + TxnOffsetCommit. `__consumer_offsets` 파티션도 참여자로 등록된다.
  5. `commitTransaction`(EndTxn): 코디네이터가 PrepareCommit을 기록 → WriteTxnMarkers로 각 파티션 리더에 마커 기록 → CompleteCommit.
- PrepareCommit을 적은 뒤 코디네이터가 죽어도, **새 코디네이터가 일지를 보고 마커 쓰기를 끝낸다.** 트랜잭션은 커밋된다.
- 마커는 오프셋 **한 칸**을 차지하므로 오프셋에 빈칸이 생긴다. 예: committed-1(0), committed-2(1), COMMIT 마커(2), aborted-1(3), ABORT 마커(4).
- read_committed 컨슈머는 마커를 보고 abort된 것을 걸러 내고, 마커 자체는 앱에 넘기지 않는다. 커밋 마커가 써지면 LSO가 앞으로 간다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `transaction.timeout.ms` (프로듀서) | 60000 | 커밋하지 않으면 코디네이터가 abort 마커를 씀 |
| `transaction.state.log.num.partitions` (브로커) | 50 | 일지가 있는 곳 |

**시험 함정**
- "오프셋은 항상 +1씩 연속" → ❌. 트랜잭션 토픽에서는 마커가 칸을 차지한다. 지운 것도 컴팩션한 것도 없는데 100 다음이 102라면, 101은 마커다.
- PrepareCommit을 기록한 뒤 코디네이터가 죽으면? abort되지 않는다. 새 코디네이터가 마무리하고 커밋된다. 프로듀서가 다시 보낼 필요도 없다.
- 마커 확인: `kafka-dump-log.sh --print-data-log` 출력에 `isTransactional: true`, `isControl: true`, `endTxnMarker: COMMIT`이 보인다.

**실무 연결**
- Debezium/Connect 소스의 exactly-once(KIP-618, `exactly.once.source.support`)도 내부적으로 이 트랜잭션을 쓴다. 레코드와 소스 오프셋을 한 트랜잭션으로 묶는다.
- MM2가 오프셋을 그대로 복사하지 않고 번역하는 이유 중 하나도 마커다. 원본과 대상의 오프셋이 달라진다.

**내가 헷갈렸던 점**
- ❌ 커밋 때 각 파티션에 무엇이 기록되는지 묻는 문제에 "Don't know"(D15 저녁). → ✅ **commit marker = control record**다. 오프셋 1칸을 차지하고 앱에는 보이지 않는다. (D16 저녁 "트랜잭션 커밋, 실제 메시지 아님" ✅)

## 8. 성능과 한계

**한 줄 정의**: 트랜잭션 비용은 **메시지 수가 아니라 트랜잭션 수**에 비례한다. 크게 묶으면 처리량이 늘지만 read_committed 지연도 늘어난다.

**비유**: 택배 묶음 배송. 상자를 많이 묶을수록 건당 송장·도장 비용은 줄지만, 받는 사람은 묶음이 다 찰 때까지 기다려야 한다.

**동작 원리**
- 트랜잭션마다 드는 고정 비용: 파티션 등록, 마커 쓰기, 일지 기록. → 트랜잭션 하나에 더 많이 담을수록 효율이 좋아진다.
- 트레이드오프: 트랜잭션이 길면 LSO가 늦게 움직인다. read_committed 쪽 **end-to-end 지연**이 늘고 타임아웃 위험도 커진다. Streams가 EOS에서 커밋 주기를 100ms로 짧게 잡는 이유다.
- 프로듀서 하나에 동시 트랜잭션은 1개뿐이다. 병렬로 돌리려면 프로듀서(=transactional.id)를 여러 개 둔다.
- **한계 정리**
  1. 외부 시스템(DB, 이메일)은 포함되지 않는다.
  2. read_uncommitted 컨슈머에게는 의미가 없다.
  3. 컨슈머가 커밋된 트랜잭션의 일부만 읽을 수 있다(파티션별로 읽고, 리텐션·컴팩션이 있으므로).
  4. 오래 쓰지 않은 transactional.id는 7일 뒤 만료된다.
  5. 응답 없이 열려 있는 트랜잭션은 `transaction.timeout.ms`(60초) 뒤 abort된다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `transaction.timeout.ms` (프로듀서) | 60000 | 길게 잡을수록 LSO가 막힐 수 있는 시간도 김 |
| `transaction.max.timeout.ms` (브로커) | 900000 (15분) | 상한 |
| `commit.interval.ms` (Streams) | 30000 | EOS를 켜면 100 |

**시험 함정**
- "오버헤드를 줄이려면?" → 레코드마다 커밋하지 말고 **더 적게, 더 크게** 묶는다. read_uncommitted로 바꾸는 건 EOS를 포기하는 것이다.
- "트랜잭션은 길수록 좋다?" → ❌. 지연과 타임아웃 위험이 커진다.

**실무 연결**
- Connect EOS 소스의 `transaction.boundary`(기본 poll, poll 한 번 = 트랜잭션 하나)가 바로 이 크기 조절 손잡이다.

## 9. Kafka 4.x에서 달라진 점 (KIP-447, KIP-890)

**한 줄 정의**: KIP-447(2.5+)로 **인스턴스당 transactional.id 하나**면 되고, KIP-890(4.0, Transactions V2)으로 브로커가 트랜잭션마다 epoch를 올려 hanging 트랜잭션을 서버 쪽에서 막는다.

**비유**: 펜싱에 쓰는 신분증 두 개. **번호판** = transactional.id. 프로듀서 신분이고, 재시작한 좀비를 막는다. **배차표 버전** = `consumer.groupMetadata()`. 컨슈머 그룹의 세대 정보이고, 리밸런스로 밀려난 좀비를 막는다. 옛날에는 번호판밖에 없어서 번호판에 구역(입력 파티션) 이름을 붙여 달았다.

**동작 원리**
- **옛 방식(2판 시절)**: 펜싱 수단이 "같은 transactional.id + epoch"뿐이었다. 리밸런스로 입력 파티션이 다른 인스턴스로 넘어가도 좀비를 막으려면 **입력 파티션마다 transactional.id를 하나씩** 둬야 했다. 프로듀서 수가 파티션 수만큼 늘어났다.
- **KIP-447 (2.5+)**: `sendOffsetsToTransaction(offsets, consumer.groupMetadata())`로 그룹 세대(generation)와 멤버 정보를 함께 넘긴다. 오프셋을 커밋할 때 세대가 낡았으면 거부되므로, 리밸런스로 밀려난 좀비가 **그룹 기준으로** 막힌다. → 인스턴스당 id 하나. 예: 입력 파티션 10개, 인스턴스 3개 → transactional.id 3개.
- **KIP-890 (4.0, Transactions V2)**: 서버 쪽 방어다. **트랜잭션마다 epoch를 올려서**, 늦게 도착한 옛 요청이 다음 트랜잭션에 끼어드는 hanging/zombie 문제를 막는다. AddPartitionsToTxn 왕복도 줄어든다. 클라이언트와 브로커가 모두 4.0 이상이면 자동으로 적용된다.
- **운영 도구 `kafka-transactions.sh` (KIP-664, 3.0+)**
  - `list`, `describe --transactional-id <id>`, `describe-producers --topic t --partition p`
  - `find-hanging --broker-id N` → `abort --topic t --partition p --start-offset N`
  - 쓰는 상황: read_committed lag가 줄지 않고 LSO가 멈췄는데 프로듀서는 이미 사라진 경우, 즉 **hanging transaction**이다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `transactional.id` (프로듀서) | null | KIP-447 이후 인스턴스당 1개 |
| `isolation.level` (컨슈머) | read_uncommitted | hanging이면 read_committed 쪽만 멈춤 |

**시험 함정**
- `sendOffsetsToTransaction`의 두 번째 인자는 transactional.id도, client.id도, groupId 문자열도 아니다. **`consumer.groupMetadata()`(ConsumerGroupMetadata)** 다.
- "파티션마다 transactional.id 하나"는 옛 패턴이다. 2.5+ 기준 정답은 인스턴스당 하나다.
- KIP-890이 hanging을 예방해 주지만, `find-hanging` / `abort` 도구는 여전히 시험과 운영에 필요한 지식이다.

**실무 연결**
- MSK에서 read_committed 컨슈머 lag만 줄지 않고 LSO가 멈춰 있으면, 먼저 `kafka-transactions.sh find-hanging`부터 돌려 본다.

**내가 헷갈렸던 점**
- ❌ "KIP-447 이후 두 번째 인자로 무엇을 넘기고, 왜 인스턴스당 id 하나로 충분한가"를 이해하지 못했다(D14 아침, "다시 쉽게" 3회). → ✅ 그룹 세대를 넘기면 **리밸런스 좀비는 그룹 코디네이터가** 막아 준다. 그래서 transactional.id는 재시작 좀비만 막으면 되고, 인스턴스당 하나면 충분하다. (D15 저녁 객관식 ✅)
- ❌ KIP-890의 목적을 몰랐다(D19 저녁 복습). → ✅ **트랜잭션이 끝날 때마다 epoch+1** → 늦게 도착한 옛 트랜잭션 요청은 epoch가 낡아 거부된다 = hanging 트랜잭션 서버 쪽 방어. "인스턴스당 transactional.id 하나"는 KIP-447. 비유: 회차 번호가 바뀐 표는 입장 불가. (변형 객관식 ✅)
- ❌ D28 저녁 복습에서 KIP-890 목적을 또 몰랐다(3회째), 트랜잭션 절차 자체도 이해 못함. → 장바구니 비유로 정리: **트랜잭션 코디네이터가 가진 '장바구니 목록'에 등록된 파티션에만 COMMIT/ABORT 도장(마커)을 찍는다** — 출력 파티션과 `__consumer_offsets` 파티션 **둘 다** 받는다. hanging = 타임아웃 → abort로 목록이 닫힌 뒤 늦게 도착한 쓰기가 **목록 밖에 '결제 전'으로 남아** 도장이 영원히 안 찍힘 → LSO 정지 → read_committed 컨슈머 정지. 890 = 파티션 리더가 받기 전에 트랜잭션 코디네이터에 목록 확인 + 매 트랜잭션 epoch+1. 주의: "재시도분이 먼저 도착하고 원본이 늦게 도착"은 시퀀스 번호로 중복 거절되므로 hanging 원인이 아니다. (변형 2문항 ✅)
- transactional.id = 개발자가 정하는 **고정 이름표**(재시작해도 같음, 인스턴스마다 다름). initTransactions()는 앱 시작 때 1번: 이름표로 트랜잭션 코디네이터를 찾아 PID+epoch 받기 → 좀비(옛 epoch) 차단 + 지난 회차 미완료 트랜잭션 abort 정리.
- ❓ "transactional.id는 컨슈머가 갖나?" → ✅ 아니다. 프로듀서가 갖는다. 컨슈머 쪽은 group.id와 groupMetadata다.
- ❓ "이전에는 transactional.id로 했다며?" → ✅ 옛날에는 펜싱 수단이 같은 id + epoch뿐이어서 id를 입력 파티션에 묶었다. 지금은 groupMetadata가 그 역할을 나눠 맡는다.

## 10. Kafka Streams의 정확히 한 번 (exactly_once_v2)

**한 줄 정의**: `processing.guarantee=exactly_once_v2` 설정 하나로 Streams가 트랜잭션 API 전체를 대신 부르고, **입력 오프셋 + 출력 + 상태 변경(changelog)** 을 원자적으로 묶는다.

**비유**: 자동 변속기. 수동(직접 init/begin/send/sendOffsets/commit)으로 하던 기어 변속을 설정 하나로 맡긴다.

**동작 원리**
- v2 = **스트림 스레드마다 프로듀서 하나**(KIP-447 기반)이고, 브로커 2.5+가 필요하다. v1(`exactly_once`)은 태스크마다 프로듀서를 하나씩 썼다.
- `exactly_once`(v1)와 `exactly_once_beta`는 deprecated였다가 **4.0에서 제거**됐다.
- `application.id`가 group.id이자 transactional.id의 접두어가 된다. `kafka-transactions.sh list`로 보면 `<application.id>-<processId>-<threadIdx>` 형태다.
- EOS를 켜면 자동으로 바뀌는 값
  - `commit.interval.ms` 30000 → **100**
  - 내부 컨슈머 `isolation.level` → **read_committed**
  - 프로듀서 `enable.idempotence` → **true**
- 출력 토픽을 read_uncommitted로 보면 약 100ms마다 마커 때문에 오프셋 빈칸이 보인다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `processing.guarantee` (Streams) | at_least_once | exactly_once_v2 (exactly_once·exactly_once_beta는 4.0에서 제거) |
| `commit.interval.ms` (Streams) | 30000 | EOS를 켜면 100 |

**시험 함정**
- 보기에 `exactly_once`(v2가 아님)가 있으면 4.x 기준으로 오답이다. `enable.idempotence=true`도 정답이 아니다.
- EOS를 켰을 때 `commit.interval.ms` 기본값은 **100ms**다.
- Streams가 아닌 다운스트림 컨슈머는 **직접** `isolation.level=read_committed`를 켜야 abort된 출력을 보지 않는다.

**실무 연결**
- Streams EOS(`processing.guarantee`)와 Connect 소스 EOS(`exactly.once.source.support`, KIP-618)는 **서로 다른 설정**이다. Connect 워커 기본값은 disabled이고, 기존 클러스터는 preparing → enabled 순서로 두 번 롤링한다.
- 싱크 EOS(예: Iceberg sink)는 두 설정 모두와 관계없다. 커넥터가 대상 시스템에서 직접 구현한다.

## 복습에서 새로 헷갈린 점

- **(D35 아침 카드) `transaction.state.log.num.partitions` 50, `transactional.id.expiration.ms` 7일을 모름** → 내부 토픽 쌍둥이 50·3·2(`__consumer_offsets`와 같음). 시간 3형제: 트랜잭션 1개 `transaction.timeout.ms` 60 s / 상한 `transaction.max.timeout.ms` 15 min / ID 비활성 만료 `transactional.id.expiration.ms` 7일.

## 관련 노트

- [03-producer.md](03-producer.md): 멱등 프로듀서, acks, max.in.flight
- [04-consumer.md](04-consumer.md): 오프셋 커밋, enable.auto.commit, 리밸런스·groupMetadata
- [06-internals.md](06-internals.md): HW/LEO, 세그먼트, kafka-dump-log, 컴팩션
- [07-reliability.md](07-reliability.md): at-most-once / at-least-once, 커밋 시점
- [09-connect.md](09-connect.md): EOS 소스(KIP-618), exactly.once.source.support, 싱크 EOS

## 출처

- Apache Kafka Producer Configs (4.1): https://kafka.apache.org/41/configuration/producer-configs/
- Apache Kafka Consumer Configs (4.1): https://kafka.apache.org/41/configuration/consumer-configs/
- Apache Kafka Broker Configs (4.1): https://kafka.apache.org/41/configuration/broker-configs/
- Apache Kafka Broker Configs (4.0): https://kafka.apache.org/40/configuration/broker-configs/
- KafkaProducer Javadoc (트랜잭션 API·예외 처리): https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html
- Transaction Protocol (4.0 docs): https://kafka.apache.org/40/operations/transaction-protocol/
- Kafka Streams config: https://kafka.apache.org/40/streams/developer-guide/config-streams/
- Kafka Streams upgrade guide 4.0: https://kafka.apache.org/documentation/streams/upgrade-guide
- transactional.id.expiration.ms: https://kafka-options-explorer.conduktor.io/config/transactional-id-expiration-ms/
- KIP-447: https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics
- KIP-890: https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense
- KIP-664 (kafka-transactions.sh): https://cwiki.apache.org/confluence/display/KAFKA/KIP-664%3A+Provide+tooling+to+detect+and+abort+hanging+transactions
- KIP-618 Exactly-Once Support for Source Connectors: https://cwiki.apache.org/confluence/display/KAFKA/KIP-618:+Exactly-Once+Support+for+Source+Connectors
- Formatter 이동 KAFKA-16666: https://issues.apache.org/jira/browse/KAFKA-16666
- Strimzi blog, Kafka transactions: https://strimzi.io/blog/2023/05/03/kafka-transactions/
