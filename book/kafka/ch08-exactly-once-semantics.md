# 8장 · Exactly-Once Semantics — 정확히 한 번

🎬 [영상](https://claude.ai/artifact/DyMKZk4npBEgBVgPBdK4AS) · 🃏 [그림카드](https://claude.ai/artifact/BfZDQqZ2svhY1dVS49n6B5) — claude.ai에서 열려요

!!! abstract "이 장 한 줄"
    7장의 신뢰성은 "잃지 않기(at-least-once)"였어요. 8장은 여기에 **"두 번 쓰지 않기"**를 더해요. 첫 단계는 **멱등 프로듀서**(재시도 중복 제거)이고, 그다음 **트랜잭션**(여러 파티션 쓰기와 오프셋 커밋을 한 덩어리로)이에요. 범위는 **카프카에서 카프카로** 가는 흐름까지예요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x(KRaft 전용, 바뀐 기본값)로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 멱등 프로듀서<br/>PID + 시퀀스"] --> B["② 멱등성의 한계"]
  B --> C["③ 트랜잭션이 푸는 문제<br/>read-process-write"]
  C --> D["④ transactional.id와<br/>좀비 펜싱"]
  D --> E["⑤ 트랜잭션 동작 원리<br/>코디네이터·마커"]
  E --> F["⑥ 못 푸는 문제와<br/>성능"]
```

---

## ① 멱등 프로듀서 — 재시도해도 한 번만

```
프로듀서(PID 7)                       브로커(파티션 0)
 send seq 41 ───────────────────────▶ 저장 ✔
           ◀──── ack가 네트워크에서 유실 ✘
 재시도 seq 41 ─────────────────────▶ "PID 7·seq 41은 이미 있음" → 저장 안 하고 성공 응답
```

| 요소 | 역할 |
|---|---|
| PID(producer ID) | 프로듀서마다 브로커가 주는 번호 |
| 시퀀스 번호 | 파티션마다 1씩 증가 — 브로커가 중복·빈틈을 알아봄 |
| `enable.idempotence` | **4.x 기본 `true`**(3.0부터). `acks=all`, `retries>0`, `max.in.flight.requests.per.connection ≤ 5`가 필요 |

- 브로커는 파티션마다 최근 배치 5개의 시퀀스를 기억해서 `in.flight`가 5까지여도 순서가 유지돼요.
- 리더가 바뀌어도 새 리더가 같은 상태를 복제받아 있어 중복을 계속 걸러요.

## ② 멱등성만으로는 부족한 경우

| 상황 | 멱등성으로 막히나? |
|---|---|
| 네트워크 오류로 **클라이언트가 자동 재시도** | ✅ 막힘 |
| 프로듀서 **재시작**(새 PID를 받음) 후 같은 데이터를 다시 보냄 | ❌ 다른 프로듀서로 보임 |
| 앱이 `send()`를 **두 번 호출** | ❌ 시퀀스가 달라 둘 다 저장 |
| 출력은 썼는데 **입력 오프셋 커밋 전에 죽음** → 다시 처리 | ❌ 출력 중복 |

→ 마지막 줄이 스트림 처리의 핵심 문제예요. 이걸 푸는 게 트랜잭션이에요.

## ③ 트랜잭션이 푸는 문제 — read-process-write

```
 입력 토픽 ──poll──▶ [ 처리 ] ──send──▶ 출력 토픽
     ▲                                     │
     └──── 입력 오프셋 커밋 ◀───────────────┘
           ↑ 이 둘(출력 쓰기 + 오프셋 커밋)을 "전부 아니면 전무"로 묶는다
```

- 여러 파티션(출력 토픽들 + `__consumer_offsets`)에 대한 쓰기를 **원자적으로** 묶어요.
- 읽는 쪽은 `isolation.level=read_committed`여야 커밋된 트랜잭션만 봐요. 기본값 `read_uncommitted`면 취소된 레코드도 보여요.
- `read_committed` 컨슈머는 **LSO(Last Stable Offset)**, 즉 아직 끝나지 않은 첫 트랜잭션 직전까지만 읽어요.

## ④ transactional.id와 좀비 펜싱

```
인스턴스 A (transactional.id = enricher-0, epoch 3)  ← GC로 멈춤 = 좀비
인스턴스 A' 재시작 (같은 id) → initTransactions() → epoch 4
좀비 A가 깨어나 쓰기 시도 (epoch 3) → 거절: ProducerFencedException
```

| 개념 | 요점 |
|---|---|
| `transactional.id` | 앱이 정하는 **재시작해도 같은** 이름. 설정하면 멱등성도 자동으로 켜짐 |
| epoch | `initTransactions()` 때마다 +1 → 옛 epoch로 쓰면 거절 |
| 그룹 세대 펜싱(KIP-447) | `sendOffsetsToTransaction(offsets, consumer.groupMetadata())`로 컨슈머 그룹 세대까지 넘겨서, 인스턴스당 transactional.id **하나**면 충분해짐(2판 초기엔 입력 파티션마다 하나) |

API 순서: `initTransactions` → (`beginTransaction` → `send`… → `sendOffsetsToTransaction` → `commitTransaction`) 반복, 오류면 `abortTransaction`.

## ⑤ 트랜잭션은 어떻게 동작하나 — 2단계 커밋

```
프로듀서 ──① 등록──▶ 트랜잭션 코디네이터(브로커, __transaction_state 파티션 리더)
   │                    │  ② "이 파티션들이 트랜잭션에 참여" 기록
   ├──③ send──▶ 출력 파티션 (미확정 레코드)
   ├──④ 오프셋──▶ __consumer_offsets (미확정)
   └──⑤ commit──▶ 코디네이터: PREPARE_COMMIT 기록
                        └─⑥ 참여한 모든 파티션에 COMMIT 마커 → COMPLETE_COMMIT
```

- 어느 트랜잭션 코디네이터가 맡을지는 `transactional.id`의 해시로 `__transaction_state` 파티션을 골라 정해요(그룹 코디네이터를 `group.id`로 고르는 것과 같은 방식).
- 마커(컨트롤 레코드)는 로그에 오프셋을 차지하지만 앱에는 전달되지 않아요 → 오프셋에 "빈 칸"이 생기는 게 정상이에요.
- 프로듀서가 `transaction.timeout.ms` 안에 끝내지 않으면 코디네이터가 abort해요.

## ⑥ 못 푸는 문제와 성능

| 트랜잭션 밖 | 이유 |
|---|---|
| 처리 중 **외부 시스템 호출**(DB 쓰기, 이메일) | 카프카가 되돌릴 수 없음 |
| 카프카 → **외부 DB** 싱크 | 싱크가 멱등 쓰기(upsert)나 오프셋 같이 저장으로 따로 보장 |
| 외부 DB → 카프카 | 소스 쪽 보장 필요(Connect EOS 소스는 별도 기능) |
| 클러스터 간 미러링 | 클러스터마다 트랜잭션이 따로 |

- **성능**: 비용은 트랜잭션마다 거의 고정(등록·마커) → 메시지 수와 무관해요. 트랜잭션을 너무 짧게 자르면 오버헤드↑, 길게 잡으면 `read_committed` 컨슈머 지연↑.
- Streams는 `processing.guarantee=exactly_once_v2` 한 줄로 이 전부를 대신 해요. 커밋 간격이 짧아져(기본 100 ms) 지연이 작아요.

!!! warning "2판 → 4.x에서 달라진 점"
    - 멱등성이 **기본 켜짐**(3.0) — 2판의 "직접 켜라"는 이제 기본값이에요.
    - Streams `exactly_once`·`exactly_once_beta`는 **4.0에서 제거**, `exactly_once_v2`만 남음(KIP-447 기반).
    - **Transactions V2(KIP-890)**: 4.0부터 서버 쪽에서 트랜잭션마다 epoch를 올리고 파티션 등록을 브로커가 확인해, 끝나지 않고 걸려 있는 트랜잭션(hanging)과 좀비 쓰기를 막아요.
    - 코디네이터·ISR 메타데이터는 ZooKeeper가 아닌 **KRaft 컨트롤러**가 관리해요. 걸린 트랜잭션은 `kafka-transactions.sh`(list/describe/find-hanging/abort)로 다뤄요.

!!! tip "실무 연결"
    Debezium(Connect 소스)으로 정확히 한 번을 원하면 Streams 설정이 아니라 Connect 워커의 **EOS 소스 기능**(KIP-618)을 켜야 하고, MSK에서는 브로커 버전이 이를 지원하는지 먼저 확인해요. Iceberg 싱크는 커밋을 Iceberg 스냅샷과 오프셋을 함께 관리하는 방식으로 중복을 막고, 그 앞 토픽을 읽을 때는 `read_committed`로 취소된 레코드를 걸러요.

## 시험 포인트 (CCDAK)

1. 멱등성 = **같은 세션의 재시도 중복**만 제거. 재시작·앱 중복 호출은 트랜잭션 영역.
2. 트랜잭션 = 출력 쓰기 + 오프셋 커밋을 원자적으로, 범위는 **카프카 → 카프카**.
3. 읽는 쪽 `read_committed` → LSO까지만. 기본은 `read_uncommitted`.
4. 같은 `transactional.id`로 재시작하면 epoch+1 → 좀비는 `ProducerFencedException`.
5. Streams EOS = `exactly_once_v2`(4.x에서 유일한 EOS 값).

## 더 보기

- 개념 노트: [8장 정확히 한 번](../../notes/kafka/08-exactly-once.md) · 관련: [7장 신뢰성](../../notes/kafka/07-reliability.md), [9장 Connect(EOS 소스)](../../notes/kafka/09-connect.md)
- 다음 요약: 9장 Building Data Pipelines (Kafka Connect, 컨버터, 파이프라인 설계 고려사항)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka — Design: semantics](https://kafka.apache.org/documentation/#semantics) · [Apache Kafka — Producer configs](https://kafka.apache.org/documentation/#producerconfigs) · [KIP-447](https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics) · [KIP-890](https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense)
