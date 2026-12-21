# 7장 · Reliable Data Delivery — 믿을 수 있는 데이터 전달

🎬 [영상](https://claude.ai/artifact/3Lt7Xkum3gQ8LcpedLDmwU) · 🃏 [그림카드](https://claude.ai/artifact/7tXY69RSGQzvpmWforA761) — claude.ai에서 열려요

!!! abstract "이 장 한 줄"
    신뢰성은 카프카가 혼자 주는 게 아니라 **브로커 설정 · 프로듀서 설정 · 컨슈머 코드** 세 군데가 함께 만드는 것이에요. 이 장은 "카프카가 무엇을 약속하나 → 브로커·프로듀서·컨슈머가 각자 무엇을 해야 하나 → 정말 되는지 어떻게 확인하나" 순서로 가요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x(KRaft 전용, 바뀐 기본값)로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 카프카의 약속"] --> B["② 복제와 ISR"]
  B --> C["③ 브로커 설정<br/>RF·unclean·min.isr·flush"]
  C --> D["④ 신뢰성 있는 프로듀서<br/>acks·재시도·오류 처리"]
  D --> E["⑤ 신뢰성 있는 컨슈머<br/>커밋 시점"]
  E --> F["⑥ 검증하기<br/>설정·앱·운영"]
```

---

## ① 카프카가 약속하는 것 (딱 네 가지)

| 약속 | 뜻 |
|---|---|
| 파티션 안 순서 | 같은 파티션에 B가 A 뒤에 쓰였으면 오프셋도, 읽는 순서도 A → B |
| 커밋된 메시지 | **모든 ISR 복제본에 기록된** 메시지만 "커밋됨"(디스크 flush까지는 아님) |
| 커밋된 건 안 사라짐 | 살아 있는 복제본이 하나라도 있으면 유지 |
| 컨슈머는 커밋된 것만 | 컨슈머는 **HW(하이 워터마크)** 아래만 읽음 |

이 약속 밖의 일 — "프로듀서가 보냈는데 커밋 전에 실패", "컨슈머가 처리 전에 오프셋 커밋" — 은 **클라이언트 쪽 책임**이에요.

## ② 복제와 ISR — 누가 "동기화됨"인가

```
리더 LEO 120 ──┬─ 팔로워 A LEO 118 (30초 안에 따라잡음) → ISR
               └─ 팔로워 B LEO  90 (30초 넘게 못 따라잡음) → ISR에서 빠짐
HW = ISR 중 가장 작은 LEO
```

- 판단 기준은 **시간**: `replica.lag.time.max.ms`(기본 30초) 동안 리더 끝까지 따라잡지 못하면 ISR에서 빠져요(메시지 개수 기준은 옛 방식).
- ISR이 줄어들면 리더가 **KRaft 컨트롤러**에 `AlterPartition`으로 알려 메타데이터 로그에 기록해요.
- ISR이 작을수록 → 쓰기는 빠르지만 잃을 위험이 커져요(트레이드오프).

## ③ 브로커 설정 — 세 개의 손잡이

| 설정 | 기본값 | 의미 / 고를 때 |
|---|---|---|
| `default.replication.factor` / 토픽 RF | 1 (운영은 보통 3) | RF N이면 N−1대 장애까지 견딤. `broker.rack`으로 랙 분산 |
| `unclean.leader.election.enable` | `false` | ISR 밖 복제본을 리더로 허용? `true` = 가용성↑, **데이터 유실·불일치** 위험 |
| `min.insync.replicas` | 1 (운영은 RF3에 2) | `acks=all` 쓰기에 필요한 최소 ISR 수. 모자라면 `NotEnoughReplicasException`(읽기는 계속) |
| `log.flush.interval.messages` / `.ms` | 사실상 끔 | 디스크 fsync를 OS에 맡김 — 신뢰성은 **복제**로 확보 |

```
RF 3, min.isr 2, acks=all
  ISR 3 → 쓰기 OK
  ISR 2 → 쓰기 OK  (하나 더 빠지면 위험)
  ISR 1 → acks=all 쓰기 거부(NotEnoughReplicas), acks=1 쓰기는 됨, 읽기는 됨
```

## ④ 신뢰성 있는 프로듀서

| 설정 | 4.x 기본 | 2판 당시 | 메모 |
|---|---|---|---|
| `acks` | `all` | 1 | 3.0에서 바뀜 |
| `enable.idempotence` | `true` | false | 재시도해도 중복·순서 꼬임 없음 (`max.in.flight` ≤ 5) |
| `retries` | `2147483647` | 0~ | 실제 한도는 시간: `delivery.timeout.ms` 120초 |

- **재시도 가능 오류**(리더 없음, NotEnoughReplicas)는 클라이언트가 알아서 재시도. **불가 오류**(메시지 너무 큼, 직렬화 실패, 권한)는 앱이 콜백에서 처리해야 해요.
- 콜백을 안 보고 `send()`만 부르는 "보내고 잊기"는 유실을 못 알아채요.

## ⑤ 신뢰성 있는 컨슈머 — 결국 **커밋 시점**

| 설정·습관 | 왜 |
|---|---|
| `group.id` | 같은 그룹이면 나눠 읽기, 다르면 각자 전부 |
| `auto.offset.reset` | 커밋 오프셋이 없을 때 `earliest`(다 읽기) / `latest`(기본, 새 것만) |
| `enable.auto.commit` | 기본 `true`(5초 간격). poll 루프에서 처리를 다 끝내는 단순한 앱이면 OK |
| 명시적 커밋 | **처리 후** 커밋 = at-least-once, 처리 전 커밋 = 유실 가능 |

명시적 커밋에서 챙길 것: 처리한 오프셋 **+1** 커밋, 리밸런스 직전(`onPartitionsRevoked`)에 커밋, 재시도 가능한 오류엔 `pause()` 하고 계속 poll, 상태(집계)가 있으면 오프셋과 함께 저장, 정확히 한 번이 필요하면 8장(트랜잭션)으로.

## ⑥ 정말 되는지 확인하기

| 단계 | 방법 |
|---|---|
| 설정 검증 | `VerifiableProducer` / `VerifiableConsumer`(카프카 테스트 도구)로 리더 선출·컨트롤러 교체·롤링 재시작 상황에서 유실·중복 확인 |
| 앱 검증 | 클라이언트 끊김, 리더 장애, 롤링 재시작, 컨슈머 재시작 같은 장애 주입 테스트 |
| 운영 모니터링 | 프로듀서 `record-error-rate`·`record-retry-rate`, 컨슈머 lag(`records-lag-max`), 브로커 `UnderReplicatedPartitions`·`UnderMinIsrPartitionCount` |

!!! warning "2판 → 4.x에서 달라진 점"
    - 프로듀서 기본이 **`acks=all` + 멱등 켜짐**(3.0)으로 바뀌어, 2판의 "신뢰성을 원하면 직접 켜라" 조언 상당수가 이제 기본값이에요.
    - ISR 변경 기록이 ZooKeeper → **KRaft 메타데이터 로그**(`AlterPartition`).
    - **ELR(Eligible Leader Replicas, KIP-966)**: ISR이 `min.insync.replicas`보다 작아질 때 "데이터를 다 가진, 리더가 돼도 안전한 복제본"을 따로 기억해 unclean 선출 없이 복구를 돕는 장치. **4.1부터 새 클러스터 기본 켜짐**(`eligible.leader.replicas.version=1`).
    - 메시지 수 기반 ISR 설정(`replica.lag.max.messages`)은 오래전 제거, 시간 기준만 남음.

!!! tip "실무 연결"
    MSK 기본 구성은 RF 3·`min.insync.replicas` 2에 가깝게 잡아 두는 게 안전해요. Debezium 소스는 프로듀서라 4.x 기본값(acks=all·멱등)을 그대로 쓰되, 재시작 시 중복은 남을 수 있어 Iceberg 싱크 쪽에서 **키 기반 upsert**로 흡수해요. CloudWatch `UnderMinIsrPartitionCount`가 0보다 크면 Debezium 쓰기가 곧 실패한다는 신호예요.

## 시험 포인트 (CCDAK)

1. **커밋됨** = ISR 전체에 기록됨, 컨슈머는 **HW** 아래만 읽음.
2. `acks=all` + `min.insync.replicas` 조합: ISR < min.isr이면 **쓰기만** 거부(NotEnoughReplicas), 읽기는 계속.
3. `unclean.leader.election.enable` 기본 **false** — 켜면 가용성↑, 유실 위험.
4. ISR 판정은 **시간**(`replica.lag.time.max.ms` 30초).
5. 컨슈머 유실 방지 = **처리 후 커밋**(+1), 리밸런스 전 커밋.

## 더 보기

- 개념 노트: [7장 신뢰성](../../notes/kafka/07-reliability.md)
- 다음 요약: 8장 Exactly-Once Semantics (멱등 프로듀서, 트랜잭션, read_committed)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka — Design: replication](https://kafka.apache.org/documentation/#design_replicatedlog) · [Apache Kafka — Producer configs](https://kafka.apache.org/documentation/#producerconfigs) · [Apache Kafka 4.4 — Eligible Leader Replicas](https://kafka.apache.org/44/operations/eligible-leader-replicas/) · [KIP-966](https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas)
