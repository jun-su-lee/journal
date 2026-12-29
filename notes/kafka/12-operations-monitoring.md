---
title: "12·13장 운영과 모니터링 — CLI · 파티션 관리 · 지표 · lag"
chapter: 12
days: [D20]
updated: 2026-12-06
---

# 12·13장 운영과 모니터링 — CLI · 파티션 관리 · 지표 · lag

!!! abstract "오늘 목표"
    1. `kafka-topics` / `kafka-configs` / `kafka-consumer-groups`로 **무엇을 보고 무엇을 바꾸는지** 구분한다.
    2. **선호 리더 선출**과 **파티션 재할당**이 각각 무슨 문제를 푸는지 말할 수 있다.
    3. 클러스터 건강을 보여 주는 **핵심 JMX 지표 5개**와 **consumer lag**를 읽을 수 있다.

**지난 진도와의 연결**: D9~D12에서 ISR·리더·컨트롤러가 *어떻게* 동작하는지 배웠어요. 오늘은 그게 **망가졌을 때 어떻게 알아채고(지표) 어떻게 손대는지(CLI)** 를 봅니다.

!!! note "오늘은 개념 3개만"
    밀린 복습이 많아서(복습 우선 규칙) 12장 운영 + 13장 모니터링을 핵심 3개로 압축했어요.

## 큰 그림

```mermaid
flowchart LR
  subgraph 관찰["👀 관찰 (13장)"]
    M["JMX 지표<br/>UnderReplicated · Offline<br/>ActiveController · IdlePercent"]
    L["consumer lag<br/>kafka-consumer-groups --describe"]
  end
  subgraph 조치["🔧 조치 (12장)"]
    T["kafka-topics<br/>토픽 생성·조회·파티션 늘리기"]
    C["kafka-configs<br/>동적 설정 변경 (재시작 없음)"]
    G["kafka-consumer-groups<br/>오프셋 리셋"]
    E["kafka-leader-election<br/>선호 리더 복귀"]
    R["kafka-reassign-partitions<br/>레플리카 이동"]
  end
  M --> T
  M --> E
  M --> R
  L --> G
```

- Kafka 4.x는 **KRaft 전용**이라 모든 CLI가 `--bootstrap-server`만 받는다. 2판 책의 `--zookeeper` 예시는 **전부 사라졌다**.
- KRaft 쿼럼 상태는 `kafka-topics`가 아니라 **`kafka-metadata-quorum.sh describe --status`** 로 본다.

---

## 1. CLI 3종 세트 — topics · configs · consumer-groups

**한 줄 정의**: 토픽 모양은 `kafka-topics`, 설정 값은 `kafka-configs`, 컨슈머 그룹 상태·오프셋은 `kafka-consumer-groups`.

**비유**: 아파트 관리. `kafka-topics`는 **건물 도면**(몇 층·몇 호), `kafka-configs`는 **관리 규약**(쓰레기 버리는 요일), `kafka-consumer-groups`는 **입주민 명부와 우편함 위치**.

| 도구 | 자주 쓰는 동작 | 예시 |
|---|---|---|
| `kafka-topics.sh` | 생성·조회·삭제, **파티션 수 늘리기** | `--describe --under-replicated-partitions` |
| `kafka-configs.sh` | 토픽·브로커·클라이언트 설정 **동적 변경** | `--alter --add-config retention.ms=86400000` |
| `kafka-consumer-groups.sh` | 그룹 목록, **lag 조회**, **오프셋 리셋** | `--describe --group g1` |

### `kafka-topics --describe` 필터 (문제 파티션만 골라 보기)

| 옵션 | 보여 주는 것 |
|---|---|
| `--under-replicated-partitions` | ISR 수 < 레플리카 수 |
| `--under-min-isr-partitions` | ISR 수 < `min.insync.replicas` (acks=all 쓰기 실패 중) |
| `--at-min-isr-partitions` | ISR 수 = `min.insync.replicas` (한 대만 더 죽으면 쓰기 실패) |
| `--unavailable-partitions` | 리더가 없는 파티션 |

### 동적 설정 (`kafka-configs`)

```bash
# 토픽 하나의 보존 기간 바꾸기 (재시작 없음)
kafka-configs.sh --bootstrap-server b:9092 \
  --entity-type topics --entity-name orders \
  --alter --add-config retention.ms=86400000

# 되돌리기 = 토픽 설정 삭제 → 브로커 기본값으로 돌아감
kafka-configs.sh ... --alter --delete-config retention.ms

# 클러스터 전체 브로커 기본값(동적)
kafka-configs.sh ... --entity-type brokers --entity-default --alter --add-config log.cleaner.threads=2
```

설정 우선순위(높은 것이 이김):

```mermaid
flowchart LR
  A["토픽 설정<br/>(--entity-type topics)"] --> B["브로커별 동적 설정<br/>(--entity-name 1)"] --> C["클러스터 동적 기본값<br/>(--entity-default)"] --> D["server.properties<br/>(정적)"] --> E["Kafka 기본값"]
```

### 오프셋 리셋 (`kafka-consumer-groups --reset-offsets`)

```bash
kafka-consumer-groups.sh --bootstrap-server b:9092 --group g1 \
  --topic orders --reset-offsets --to-datetime 2026-12-05T00:00:00.000 \
  --dry-run      # 계획만 출력 (기본 동작)
# 확인 후 --execute 로 실제 적용
```

| 리셋 기준 | 의미 |
|---|---|
| `--to-earliest` / `--to-latest` | 맨 앞 / 맨 끝 |
| `--to-offset N` | 지정 오프셋 |
| `--shift-by -100` | 현재에서 100개 뒤로 |
| `--to-datetime` / `--by-duration` | 시각 기준 (내부적으로 `.timeindex` 사용) |

!!! warning "시험 함정"
    - `--execute`를 안 붙이면 **아무것도 바뀌지 않는다**(dry-run처럼 계획만 출력).
    - 오프셋 리셋은 그룹이 **비활성(멤버 0명)** 일 때만 된다. 컨슈머를 먼저 멈춰야 한다.
    - `kafka-topics --alter --partitions`로 파티션은 **늘리기만** 된다. 줄이기는 불가. 늘리면 **키→파티션 매핑이 바뀐다**.
    - 토픽 설정을 지우면(`--delete-config`) "값 없음"이 아니라 **브로커 기본값**을 따른다.

!!! tip "실무 연결"
    MSK에서는 `server.properties`를 직접 못 고치고 **MSK Configuration**으로 브로커 설정을 바꾼다. 토픽 설정(`retention.ms` 등)은 위 `kafka-configs` 그대로. Debezium 커넥터 장애 후 재처리할 땐 Connect 오프셋이 아니라 **싱크 쪽 컨슈머 그룹**(`connect-<커넥터 이름>`)을 이 도구로 리셋한다(커넥터를 먼저 멈춘 뒤).

---

## 2. 파티션 관리 — 선호 리더 선출 vs 재할당

**한 줄 정의**: **선호 리더 선출**은 리더 *역할*만 원래 주인에게 돌려주고, **재할당**은 레플리카 *데이터 자체*를 다른 브로커로 옮긴다.

**비유**: 반장 교체 vs 전학. 선호 리더 선출은 "원래 반장이 돌아왔으니 반장 자리 돌려주기"(아무도 이사 안 함). 재할당은 "학생을 다른 반으로 전학"(짐=데이터 복사가 필요).

```mermaid
sequenceDiagram
  participant B1 as 브로커 1 (선호 리더)
  participant B2 as 브로커 2
  Note over B1: 재시작으로 잠깐 다운
  B2->>B2: 리더 넘겨받음
  Note over B1: 복귀, ISR 재진입 (팔로워)
  Note over B1,B2: 리더가 B2에 몰림 → 불균형
  B2-->>B1: 선호 리더 선출 (자동: auto.leader.rebalance.enable=true<br/>수동: kafka-leader-election)
  Note over B1: 다시 리더
```

| | 선호 리더 선출 | 파티션 재할당 |
|---|---|---|
| 푸는 문제 | 리더가 일부 브로커에 **쏠림** | 브로커 추가·제거, **디스크 쏠림** |
| 데이터 이동 | 없음 (역할만 바뀜) | **있음** (레플리카 복사) |
| 도구 | `kafka-leader-election.sh --election-type PREFERRED` | `kafka-reassign-partitions.sh` |
| 자동 | `auto.leader.rebalance.enable=true`(기본), `leader.imbalance.per.broker.percentage=10`, 점검 주기 300초 | 자동 없음 (Cruise Control 같은 외부 도구) |
| 선호 리더란 | 레플리카 목록의 **첫 번째** 브로커 | — |

재할당 3단계:

1. `--generate` : 옮길 토픽 목록 + 대상 브로커를 주면 **제안안 JSON**을 만들어 줌 (실행 안 함)
2. `--execute --reassignment-json-file plan.json --throttle 50000000` : 실제 이동 시작. `--throttle`(바이트/초)로 복제 트래픽 제한
3. `--verify` : 완료 확인 + **스로틀 설정 제거** (안 돌리면 스로틀이 남는다)

!!! warning "시험 함정"
    - "리더가 한 브로커에 몰렸다" → 재할당이 아니라 **선호 리더 선출**.
    - "새 브로커를 추가했는데 데이터가 안 간다" → Kafka는 **자동으로 옮기지 않는다**. 재할당이 필요.
    - `--verify`를 생략하면 throttle이 남아 이후 복제가 느려질 수 있다.
    - `--election-type UNCLEAN`은 ISR 밖 레플리카를 리더로 → **데이터 유실 가능**(D11 unclean 선출과 같은 이야기).

!!! tip "실무 연결"
    MSK에서 브로커 수를 늘려도 기존 파티션은 그대로다. 새 브로커로 부하를 옮기려면 재할당을 직접 하거나 MSK의 Cruise Control 연동을 쓴다.

---

## 3. 핵심 JMX 지표와 consumer lag

**한 줄 정의**: 브로커 상태는 **5개 지표**로 먼저 보고, 컨슈머가 따라오는지는 **lag = 로그 끝 오프셋 − 커밋된 오프셋**으로 본다.

**비유**: 병원 활력징후. 맥박·혈압처럼 "이 숫자가 0이 아니면 뭔가 잘못"인 지표가 있다.

| 지표 (MBean 요약) | 정상값 | 0이 아니거나 이상하면 |
|---|---|---|
| `ReplicaManager` **UnderReplicatedPartitions** | **0** | 팔로워가 못 따라옴 (브로커 다운, 디스크·네트워크 느림) |
| `KafkaController` **OfflinePartitionsCount** | **0** | 리더 없는 파티션 → 읽기·쓰기 불가 (가장 심각) |
| `KafkaController` **ActiveControllerCount** | 클러스터 합계 **정확히 1** | 0 = 컨트롤러 없음, 2 이상 = 이상 상태 |
| `ReplicaManager` **UnderMinIsrPartitionCount** | **0** | acks=all 쓰기가 `NotEnoughReplicas`로 실패 중 |
| `KafkaRequestHandlerPool` **RequestHandlerAvgIdlePercent** | 높을수록 좋음 (보통 > 0.3 유지 목표) | 낮으면 I/O 스레드 포화 → `num.io.threads` 검토 |
| `SocketServer` **NetworkProcessorAvgIdlePercent** | 높을수록 좋음 | 낮으면 네트워크 스레드 포화 → `num.network.threads` |

```mermaid
flowchart LR
  P["프로듀서"] -->|"쓰기"| LEO["로그 끝<br/>offset 1000"]
  C["컨슈머 그룹 g1"] -->|"커밋"| CO["커밋 오프셋<br/>offset 940"]
  LEO -.->|"lag = 1000 − 940 = 60"| CO
```

consumer lag 보는 3가지 방법:

| 방법 | 어디서 | 특징 |
|---|---|---|
| `kafka-consumer-groups --describe --group g1` | 외부 CLI | 파티션별 CURRENT-OFFSET, LOG-END-OFFSET, **LAG** |
| 컨슈머 지표 **`records-lag-max`** (`consumer-fetch-manager-metrics`) | 컨슈머 자신 | 컨슈머가 **죽으면 지표도 사라짐** |
| Burrow, MSK/CloudWatch `MaxOffsetLag` 등 외부 모니터 | 외부 | 컨슈머가 죽어도 lag 증가를 감지 |

!!! warning "시험 함정"
    - **가장 먼저 볼 브로커 지표** → UnderReplicatedPartitions. **가장 심각한 지표** → OfflinePartitionsCount.
    - ActiveControllerCount는 브로커마다 0 또는 1이고, **클러스터 전체 합이 1**이어야 정상.
    - 컨슈머 내부 지표(`records-lag-max`)만 믿으면, 컨슈머가 **멈췄을 때 경보가 안 울린다** → 외부 lag 모니터링이 필요.
    - lag은 **메시지 수(오프셋 차이)** 기준이지 시간·바이트가 아니다.

!!! tip "실무 연결"
    Iceberg 싱크 커넥터의 lag이 계속 늘면: ① `kafka-consumer-groups --describe --group connect-<싱크>`로 파티션별 lag 확인 ② 한 파티션만 늘면 키 쏠림(핫 파티션), 전부 늘면 싱크 처리량 부족(`tasks.max`·커밋 주기 검토). MSK는 CloudWatch에 `MaxOffsetLag`, `SumOffsetLag`를 그룹별로 내보낸다.

---

## 한눈에 요약

1. 토픽 모양 = `kafka-topics`, 설정 = `kafka-configs`(동적, 재시작 없음), 그룹·오프셋 = `kafka-consumer-groups`. 4.x는 `--bootstrap-server`만.
2. 오프셋 리셋은 **그룹 비활성 + `--execute`** 가 있어야 실제로 바뀐다.
3. 리더 쏠림 = **선호 리더 선출**(데이터 이동 없음), 브로커 추가·디스크 쏠림 = **재할당**(generate → execute → verify).
4. 지표: UnderReplicated **0**, Offline **0**, ActiveController 합 **1**, UnderMinIsr **0**, IdlePercent 높게.
5. lag = 로그 끝 − 커밋 오프셋. 컨슈머 내부 지표만으론 컨슈머 정지를 못 잡는다.

## 출처

- Apache Kafka 문서 — Operations: <https://kafka.apache.org/documentation/#operations>
- Apache Kafka 문서 — Monitoring: <https://kafka.apache.org/documentation/#monitoring>
- Apache Kafka 문서 — Broker configs (`auto.leader.rebalance.enable`, `leader.imbalance.per.broker.percentage`): <https://kafka.apache.org/documentation/#brokerconfigs>
- Confluent — Monitoring Kafka with JMX: <https://docs.confluent.io/platform/current/kafka/monitoring.html>
- Amazon MSK — CloudWatch 지표(consumer lag): <https://docs.aws.amazon.com/msk/latest/developerguide/consumer-lag.html>

## 내가 헷갈렸던 점 (D20 저녁)

- **토픽 설정 변경을 `kafka-topics --alter`로 고름** → 토픽의 *구조*(파티션 수)는 topics, *설정*(retention.ms 등)은 `kafka-configs --alter --add-config`(재시작 없음).
- **리더 쏠림을 재할당으로 고름(11-27에 이어 2번째)** → 레플리카가 이미 제자리 + in sync면 **선호 리더 선출**(완장만 돌려주기, 데이터 이동 없음). 재할당 = 전학(데이터 복사).
- **새 브로커를 추가하면 리더 선출 후 파티션이 옮겨진다고 생각함** → 기존 파티션은 **절대 자동으로 안 옮겨짐**. 새 브로커는 빈 교실 → `kafka-reassign-partitions`로 전학시켜야 함. 리더 선출은 이미 레플리카를 가진 브로커끼리만.
- **(D21 저녁) 리더 없는 파티션 지표를 UnderMinIsrPartitionCount로 고름** → **OfflinePartitionsCount**. 신호등: 🔴 Offline(리더 없음, 읽기·쓰기 불가) > 🟠 UnderMinIsr(리더 있음, acks=all 쓰기만 실패) > 🟡 UnderReplicated(팔로워 지연).
- **(D21 저녁) `leader.imbalance.per.broker.percentage` 모름** → 브로커별 리더 불균형이 **10%** 넘으면 `leader.imbalance.check.interval.seconds`(300초)마다 자동 선호 리더 선출. "10% 넘으면 300초마다 완장 회수".

- **(D27 저녁 모의고사 Q19) 파티션별 뒤처진 건수 지표 모름** → 컨슈머 JMX **`records-lag`(파티션별) / `records-lag-max`(최댓값, 알람용)**. lag=건수, latency=시간, rate=속도. 브로커·외부에서 보면 `kafka-consumer-groups --describe`의 LAG, MSK CloudWatch `MaxOffsetLag`.
- **(D31 아침 모의고사 6회 Q26) `--reset-offsets`를 `--execute` 없이 실행하면 바로 리셋된다고 고름** → 기본은 **dry run**(새 오프셋 계획만 출력). 실제 적용은 `--execute`, 그룹에 활성 멤버가 없어야 함. `--export`는 CSV로 계획 저장.

## 관련 노트
- [2장 브로커·토픽·KRaft](02-broker-topic-kraft.md) — `auto.leader.rebalance.enable`, 브로커 설정
- [6장 내부 메커니즘](06-internals.md) — ISR, 컨트롤러, 요청 처리 스레드
- [7장 신뢰성](07-reliability.md) — `min.insync.replicas`, under-min-isr
- [학습자료 D20](../../lessons/kafka/D20-operations-monitoring.md)
- (D34 저녁 Q6·V3) under-min-isr 옵션을 주관식에서 또 못 씀, V3에서 metadata-quorum의 'replication'과 섞음 → Isr 개수를 RF·min 두 기준선에 대는 표로 재정리, 실제 출력 예시(필터 시 토픽 요약 줄 없음, 건강하면 빈 화면). V2(Isr=min → under-replicated+at-min-isr) ✅
- (D34 저녁 Q7·Q8·V5) metadata-quorum은 `describe --status`/`describe --replication` — 'status'만 쓰고 describe·-- 누락(🔺). Voter·Leader·Observer = 회의록 위원·서기·직원 비유
- (D38 저녁 복습 Q30) kafka-metadata-quorum.sh = KRaft 컨트롤러 쿼럼(장부 __cluster_metadata-0) 점검. describe --status = 현황판(ClusterId, LeaderId=active controller, LeaderEpoch=임기, HighWatermark=과반 확정 위치, CurrentVoters, MaxFollowerLag) / describe --replication = 출석부(NodeId·LogEndOffset·Lag·Status 노드별 한 줄, Observer=브로커). 장부 리더는 Raft 과반 투표, 일반 파티션 리더는 장부 내용. 변형 V7·V8 ✅

### D43 모의 13회에서 헷갈린 점
- `kafka-metadata-quorum.sh describe --status`와 `--replication`의 차이를 몰랐음 → status = 쿼럼 요약 한 장(LeaderId·LeaderEpoch·HighWatermark·CurrentVoters), replication = 노드마다 한 줄(NodeId·LogEndOffset·Lag·Status). "LEO는 토픽마다 아님?" → 쿼럼이 보는 로그는 `__cluster_metadata` 파티션 하나뿐이라 노드마다 LEO 하나.
