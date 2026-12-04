---
title: 카프카 기본 개념 — 메시지·토픽·파티션·그룹·리텐션
chapter: "1장 Meet Kafka (카프카 시작하기)"
days: [D1]
updated: 2026-12-05
---

# 카프카 기본 개념

## 개요

카프카는 메시지를 파티션 단위의 append-only 로그에 쌓고, 여러 컨슈머 그룹이 각자 자기 위치(오프셋)를 기억하며 읽어 가는 분산 커밋 로그다. 이 노트는 책 1장 범위(메시지·배치, 토픽·파티션, 프로듀서·컨슈머, 브로커·클러스터, 리텐션, 오프셋)를 Kafka 4.x(KRaft 전용) 기준으로 정리한다. 책 2판은 ZooKeeper 시절 기준이라 메타데이터 관리 부분이 다르며, 그 차이는 각 절에 따로 적었다. 브로커·토픽 설정의 세부는 [02-broker-topic-kraft.md](02-broker-topic-kraft.md)에 있다.

## 그림으로 보기

```mermaid
flowchart LR
  P1["프로듀서 A"] --> T
  P2["프로듀서 B"] --> T
  subgraph T["토픽 orders (파티션 3개)"]
    direction TB
    T0["P0: 0 1 2 3 ..."]
    T1["P1: 0 1 2 ..."]
    T2["P2: 0 1 2 3 4 ..."]
  end
  T0 --> C1
  T1 --> C1
  T2 --> C2
  subgraph G["컨슈머 그룹 g1"]
    C1["컨슈머 1"]
    C2["컨슈머 2"]
  end
```

## 목차

1. [메시지와 배치](#메시지와-배치)
2. [토픽과 파티션](#토픽과-파티션)
3. [프로듀서와 컨슈머(그룹)](#프로듀서와-컨슈머그룹)
4. [브로커와 클러스터](#브로커와-클러스터)
5. [리텐션과 컴팩션](#리텐션과-컴팩션)
6. [오프셋 기초](#오프셋-기초)

---

## 메시지와 배치

**한 줄 정의**: 메시지(레코드)는 key·value·헤더·타임스탬프로 된 바이트 묶음이고, 배치는 같은 파티션으로 갈 메시지를 모아 한 번에 보내는 단위다.

**비유**: 택배. 상자 하나마다 트럭을 보내지 않고 같은 동네로 가는 상자를 모아 한 번에 보낸다.

**동작 원리**
- 레코드 = key(선택) + value + 헤더 + 타임스탬프. 카프카는 내용을 해석하지 않는 바이트 배열로 다룬다(해석은 직렬화기 몫).
- 배치는 **파티션별**로 만든다. 많이 묶을수록 요청 수가 줄어 처리량↑, 모으는 동안 기다리므로 지연↑.
- 조절 손잡이: `linger.ms`(얼마나 기다릴지), `batch.size`(얼마나 담을지). 둘 중 먼저 닿는 조건에서 배치가 "준비 완료".
- 준비된 배치는 in-flight 자리가 있어야 나간다. in-flight = 보냈지만 아직 ack를 못 받은 요청(연결당 최대 `max.in.flight.requests.per.connection`).
- 흐름: 도착 → 배치에 담김 → (linger 경과 또는 꽉 참) 준비 → (in-flight 자리 있음) 전송 → ack.
- Kafka 4.0부터 `linger.ms` 기본값이 0 → 5ms로 바뀜(KIP-1030). 2판은 0 기준.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `linger.ms` | 5 (4.0+, 이전 0) | 배치 채우려고 기다리는 시간 |
| `batch.size` | 16384 (16KB) | 파티션별 배치 크기 |
| `max.in.flight.requests.per.connection` | 5 | 멱등 프로듀서는 ≤5에서 순서 유지 |

**시험 함정**
- 조건 없이 물으면 "`linger.ms`↑ = 지연↑, 처리량↑".
- 단, "부하가 높다"는 조건이 붙으면 배치를 키우는 쪽이 in-flight 대기 줄을 줄여 **지연도 줄 수 있다**가 답일 수 있다.
- 키는 선택 사항이다. 키가 없어도 전송은 된다(파티셔닝 방식만 달라짐).

**실무 연결**
- Debezium → MSK CDC 이벤트: key = 테이블 PK, value = before/after 구조.

**내가 헷갈렸던 점**
- "처리량이 높으면 지연도 줄 수 있지 않나?" → 맞다. 고부하에서는 작은 요청이 in-flight 5칸을 차지해 대기가 생기므로, 배치를 키우면 오히려 지연이 준다.
- "`linger.ms`가 in-flight 5대가 뜬 뒤 기다리는 시간인가?" → 아니다. 둘은 다른 기다림이다. `linger.ms` = 탑승 대기(배치 채우기), in-flight 제한 = 활주로 대기(비행 중인 비행기 5대가 ack로 내려올 때까지).

---

## 토픽과 파티션

**한 줄 정의**: 토픽은 메시지 분류용 이름표이고, 실제 저장 단위는 토픽을 나눈 파티션(append-only 로그)이다.

**비유**: 토픽 = "주문" 장부 이름, 파티션 = 장부를 나눈 여러 권의 노트. 각 노트는 뒤에만 이어 쓰고, 줄마다 번호(오프셋)가 붙는다.

**동작 원리**
- 파티션 안에서만 순서가 보장된다. 토픽 전체 순서는 없다.
- 토픽 전체 순서가 꼭 필요하면 파티션을 1개로 만든다(병렬성 포기).
- 파티션 수 = 병렬성 상한(그룹 안 컨슈머 수의 실효 상한).
- 파티션은 **늘릴 수만 있고 줄일 수 없다**. 줄이려면 새 토픽을 만들어 재적재.
- 파티션을 늘리면 키 → 파티션 매핑(hash % N)이 바뀐다. 기존 데이터는 옮겨지지 않는다.

**시험 함정**
- "모든 메시지 순서 보장" 문제에서 복제 계수나 `acks`는 오답(내구성 설정이다). 답은 파티션 1개.
- 파티션 증설 후 같은 키의 **새** 레코드는 다른 파티션으로 갈 수 있고, 기존 레코드는 그대로다.

**실무 연결**
- Debezium 토픽에서 같은 PK 이벤트는 같은 파티션에 들어가 insert → update → delete 순서가 지켜진다. 테이블 전체 순서는 보장되지 않는다.

**내가 헷갈렸던 점**
- 파티션 증설이 순서를 깨는 이유를 "hash % N이 바뀐다"까지만 말하고 끝냈다. 고리가 하나 더 있다: 같은 키가 옛 파티션과 새 파티션에 나뉘어 들어가는데, **파티션 사이에는 순서 보장이 없으므로** 그 키의 순서가 깨진다.

---

## 프로듀서와 컨슈머(그룹)

**한 줄 정의**: 프로듀서는 레코드를 파티션에 골라 쓰고, 컨슈머는 그룹 단위로 파티션을 나눠 맡아 오프셋을 기억하며 읽는다.

**비유**: 같은 반(group.id) 학생들이 노트(파티션)를 나눠 맡아 읽는다. 한 노트는 반에서 한 명만 맡고, 다른 반은 같은 노트를 처음부터 따로 읽는다.

**동작 원리**
- 키 있음: murmur2(key) % 파티션 수 → 같은 키는 같은 파티션(파티션 수가 그대로인 동안).
- 키 없음(null): 스티키 파티셔닝 — 한 파티션에 배치를 채운 뒤 다음 파티션으로 넘어간다(레코드마다 라운드로빈이 아님).
- 컨슈머 그룹: 같은 `group.id`끼리 파티션을 나눈다. 한 파티션은 그룹 안에서 컨슈머 **한 명**만 읽는다.
- 컨슈머 수 > 파티션 수면 남는 컨슈머는 놀다가 리밸런스 때 파티션을 넘겨받는다.
- 그룹이 다르면 할당·오프셋이 완전히 독립. 각 그룹이 모든 메시지를 다 읽는다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `partitioner.class` | null(내장) | 내장 로직: 키 해시 / 키 null이면 스티키 |
| `partitioner.ignore.keys` | false | true면 키가 있어도 무시 |

**시험 함정**
- 파티션 6 / 같은 그룹 컨슈머 8 → 할당 없는 컨슈머 2명.
- 그룹 G1(3명), G2(1명)이 3파티션 토픽 구독 → G2의 한 명이 3개 다 받는다(할당은 그룹 안에서만 나눔).
- 컨슈머를 파티션 수 이상으로 늘려도 lag가 안 준다. 병렬성을 더 늘리려면 파티션을 늘리거나 컨슈머 처리 속도를 높인다(배치 쓰기, `max.poll.records` 조정, 처리 비동기 분리).
- 키가 달라도 우연히 같은 파티션에 들어갈 수 있다. "다른 키는 다른 파티션"은 보장이 아니다.

**실무 연결**
- Iceberg sink 태스크 수를 파티션 수보다 늘려도 남는 태스크는 논다.

**내가 헷갈렸던 점**
- `UniformStickyPartitioner`가 기본인 줄 알았다. 3.3+ 기본은 `partitioner.class=null`(내장 로직)이고, `UniformStickyPartitioner`는 키를 무시하는 별도 클래스로 4.0에서 제거됐다(대체: `partitioner.ignore.keys=true`). 자세한 건 [03-producer.md](03-producer.md).

---

## 브로커와 클러스터

**한 줄 정의**: 브로커는 카프카 서버 하나, 클러스터는 브로커 묶음이며, 각 파티션은 리더 1개 + 팔로워 복제본으로 여러 브로커에 흩어진다.

**비유**: 칠판에 쓰는 선생님(리더)과 받아 적는 학생들(팔로워).

**동작 원리**
- 파티션마다 리더 1개 + 팔로워(복제 계수만큼, 운영은 보통 RF=3).
- 프로듀서는 bootstrap 브로커에서 메타데이터를 받아 리더를 찾고, **리더에만** 쓴다.
- 팔로워는 리더에서 가져가(fetch, pull) 복제한다. 리더가 팔로워에게 밀어 주지 않는다.
- 컨슈머도 기본은 리더에서 읽는다. 설정하면 가까운 팔로워에서 읽을 수 있다(KIP-392).
- 리더가 죽으면 ISR 중 하나가 새 리더가 되고, 그 결정은 컨트롤러가 한다.
- **2판과 차이**: 책은 ZooKeeper가 메타데이터·컨트롤러 선출을 맡는 구조. Kafka 4.x는 ZooKeeper가 제거되어 KRaft 컨트롤러 쿼럼이 `__cluster_metadata` 로그로 메타데이터를 관리한다([02](02-broker-topic-kraft.md#kraft와-컨트롤러-쿼럼)).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `replica.selector.class` (브로커) | null (=리더에서 읽기) | `RackAwareReplicaSelector`면 같은 rack 팔로워에서 읽기 |
| `client.rack` (컨슈머) | "" | 컨슈머 위치(AZ) |

**시험 함정**
- 프로듀서의 쓰기 대상은 "아무 브로커"도 "컨트롤러"도 아닌 **파티션 리더**. 컨트롤러는 produce 요청을 받지 않는다.
- "RF=3이면 프로듀서가 세 복제본에 병렬로 쓴다"는 틀림. 리더에만 쓰고 팔로워가 가져간다. `acks=all`이면 ISR이 다 따라온 뒤 ack.
- Kafka 4.x에서 "ZooKeeper는 선택 사항"은 틀림. **KRaft가 유일한 모드**.

**실무 연결**
- MSK 브로커 3대 + RF=3이면 롤링 패치 중에도 서비스가 유지된다.
- 크로스 AZ 전송비를 줄이려면 팔로워 읽기(`client.rack`)를 쓴다.

---

## 리텐션과 컴팩션

**한 줄 정의**: 카프카는 읽었다고 지우지 않고, 시간·크기 기준(delete) 또는 키별 최신값 유지(compact) 정책으로만 지운다.

**비유**: 일기를 낱장이 아니라 공책 한 권(세그먼트) 단위로 버린다. 지금 쓰고 있는 공책은 버리지 않는다.

**동작 원리**
- 삭제 여부는 컨슈머 소비와 무관하다. 한 그룹이 다 읽어도 다른 그룹에는 아무 영향이 없다.
- 브로커 설정은 `log.` 접두사(`log.retention.hours`), 토픽 설정은 접두사 없음(`retention.ms`).
- 브로커 시간 설정 우선순위: ms > minutes > hours.
- 시간·크기를 둘 다 걸면 **먼저 닿는 조건**에서 삭제.
- `retention.bytes`는 **파티션 하나당** 한도. 토픽 디스크 사용량 ≈ retention.bytes × 파티션 수 × RF.
- 로그는 세그먼트 파일로 나뉘고, 삭제는 **닫힌 세그먼트 단위**. 세그먼트 안 가장 최근 레코드까지 기한을 넘겨야 파일이 통째로 지워진다 → 기한 지난 메시지가 한동안 남을 수 있다.
- `cleanup.policy=compact`: 키별 최신 값만 남긴다.
  - value가 null인 레코드 = tombstone. 이전 값을 지우고 자신은 `delete.retention.ms` 뒤에 사라진다.
  - 남은 레코드의 오프셋은 다시 매기지 않는다(구멍이 생김).
  - 활성 세그먼트는 컴팩션 대상이 아니다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `log.retention.hours` | 168 (7일) | 토픽은 `retention.ms` (604800000) |
| `log.retention.bytes` / `retention.bytes` | -1 (무제한) | 파티션 단위 |
| `log.segment.bytes` | 1GB | 활성 세그먼트는 삭제 안 됨 |
| `log.cleanup.policy` / `cleanup.policy` | delete | compact / compact,delete |
| `delete.retention.ms` | 86400000 (24시간) | tombstone 보존 시간 |

**시험 함정**
- "7일 지난 레코드는 언제 지워지나?" → 레코드 단위 즉시가 아니라 **세그먼트 전체가 만료될 때**.
- 4파티션 × `retention.bytes`=1GiB → 토픽 약 4GiB(RF=3이면 클러스터 디스크 약 12GiB).
- 6파티션 × RF 2 × 500MB → 약 6GB.
- compact 토픽에 k1:A, k2:B, k1:C, k3:D, k2:null, k1:E → 최종 k3:D, k1:E (오프셋 3, 5 유지).
- null value는 브로커가 거부하지도, 즉시 지우지도 않는다. "삭제 표시"일 뿐이다.

**실무 연결**
- Connect의 offsets/configs 토픽과 Debezium schema history 토픽은 compact, CDC 데이터 토픽은 delete.
- Debezium은 DELETE 이벤트 뒤에 tombstone을 보낸다(`tombstones.on.delete=true` 기본값). 컨슈머가 `delete.retention.ms`(24시간)보다 오래 꺼져 있으면 tombstone을 못 보고 삭제를 놓친다.

**내가 헷갈렸던 점**
- `retention.bytes`를 토픽 전체 한도로 봤다 → **파티션당** 한도다.
- tombstone 보존 설정을 `retention.ms`(7일)로 여러 번 답했다 → `delete.retention.ms`(24시간). "delete 표시의 retention"으로 직역해서 외운다.

---

## 오프셋 기초

**한 줄 정의**: 오프셋은 파티션 안에서 레코드에 붙는 순번이고, 컨슈머 그룹은 "다음에 읽을 오프셋"을 파티션별로 커밋해 위치를 기억한다.

**비유**: 노트 줄 번호, 그리고 그룹마다 따로 끼워 두는 책갈피.

**동작 원리**
- 오프셋은 **파티션별로** 0부터 따로 센다. 토픽 전체 번호가 아니다.
- 컨슈머 그룹은 커밋한 오프셋을 내부 토픽 `__consumer_offsets`에 저장한다.
- 새 그룹은 커밋이 없으므로 `auto.offset.reset`을 따른다(기본 latest → 이미 있던 메시지는 안 보임).
- LAG = LOG-END-OFFSET − CURRENT-OFFSET(파티션별, 메시지 개수 단위. 시간 아님).
- 컨슈머가 읽을 수 있는 끝은 LEO가 아니다: 기본(`read_uncommitted`)은 HW까지, `read_committed`는 LSO까지. LSO ≤ HW ≤ LEO.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `auto.offset.reset` | latest | earliest / none(예외). 커밋 있으면 무시 |
| `offsets.topic.replication.factor` | 3 | `__consumer_offsets` 복제 수 |
| `isolation.level` | read_uncommitted | read_committed면 LSO까지 |

**시험 함정**
- 콘솔 컨슈머를 `--group`·`--from-beginning` 없이 띄우면 실행 이후 새 메시지만 보인다.
- 브로커 1대 로컬 환경에서 그룹 컨슈머가 멈추면 `offsets.topic.replication.factor`=3 때문에 `__consumer_offsets`를 못 만든 것.

**실무 연결**
- `kafka-consumer-groups.sh --describe --group <g>`로 Iceberg sink 그룹의 파티션별 lag를 본다.

**내가 헷갈렸던 점**
- `read_committed` 컨슈머의 읽기 한계를 LEO로 답했다 → **LSO**(아직 안 끝난 첫 트랜잭션의 시작 지점). 열린 트랜잭션이 없으면 LSO = HW. 자세한 건 [06-internals.md](06-internals.md), [08-exactly-once.md](08-exactly-once.md).

---

## 관련 노트

- [02-broker-topic-kraft.md](02-broker-topic-kraft.md) — 리스너, 토픽 기본값, 세그먼트, 크기 한도, KRaft
- [03-producer.md](03-producer.md) — 파티셔너, 배치, 멱등성
- [04-consumer.md](04-consumer.md) — 그룹, 리밸런스, 커밋
- [05-admin-client.md](05-admin-client.md)
- [06-internals.md](06-internals.md) — 복제, HW/LEO, 세그먼트·컴팩션 내부
- [07-reliability.md](07-reliability.md)
- [08-exactly-once.md](08-exactly-once.md) — 트랜잭션, LSO
- [09-connect.md](09-connect.md)
- [10-mirroring.md](10-mirroring.md)
- [11-security.md](11-security.md)

## 출처

- Apache Kafka 4.1 Introduction: https://kafka.apache.org/41/getting-started/introduction/
- Apache Kafka 4.0 Producer Configs (`linger.ms` 기본값): https://kafka.apache.org/40/configuration/producer-configs/
- KIP-1030 (기본값 변경): https://cwiki.apache.org/confluence/display/KAFKA/KIP-1030:+Change+constraints+and+default+values+for+various+configurations
- Confluent, Kafka Retention: https://www.confluent.io/ko-kr/learn/kafka-retention/
- Apache Kafka 4.1 Broker Configs: https://kafka.apache.org/41/configuration/broker-configs/
- Apache Kafka 4.0 Upgrade 노트 (파티셔너 제거): https://kafka.apache.org/40/getting-started/upgrade/
