---
title: "10장 클러스터 간 데이터 미러링 — MirrorMaker 2"
chapter: 10
days: [D17]
updated: 2026-12-05
---

# 10장 클러스터 간 데이터 미러링 — MirrorMaker 2

## 개요
미러링은 한 카프카 클러스터의 데이터를 다른 클러스터로 계속 복사하는 일이다. 리전 분리, DR, 규제 대응, 클라우드 이관, 엣지 데이터의 중앙 집계에 쓴다. MirrorMaker 2(MM2)는 Kafka Connect 위에서 도는 소스 커넥터 3개의 묶음이다. 원격 토픽에 `소스별칭.토픽` 이름을 붙여 출처를 표시하고 루프를 막으며, 클러스터마다 다른 오프셋을 checkpoint로 번역해 페일오버를 돕는다. 9장의 Connect를 그대로 재사용하므로 [09-connect.md](09-connect.md)와 함께 보면 좋다.

## 그림으로 보기

```mermaid
flowchart LR
  subgraph A["클러스터 A (source)"]
    TA["orders"]
  end
  subgraph M["MirrorMaker 2 (Connect 기반)"]
    MS["MirrorSourceConnector<br/>데이터·설정·ACL"]
    MC["MirrorCheckpointConnector<br/>그룹 오프셋 변환"]
    MH["MirrorHeartbeatConnector"]
  end
  subgraph B["클러스터 B (target)"]
    TB["A.orders"]
    CK["A.checkpoints.internal"]
    HB["heartbeats"]
  end
  TA --> MS --> TB
  MC --> CK
  MH --> HB
```

## 목차
1. [미러링 사용 사례 · 아키텍처](#1-미러링-사용-사례--아키텍처)
2. [MM2 구조 · 커넥터 3종](#2-mm2-구조--커넥터-3종)
3. [원격 토픽 이름 · ReplicationPolicy](#3-원격-토픽-이름--replicationpolicy)
4. [설정 · 토픽 config/ACL 동기화 · 필터](#4-설정--토픽-configacl-동기화--필터)
5. [오프셋 변환 · 체크포인트](#5-오프셋-변환--체크포인트)
6. [하트비트 · 모니터링 · 대안](#6-하트비트--모니터링--대안)

---

## 1. 미러링 사용 사례 · 아키텍처

**한 줄 정의**: 여러 클러스터를 두는 이유(지역·DR·규제·이관·집계)와, 클러스터를 엮는 4가지 패턴이다.

**비유**: 본점 장부를 지점과 금고에 베껴 두는 일.
- 불이 나면 금고 장부로 영업을 재개한다(DR).
- 지점은 가까운 장부를 본다(지역 분리).
- 본사는 전 지점 장부를 모아 본다(집계).

**동작 원리**
- 유스케이스: 리전 분리, 재해 복구(DR), 규제(데이터 국내 보관), 클라우드 마이그레이션(온프레미스 → MSK), 엣지 → 중앙 집계.
- 패턴
  - **Hub-and-Spoke**: 지역 클러스터들이 중앙 집계 클러스터로 보낸다.
  - **Active-Active**: 두 클러스터 모두 쓰기를 받고 서로 미러링한다. 충돌과 루프에 주의해야 한다.
  - **Active-Standby**: 평소엔 한쪽만 쓰고, 장애가 나면 페일오버한다.
  - **Stretch cluster**: 클러스터 **하나**를 여러 DC에 걸친다. 미러링이 아니라 복제와 rack awareness로 해결하고, `min.insync.replicas` + `acks=all`로 동기 보장을 한다.
- 원칙: 클러스터 사이 네트워크는 느리고 불안정하다. 그래서 미러링 도구는 **대상(target) 클러스터 쪽**에서 돌린다.
  - 원격에서 consume하다 실패하면 다시 읽으면 된다.
  - 원격으로 produce하다 실패하면 유실 위험이 있다.

**시험 함정**
- "지역별 클러스터 + 중앙 분석 클러스터"는 Hub-and-Spoke다.
- Stretch는 클러스터가 1개라서 미러링 패턴이 아니다.
- 미러링을 어느 쪽에서 돌리느냐는 질문의 답은 **대상 쪽**이다(원격 consume이 안전하므로).

**실무 연결**
- 서울 MSK에서 DR 리전 MSK로 보내는 구성은 Active-Standby다. 자체 Kafka를 MSK로 옮기는 건 마이그레이션 유스케이스다.

---

## 2. MM2 구조 · 커넥터 3종

**한 줄 정의**: MM2는 Kafka Connect 위의 소스 커넥터 3개다(KIP-382, 2.4 이상). 원본 클러스터에서 consume해 대상 클러스터에 produce한다.

**비유**: 복사 담당 3명.
1. 데이터 복사원: MirrorSourceConnector
2. 책갈피 번역원: MirrorCheckpointConnector
3. "살아 있음" 신호원: MirrorHeartbeatConnector

**동작 원리**
- **MirrorSourceConnector**: 데이터 복사, 새 토픽 발견, 파티션 수 증가 반영, 토픽 설정·ACL 동기화, offset-syncs 기록.
- **MirrorCheckpointConnector**: 컨슈머 그룹 오프셋을 번역해 checkpoints 토픽에 기록하고, 옵션이 켜져 있으면 대상 그룹 오프셋에 반영한다.
- **MirrorHeartbeatConnector**: `heartbeats` 토픽에 주기적으로 신호를 쓴다.
- 실행 방식
  1. **dedicated 모드**: `bin/connect-mirror-maker.sh mm2.properties`. MM2 전용 Connect 클러스터를 알아서 띄운다.
  2. 기존 **distributed Connect 클러스터**에 커넥터 3개를 REST로 등록한다.
  3. standalone(테스트용).
- MM1(consumer + producer를 이어 붙인 단순 파이프)은 Kafka 4.0에서 **제거**됐다. MM1에는 토픽 설정 동기화, 오프셋 변환, 루프 방지가 없었다.

```properties
# mm2.properties
clusters = seoul, dr
seoul.bootstrap.servers = seoul-b1:9092
dr.bootstrap.servers = dr-b1:9092
seoul->dr.enabled = true
seoul->dr.topics = orders.*, payments
replication.factor = 3
```

**시험 함정**
- MM2가 기반으로 하는 프레임워크는 Kafka **Connect**다. Streams나 ksqlDB가 아니다.
- Kafka 4.x에서 MM1은 선택지가 아니다.

**실무 연결**
- MSK 사이의 복제는 MSK Connect에 MM2 커넥터를 등록하거나, dedicated 모드로 띄워서 할 수 있다.

---

## 3. 원격 토픽 이름 · ReplicationPolicy

**한 줄 정의**: 기본 `DefaultReplicationPolicy`는 원격 토픽을 `<소스별칭>.<토픽>`으로 이름 붙여 출처를 표시하고 양방향 루프를 막는다.

**비유**: 복사본에 찍는 "서울 지점 사본" 도장. 도장이 있으니 다시 서울로 복사하지 않는다(루프 방지).

**동작 원리**
- `seoul`의 `orders`는 대상 클러스터에서 `seoul.orders`가 된다(separator 기본값 `.`).
- Active-Active에서 `seoul.orders`는 이미 seoul 출처 표시가 있으므로 seoul로 되돌아가지 않는다.
- 전체 데이터를 보려는 컨슈머는 로컬 `orders`와 원격 `dr.orders`를 둘 다 구독한다(정규식 `.*orders`).
- **IdentityReplicationPolicy**(3.0+)는 이름을 그대로 둔다. 마이그레이션에는 편하지만 **루프를 막을 수 없어서 active-active에 쓰면 안 된다**.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `replication.policy.class` | **DefaultReplicationPolicy** | Identity는 이름 유지, 양방향 금지 |
| `replication.policy.separator` | **.** | `seoul.orders` |

**시험 함정**
- 기본 설정에서 `us-west`의 `clicks`는 `us-east`에 `us-west.clicks`로 생긴다.
- Identity 정책 + active-active 조합은 무한 복제 루프가 된다.
- 정책 이름은 Replication(복제)Policy다. Partition이 아니다.

**실무 연결**
- 온프레미스에서 MSK로 이관할 때는 Identity 정책을 써야 앱의 토픽 이름을 바꾸지 않아도 된다(단방향일 때만).
- DR 구성은 Default 정책 + `.*orders` 구독이 안전하다.

**내가 헷갈렸던 점**
- 원격 토픽 이름은 맞혔지만 **접두사를 붙이는 이유**를 빠뜨렸다.
  - 바로잡기: 이유는 두 가지다. ① 어느 클러스터에서 왔는지 출처를 표시한다. ② active-active에서 되돌려 보내지 않아 무한 루프를 막는다(로컬 토픽과 섞이지도 않는다).
- 정책 이름을 `DefaultPartitionPolicy`라고 썼다.
  - 바로잡기: 정확한 이름은 **`DefaultReplicationPolicy`**다.

---

## 4. 설정 · 토픽 config/ACL 동기화 · 필터

**한 줄 정의**: MirrorSourceConnector는 데이터뿐 아니라 새 토픽, 파티션 수, 토픽 설정, 일부 ACL까지 따라가 맞춘다. 무엇을 복제할지는 topics/groups 필터로 정한다.

**비유**: 사본을 만들 때 장부만 베끼는 게 아니라 장부의 양식(설정)과 열람 권한(ACL) 일부까지 따라 적는다. 다만 "쓰기 권한"은 복사원(MM2)만 가진다.

**동작 원리**
- 새 토픽과 그룹을 주기적으로 찾는다(10분).
- 원본 파티션 수가 늘면 원격 토픽도 늘린다.
- 토픽 설정과 ACL을 동기화한다. 단, **WRITE ACL은 복제하지 않는다**. 원격 토픽에는 MM2만 써야 하기 때문이다.
- 원격 토픽을 만들 때 RF는 원본을 따르지 않고 MM2 설정값(기본 **2**)을 쓴다.
- 필터
  - `topics`(기본 `.*`), `topics.exclude`: 기본으로 내부 토픽, `.*-internal`, `__.*` 등이 제외된다.
  - `groups`(기본 `.*`), `groups.exclude`

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `replication.factor` (원격 토픽) | **2** | 원본 RF를 따르지 않음 → 운영은 3 |
| `checkpoints/heartbeats/offset-syncs.topic.replication.factor` | **3** | MM2 내부 토픽 |
| `sync.topic.configs.enabled` | **true** | 토픽 설정 동기화 |
| `sync.topic.acls.enabled` | **true** | WRITE ACL은 제외 |
| `refresh.topics.interval.seconds` / `refresh.groups.interval.seconds` | **600 / 600** | 새 토픽·그룹 탐색 10분 |
| `topics` | `.*` | 복제 대상 |
| `groups.exclude` | `console-consumer-.*, connect-.*, __.*` | 그룹 제외 |

**시험 함정**
- 원격 토픽 RF 기본값은 3이 아니라 **2**다. 원본과 같지도 않다.
- MM2는 WRITE ACL을 복제하지 않는다.
- 원본 파티션을 3에서 6으로 늘리면 원격도 따라 늘어난다. 키→파티션 매핑이 바뀌는 문제는 원본과 똑같이 생긴다.
- 새로 만든 토픽은 최대 10분 뒤에 복제가 시작될 수 있다.

**실무 연결**
- DR용 MSK에 원격 토픽이 RF 2로 생기지 않도록 `replication.factor = 3`을 명시한다.
- Debezium 내부 토픽(스키마 히스토리 등)은 필터로 포함할지 제외할지 의식적으로 정한다.

---

## 5. 오프셋 변환 · 체크포인트

**한 줄 정의**: 원본과 대상의 오프셋은 서로 다르다. 그래서 MM2는 offset-syncs와 checkpoints로 컨슈머 그룹 오프셋을 번역하고, 옵션이 켜져 있으면 대상의 `__consumer_offsets`에 써 준다.

**비유**: 원본 책 120쪽이 사본 책에서는 87쪽이다. 쪽 번호가 다르니 "번역표"가 필요하다.

**동작 원리**
- 오프셋이 다른 이유: 대상 토픽은 나중에 시작했고, 트랜잭션 마커·컴팩션·재시도 때문에 번호가 어긋난다. 원본 오프셋을 그대로 쓰면 페일오버 때 중복이나 유실이 생긴다.
- 흐름
  1. MirrorSourceConnector가 가끔 (원본 오프셋 ↔ 대상 오프셋) 쌍을 `mm2-offset-syncs.<target>.internal`에 쓴다. 이 토픽은 기본적으로 **원본** 클러스터에 있다.
  2. MirrorCheckpointConnector가 원본 그룹의 커밋 오프셋을 읽어 번역한 뒤, **대상** 클러스터의 `<source>.checkpoints.internal`에 쓴다.
  3. `sync.group.offsets.enabled=true`이면 번역한 오프셋을 대상 `__consumer_offsets`에 **직접** 쓴다. 단, 그 그룹이 대상에서 **활성(접속 중)이 아닐 때만** 쓴다.
  4. 3번이 꺼져 있으면 `RemoteClusterUtils.translateOffsets()`로 checkpoint를 읽어 수동으로 seek한다.
- 번역은 근사치다(offset-syncs가 띄엄띄엄 기록됨). 그래서 페일오버 때 약간의 **중복**은 생길 수 있지만 유실 쪽으로 틀리지는 않는다. 컨슈머가 멱등하게 처리해야 한다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `emit.checkpoints.enabled` / `emit.checkpoints.interval.seconds` | **true / 60** | `<source>.checkpoints.internal`(대상) |
| `sync.group.offsets.enabled` / `sync.group.offsets.interval.seconds` | **false / 60** | 대상 `__consumer_offsets`에 직접 씀 |
| `offset-syncs.topic.location` | **source** | `mm2-offset-syncs.<target>.internal` |

암기: "**기록은 켜져 있고**(emit.checkpoints true), **써 주기는 꺼져 있다**(sync.group.offsets false)."

**시험 함정**
- "원본과 대상 오프셋은 같다"는 틀린 보기다.
- 페일오버 후 `auto.offset.reset=earliest`로 처음부터 읽으면 중복이 폭증한다. 정답은 checkpoint 번역이다.
- checkpoint는 있는데 대상 그룹 오프셋이 비어 있다면 원인은 `sync.group.offsets.enabled=false`(기본값)다.
- 대상에서 그 그룹이 이미 접속 중이면 sync가 덮어쓰지 않는다.

**실무 연결**
- Debezium 파이프라인을 새 MSK로 옮길 때 Iceberg sink 그룹(`connect-<이름>`)을 이어받으려면 이 checkpoint가 핵심이다. 단, MM2 기본 `groups.exclude`가 `connect-.*`를 제외하므로 따로 포함시켜야 한다.
- 번역이 근사치이므로 Iceberg sink 쪽 멱등성(커밋 코디네이터)에 기댄다.

---

## 6. 하트비트 · 모니터링 · 대안

**한 줄 정의**: Heartbeat 커넥터로 복제 경로가 살아 있는지와 토폴로지를 확인하고, 지연 지표로 상태를 감시한다. Replicator, Cluster Linking, MSK Replicator가 대안이다.

**비유**: 지점이 본점에 1초마다 "살아 있음" 무전을 보낸다. 무전이 끊기면 복사 경로가 끊긴 것이다.

**동작 원리**
- MirrorHeartbeatConnector는 `heartbeats` 토픽에 주기적으로 쓴다.
  - 이 레코드가 대상까지 도착하면 경로가 살아 있다는 뜻이다.
  - `RemoteClusterUtils.upstreamClusters()`로 연결 토폴로지를 파악한다.
- 지표
  - `replication-latency-ms`: 원본 기록부터 대상 기록까지의 지연
  - `record-count`
  - `checkpoint-latency-ms`
  - 대상 쪽에서는 consumer lag처럼 본다.
- EOS: 3.5 이상에서는 dedicated 모드에서 `exactly.once.source.support`(KIP-618)로 정확히 한 번 복제를 할 수 있다.
- 대안
  - Confluent **Replicator**: Connect 기반 상용 제품
  - Confluent **Cluster Linking**: 브로커에 내장되어 있다. **오프셋과 토픽 이름을 그대로 보존**하므로 번역이 필요 없다(mirror topic).
  - AWS **MSK Replicator**

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `emit.heartbeats.interval.seconds` | **1** | `heartbeats` 토픽 |

**시험 함정**
- 하트비트 커넥터의 역할은 **복제 생존과 토폴로지 확인**이다. 오프셋 번역은 Checkpoint 커넥터의 일이다.
- 오프셋을 그대로 보존하는 건 MM2가 아니라 Cluster Linking이다.

**실무 연결**
- DR 대시보드에는 `replication-latency-ms`와 heartbeats 도착 여부를 올린다.
- MSK끼리 복제라면 관리형 MSK Replicator와 MM2를 비교해 고른다.

---

## 복습에서 새로 헷갈린 점
- (D27 저녁 모의고사 Q14) 그룹 오프셋 번역을 Source로 고름 → Source는 **offset-syncs 대응표(재료)** 만 남기고, 그걸로 컨슈머 오프셋을 **번역해 `<src>.checkpoints.internal`에 쓰는 건 Checkpoint**. 클러스터마다 같은 메시지 오프셋 번호가 다르기 때문(A 1000 ↔ B 640). 확인 문제 ✅.
- (D24 저녁) 데이터(us.orders)를 복사하는 커넥터와 그룹 오프셋을 번역하는 커넥터를 구분 못 함 → **Source = 짐(레코드·토픽 설정·ACL), Checkpoint = 책갈피(`us.checkpoints.internal`), Heartbeat = 맥박(`heartbeats`)**. "us.orders만 멈춤" → Source 고장.

- (D20 저녁 복습) 오프셋 변환 커넥터를 존재하지 않는 'MirrorOffsetConnector'로, 변환된 그룹 오프셋 토픽을 `mm2-offsets.<src>.internal`로 고름 → **MirrorCheckpointConnector**가 `<src>.checkpoints.internal`에 기록(컨슈머 책갈피). `mm2-offsets`는 Source 커넥터 자신의 복제 진행 위치. MM2 커넥터는 Source·Checkpoint·Heartbeat 3개뿐.

## 관련 노트
- [01-kafka-basics.md](01-kafka-basics.md)
- [02-broker-topic-kraft.md](02-broker-topic-kraft.md) — rack awareness, 클러스터 구성
- [03-producer.md](03-producer.md)
- [04-consumer.md](04-consumer.md) — 커밋 오프셋, seek
- [05-admin-client.md](05-admin-client.md)
- [06-internals.md](06-internals.md)
- [07-reliability.md](07-reliability.md) — Stretch 클러스터의 min.insync.replicas·acks=all
- [08-exactly-once.md](08-exactly-once.md)
- [09-connect.md](09-connect.md) — MM2가 올라타는 프레임워크, KIP-618
- [11-security.md](11-security.md) — ACL(MM2 ACL 동기화)

## 출처
- Apache Kafka 문서 Geo-Replication: https://kafka.apache.org/documentation/#georeplication
- MirrorCheckpoint 설정(기본값): https://kafka.apache.org/39/generated/mirror_checkpoint_config.html
- Red Hat Streams MirrorMaker 2 설정 표: https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/3.0/html/using_streams_for_apache_kafka_on_rhel/assembly-mirrormaker-str
