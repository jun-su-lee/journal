# 10장 · Cross-Cluster Data Mirroring — 클러스터 간 데이터 미러링

🎬 [영상](https://claude.ai/artifact/JTurF12e7CadmJ6NT2RLJo) · 🃏 [그림카드](https://claude.ai/artifact/U7wTfkNrkcFcu4G2gHgV2Y) — claude.ai에서 열려요

!!! abstract "이 장 한 줄"
    클러스터를 **왜 여러 개** 두는지(지역·DR·규제·이관·집계)에서 출발해, 클러스터를 엮는 **아키텍처 패턴 4가지**와 그 트레이드오프를 보고, 표준 도구 **MirrorMaker 2**가 Connect 위에서 데이터·설정·컨슈머 오프셋을 어떻게 옮기는지, 다른 도구는 무엇이 있는지 정리해요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x(KRaft 전용, MM1 제거)로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 왜 여러<br/>클러스터?"] --> B["② 아키텍처<br/>패턴 4가지"]
  B --> C["③ MirrorMaker 2<br/>구조·설정"]
  C --> D["④ 오프셋 변환·<br/>페일오버"]
  D --> E["⑤ 운영·튜닝·<br/>보안"]
  E --> F["⑥ 다른<br/>미러링 도구"]
```

---

## ① 왜 클러스터를 여러 개 두나

| 이유 | 예 |
|---|---|
| **지역·리전 분리** | 사용자 가까이에 클러스터를 두고 지연을 줄임 |
| **재해 복구(DR)** | 한 데이터센터가 통째로 죽어도 다른 곳에서 이어서 처리 |
| **규제·데이터 주권** | 어떤 데이터는 그 나라 안에만 보관 |
| **클라우드 이관** | 온프레미스 → 클라우드(MSK)로 점진적으로 옮김 |
| **엣지 → 중앙 집계** | 매장·공장 등 작은 클러스터 데이터를 중앙 분석 클러스터로 모음 |

핵심 전제: 클러스터 **안**의 복제(리더·팔로워, 6~7장)는 같은 네트워크를 가정해요. 클러스터 **사이**는 느리고 끊기고 비싸서, 별도의 "미러링"이 필요해요.

## ② 아키텍처 패턴 4가지

```
Hub-and-Spoke          Active-Active           Active-Standby          Stretch Cluster
 [지역A]─┐              [A] ⇄ [B]               [A] ──▶ [B(대기)]       ┌─── 클러스터 1개 ───┐
 [지역B]─┼▶[중앙]        둘 다 쓰기 받음           평소엔 A만 씀             │ DC1   DC2   DC3  │
 [지역C]─┘              서로 미러링               장애 때 B로 전환          └──────────────────┘
```

| 패턴 | 장점 | 주의할 점 |
|---|---|---|
| **Hub-and-Spoke** | 단순. 지역은 로컬 데이터만, 중앙은 전체 | 지역끼리는 서로의 데이터를 못 봄 |
| **Active-Active** | 두 곳 모두 가까운 쪽에 쓰고 읽음, 자원 낭비 없음 | **충돌**(같은 키를 양쪽에서 수정), **무한 루프** 방지 필요 |
| **Active-Standby** | 가장 이해하기 쉬운 DR | 대기 클러스터가 놀고, **페일오버 시 오프셋·유실 문제** |
| **Stretch** | 동기 복제라 페일오버 때 유실 없음 | 미러링이 아니라 **클러스터 1개**. DC 간 지연이 낮아야 하고, 보통 3곳 이상 필요 |

설계 원칙 하나: 미러링 도구는 **대상(target) 쪽 가까이**에서 돌려요. 원격에서 읽다 실패하면 다시 읽으면 되지만, 원격으로 쓰다 실패하면 유실 위험이 커지기 때문이에요.

## ③ MirrorMaker 2 — Connect 위의 커넥터 묶음

```
원본 클러스터                MM2 (Kafka Connect)                       대상 클러스터
 orders ───────▶  MirrorSourceConnector     (데이터·토픽 설정·ACL) ──▶  seoul.orders
 그룹 오프셋 ───▶  MirrorCheckpointConnector (그룹 오프셋 번역)    ──▶  seoul.checkpoints.internal
                  MirrorHeartbeatConnector  (살아 있음 신호)      ──▶  heartbeats
```

| 요소 | 요점 |
|---|---|
| 실행 방식 | 전용 모드 `connect-mirror-maker.sh mm2.properties`, 또는 기존 distributed Connect에 커넥터 등록 |
| 원격 토픽 이름 | 기본 `DefaultReplicationPolicy` → `<소스별칭>.<토픽>`. 출처 표시 + active-active 루프 방지 |
| 이름 그대로 두기 | `IdentityReplicationPolicy` — 단방향 이관에 편하지만 루프를 못 막음 |
| 따라가는 것 | 새 토픽 발견, 파티션 수 증가, 토픽 설정, ACL(쓰기 권한은 제외) |
| 고르는 법 | `topics`, `topics.exclude`, `groups`, `groups.exclude` 정규식 |

```properties
clusters = seoul, dr
seoul.bootstrap.servers = seoul-b1:9092
dr.bootstrap.servers    = dr-b1:9092
seoul->dr.enabled = true
seoul->dr.topics  = orders.*
replication.factor = 3      # 원격 토픽 RF는 원본을 따르지 않으니 명시
```

자세한 설정 기본값은 [10장 개념 노트](../../notes/kafka/10-mirroring.md)의 표에 있어요.

## ④ 오프셋 변환과 페일오버 — 이 장의 핵심 난제

**문제**: 같은 메시지라도 원본의 오프셋 120이 대상에선 87일 수 있어요(대상은 늦게 시작했고, 트랜잭션 마커·재시도 등으로 번호가 어긋남). 그래서 원본 오프셋을 그대로 대상에서 쓰면 중복이나 유실이 생겨요.

```
원본  ... 118 119 [120] 121        MirrorSource가 가끔 (원본↔대상) 쌍을 기록   → offset-syncs
대상  ...  85  86  [87]  88        MirrorCheckpoint가 그룹 오프셋을 번역        → <src>.checkpoints.internal
                                  (옵션) 대상 그룹 오프셋에 직접 반영           → __consumer_offsets
```

| 페일오버 시 선택 | 결과 |
|---|---|
| 처음부터 다시 읽기 | 중복 폭증 |
| 끝(최신)부터 읽기 | 그 사이 데이터 유실 |
| **번역된 체크포인트에서 시작** | 약간의 중복만(번역이 근사치) → 컨슈머 멱등 처리로 흡수 |

또 하나: **비동기 미러링**이라 장애 순간 아직 안 넘어간 데이터는 대상에 없어요(RPO > 0). 페일오버 뒤 원래 클러스터를 되살릴 때(failback)는 그동안 쌓인 차이를 정리하는 절차가 필요해요.

## ⑤ 운영 — 배포·모니터링·튜닝·보안

| 주제 | 요점 |
|---|---|
| 배포 | 대상 쪽에 여러 인스턴스로 띄워 확장·장애 조치(Connect 워커처럼) |
| 모니터링 | 복제 지연(`replication-latency-ms`), 레코드 수, 체크포인트 지연, 대상 쪽 consumer lag, `heartbeats` 도착 여부 |
| 튜닝 | 원격 구간은 대역폭·지연이 문제 → 프로듀서 압축·`linger.ms`·배치 크기, 컨슈머 fetch 크기, 태스크 수(`tasks.max`) |
| 보안 | 클러스터 간 구간은 TLS 암호화 + 각 클러스터 인증(SASL/mTLS), MM2 계정에 필요한 ACL만 |

## ⑥ 다른 미러링 도구

| 도구 | 특징 |
|---|---|
| **Confluent Replicator** | Connect 기반 상용 복제기 |
| **Confluent Cluster Linking** | 브로커에 내장, **오프셋·토픽 이름을 그대로 보존**(번역 불필요) |
| **AWS MSK Replicator** | MSK 사이 관리형 복제 |
| 기타 | 클라우드·벤더별 복제 서비스, 직접 만든 consumer→producer 파이프 |

!!! warning "2판 → 4.x에서 달라진 점"
    - **MirrorMaker 1이 4.0에서 제거**됐어요. 2판이 비교하던 MM1(consumer + producer를 이어 붙인 단순 도구)은 이제 선택지가 아니에요.
    - 2판 때는 막 나왔던 **MM2(2.4+)** 가 표준이고, `IdentityReplicationPolicy`(3.0+), 대상 그룹 오프셋 자동 반영(`sync.group.offsets.enabled`, 2.7+)이 추가됐어요.
    - 전용 모드 MM2도 정확히 한 번 소스(KIP-618) 위에서 돌릴 수 있어요(3.5+).
    - ZooKeeper가 없어서 클러스터 메타데이터는 모두 KRaft 쿼럼이 관리해요. 미러링 개념 자체는 그대로예요.

!!! tip "실무 연결"
    서울 MSK → DR 리전 MSK는 Active-Standby예요. 원격 토픽이 RF 2로 생기지 않게 `replication.factor = 3`을 명시해요. Debezium → Iceberg sink 파이프라인을 새 클러스터로 옮길 때 sink 그룹(`connect-<이름>`)은 MM2 기본 `groups.exclude`에 걸려 빠지니 따로 넣어야 하고, 오프셋 번역이 근사치라 Iceberg 쪽 멱등 커밋에 기대요. 온프레미스 → MSK 단방향 이관이라면 이름을 유지하는 Identity 정책이 편해요.

## 시험 포인트 (CCDAK)

1. 패턴 이름과 그림을 짝지어요: Hub-and-Spoke·Active-Active·Active-Standby·Stretch(클러스터 1개).
2. MM2는 **Kafka Connect** 위의 커넥터 3개 — Source(데이터) / Checkpoint(그룹 오프셋) / Heartbeat(생존).
3. 원격 토픽 이름은 기본 `<소스별칭>.<토픽>`, 이유는 출처 표시 + 루프 방지.
4. 원본·대상 오프셋은 다르다 → 페일오버는 번역된 오프셋에서.
5. 미러링 도구는 대상 쪽에서 돌린다.

## 더 보기

- 개념 노트: [10장 미러링](../../notes/kafka/10-mirroring.md) · 관련: [9장 Kafka Connect](../../notes/kafka/09-connect.md), [7장 신뢰성](../../notes/kafka/07-reliability.md)
- 다음 요약: 11장 Securing Kafka (암호화·인증·인가·감사)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka — Geo-Replication](https://kafka.apache.org/documentation/#georeplication) · [KIP-382 MirrorMaker 2.0](https://cwiki.apache.org/confluence/display/KAFKA/KIP-382%3A+MirrorMaker+2.0) · [Apache Kafka 4.0 업그레이드 노트(MM1 제거)](https://kafka.apache.org/documentation/#upgrade_4_0_0) · [Confluent — Cluster Linking](https://docs.confluent.io/platform/current/multi-dc-deployments/cluster-linking/index.html)
