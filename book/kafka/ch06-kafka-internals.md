# 6장 · Kafka Internals — 카프카 내부 들여다보기

!!! abstract "이 장 한 줄"
    브로커 안에서 **누가 결정하고(컨트롤러), 누가 복제하고(리더·팔로워·ISR), 요청이 어떻게 흐르고(네트워크·I/O 스레드·purgatory), 데이터가 디스크에 어떻게 놓이는지(세그먼트·인덱스·컴팩션)** 를 따라가요. 개발자 시험에서도 설정 문제의 "왜"가 전부 이 장에서 나와요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x(KRaft 전용, ZooKeeper 제거)로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 클러스터 멤버십"] --> B["② 컨트롤러"]
  B --> C["③ 복제<br/>리더·팔로워·ISR"]
  C --> D["④ 요청 처리<br/>Produce·Fetch"]
  D --> E["⑤ 물리 저장<br/>파티션 배치·세그먼트"]
  E --> F["⑥ 파일 포맷·인덱스"]
  F --> G["⑦ 컴팩션·툼스톤"]
```

---

## ① 클러스터 멤버십 — 누가 살아 있나

| 2판 (ZooKeeper) | 4.x (KRaft) |
|---|---|
| 브로커가 ZooKeeper에 임시 노드(ephemeral znode) 등록 | 브로커가 컨트롤러에 **등록 + 하트비트** |
| 세션 끊기면 노드 사라짐 → 탈퇴 | `broker.heartbeat.interval.ms`(2초)로 보내고 `broker.session.timeout.ms`(9초) 조용하면 펜싱 |

브로커 ID(`node.id`)는 고유해야 하고, 같은 ID로 다시 뜨면 이전 브로커의 파티션을 그대로 이어받아요.

## ② 컨트롤러 — 클러스터의 결정권자

```
controller 쿼럼 (예: 3대, Raft 투표)
  active controller ──쓰기──▶ __cluster_metadata (메타데이터 로그)
        │                         ▲
        │ 리더 선출·토픽 생성·ISR 변경   │ 브로커들이 fetch해서 최신 지도 유지
        ▼                         │
   브로커 1, 2, 3 … (observer) ──────┘
```

- 2판은 "ZooKeeper 기반 컨트롤러 1대 + KRaft 소개" 구성이었는데, 4.x에선 **KRaft만** 남았어요.
- 컨트롤러가 바뀌어도 메타데이터 로그를 이미 들고 있어서 장애 조치가 빨라요.
- 상태 확인은 `kafka-metadata-quorum.sh describe --status / --replication`.

## ③ 복제 — 리더 한 명, 팔로워 여럿

| 개념 | 한 줄 |
|---|---|
| 리더 레플리카 | 모든 produce(그리고 기본적으로 fetch)를 받는 파티션 대표 |
| 팔로워 | 리더에게 fetch 요청을 보내 따라 씀 |
| ISR | `replica.lag.time.max.ms`(30초) 안에 따라잡은 레플리카 모임 — **개수가 아니라 시간** 기준 |
| 선호 리더 | 레플리카 목록 첫 번째. `auto.leader.rebalance.enable`로 주기적으로 되돌림 |
| HW | ISR 모두가 가진 위치. 컨슈머는 HW 전까지만 읽음 |

팔로워에서 읽기(KIP-392)는 `replica.selector.class` + `broker.rack` / 컨슈머 `client.rack`으로 켜요.

## ④ 요청 처리 — 식당 주방

```
클라이언트 ─TCP─▶ acceptor ─▶ 네트워크 스레드(3) ─▶ 요청 큐(500) ─▶ I/O 스레드(8)
                                   ▲                              │
                                   └──── 응답 큐 ◀────────────────┘
                     바로 못 끝나는 요청(acks=all, fetch.min.bytes 미달) → purgatory 대기
```

| 요청 | 핵심 |
|---|---|
| Metadata | **아무 브로커**나 응답 → 클라이언트가 리더를 알아냄 |
| Produce | **리더만** 받음. 아니면 `NOT_LEADER_OR_FOLLOWER` → 클라이언트가 메타데이터 갱신 후 재시도 |
| Fetch | HW까지만 돌려줌, 페이지 캐시 → 소켓 **zero-copy**(TLS면 불가) |

## ⑤ 물리 저장 — 디렉터리와 세그먼트

- 파티션 = `log.dirs/토픽-번호/` 디렉터리. 레플리카는 브로커(그리고 랙)에 골고루 흩뿌려요.
- 데이터는 세그먼트(`<base offset>.log`)로 나뉘고, **활성 세그먼트는 지우거나 압축하지 않아요**. 리텐션은 세그먼트 단위.
- 2판 이후 추가: **티어드 스토리지**(KIP-405, 3.9 GA) — 닫힌 세그먼트를 원격 저장소로 옮기고 로컬엔 최근 것만.

## ⑥ 파일 포맷·인덱스

| 파일 | 역할 |
|---|---|
| `.log` | 레코드 배치(v2). 배치 헤더에 프로듀서 ID·epoch·시퀀스, 트랜잭션 플래그 |
| `.index` | 오프셋 → 파일 위치 (sparse, `log.index.interval.bytes` 4 KB마다 한 줄) |
| `.timeindex` | 타임스탬프 → 오프셋 (`offsetsForTimes`가 사용) |

브로커는 프로듀서가 압축한 배치를 **그대로 저장·전송**해요(토픽 `compression.type`이 다르면 재압축). 배치를 눈으로 보려면 `kafka-dump-log.sh`.

## ⑦ 컴팩션 — 키마다 최신 값만

```
압축 전 (clean | dirty)          압축 후
k1=a k2=b k1=c k3=d k2=null  →  k1=c k3=d k2=null(툼스톤, delete.retention.ms 1일 뒤 사라짐)
```

- `cleanup.policy=compact`(기본은 delete). dirty 비율이 `min.cleanable.dirty.ratio`(0.5)를 넘으면 클리너 스레드가 동작.
- **키 없는 레코드는 압축 토픽에 못 들어가요**(InvalidRecordException). 삭제 = 키 + null 값(툼스톤).
- 최소/최대 대기: `min.compaction.lag.ms` / `max.compaction.lag.ms`.

!!! warning "2판 → 4.x에서 달라진 점"
    - ZooKeeper 멤버십·ZK 컨트롤러 → **KRaft 컨트롤러 쿼럼 + `__cluster_metadata`**(4.0에서 ZooKeeper 완전 제거).
    - 컨트롤러 에포크(ZK) → Raft 리더 에포크, 브로커 등록·펜싱은 하트비트 기반.
    - 티어드 스토리지가 실험 단계 소개에서 **GA**(3.9)로.
    - 메시지 포맷 v0/v1 지원 제거(4.0) → v2 레코드 배치만.

!!! tip "실무 연결"
    MSK의 `RequestHandlerAvgIdlePercent`(I/O 스레드)·`NetworkProcessorAvgIdlePercent`(네트워크 스레드)가 ④의 바쁨 지표예요. MSK는 TLS가 기본이라 zero-copy를 못 써 CPU가 더 들어요. 변경이 드문 Debezium 테이블 토픽에서 리텐션이 안 먹는 건 ⑤의 활성 세그먼트 때문이고, Debezium 스키마 히스토리·Connect 내부 토픽이 compact인 이유가 ⑦이에요.

## 시험 포인트 (CCDAK)

1. ISR은 **시간**(`replica.lag.time.max.ms` 30초) 기준, 컨슈머는 **HW**까지만 읽음.
2. Produce·Fetch는 **리더**로, Metadata는 아무 브로커나.
3. acks=all·fetch.min.bytes 대기 요청은 **purgatory**에서 기다림.
4. 리텐션·컴팩션은 **닫힌 세그먼트**만, 저트래픽 토픽은 `segment.ms`로 해결.
5. 압축 토픽: 키 필수, 툼스톤 = 키 + null, `delete.retention.ms` 1일.

## 더 보기

- 개념 노트: [6장 카프카 내부 메커니즘](../../notes/kafka/06-internals.md)
- 다음 요약: 7장 Reliable Data Delivery (acks·min.insync·unclean 선출, 신뢰성 있는 프로듀서·컨슈머)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka — Design (replication, log compaction)](https://kafka.apache.org/documentation/#design) · [Apache Kafka — KRaft](https://kafka.apache.org/documentation/#kraft) · [KIP-405 Tiered Storage](https://cwiki.apache.org/confluence/display/KAFKA/KIP-405%3A+Kafka+Tiered+Storage)
