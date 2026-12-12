# D27 · 모의고사 2회 — 넓게 한 번 훑기

!!! abstract "오늘 목표"
    1. 1회에서 덜 나온 영역(컨슈머 fetch·리밸런스, 로그 정리, Connect·MM2, 보안·운영, Streams 리파티션)을 **표 한 장씩**으로 다시 떠올린다.
    2. 각 영역에서 시험이 노리는 **함정 한 줄**을 안다.
    3. 대화에서 **모의고사 2회 20문항**을 실제 시험처럼(문항당 1분 30초) 푼다.

**지난 진도와의 연결**: D25 저녁에 모의고사 1회(15/20)를 마치고, D26은 전부 복습했어요. 오늘은 2회예요. 이 페이지는 **10분 안에** 훑고 바로 문제로 가요. (1회 오답 정리는 [D25 자료](D25-mock1-headers-rest-proxy.md)에 있어요.)

## 큰 그림 — 시험 5영역과 오늘 훑을 칸

```mermaid
flowchart TB
  subgraph F["① 기본·파티셔닝"]
    F1["로그 정리<br/>retention · compaction"]
  end
  subgraph P["② 프로듀서"]
    P1["에러 처리<br/>NOT_LEADER · 쿼터"]
  end
  subgraph C["③ 컨슈머·리밸런스"]
    C1["fetch 설정"]
    C2["assignor · KIP-848"]
  end
  subgraph T["④ 트랜잭션·스키마·Streams"]
    T1["리파티션 · GlobalKTable"]
    T2["SR FULL"]
  end
  subgraph O["⑤ 플랫폼·운영"]
    O1["Connect 내부 토픽 · Converter"]
    O2["MM2 · ACL · KRaft 도구"]
  end
```

---

## 1. 컨슈머 fetch — "얼마나 모아서 받을까"

**한 줄 정의**: 컨슈머가 브로커에 "데이터 주세요(Fetch)"라고 할 때, **최소 얼마·최대 얼마·얼마나 기다릴지**를 정하는 설정들.

**비유**: 택배 기사에게 "상자가 **최소 N개** 모이면 와 주세요, 그래도 **0.5초** 넘으면 그냥 오세요, 한 번에 **트럭 한 대**까지만."

| 설정 | 뜻 | 기본값 |
|---|---|---|
| `fetch.min.bytes` | 이만큼 모일 때까지 브로커가 응답을 미룸 | 1 byte |
| `fetch.max.wait.ms` | 위 조건이 안 차도 이 시간 지나면 응답 | 500 ms |
| `fetch.max.bytes` | 한 Fetch 응답 **전체** 상한 | 50 MB |
| `max.partition.fetch.bytes` | **파티션 하나당** 상한 | 1 MB |
| `max.poll.records` | `poll()` 한 번이 돌려주는 레코드 수 (네트워크와 무관) | 500 |

!!! warning "시험 함정"
    - "요청 수를 줄이고 싶다" → `fetch.min.bytes`를 **키운다**(브로커가 모아서 줌). `max.poll.records`는 네트워크 요청 수와 상관없어요.
    - `fetch.max.bytes`(전체) vs `max.partition.fetch.bytes`(파티션당) — 범위 단어 **partition**을 꼭 보세요.

!!! tip "실무 연결"
    MSK에서 Iceberg sink 컨슈머가 작은 Fetch를 너무 자주 보내면 브로커 CPU(요청 처리 스레드)가 올라가요. `fetch.min.bytes`를 수십 KB로 올리면 지연 조금과 맞바꿔 요청 수가 줄어요.

---

## 2. 리밸런스 — assignor와 새 그룹 프로토콜(KIP-848)

**한 줄 정의**: 그룹 멤버가 바뀔 때 파티션을 다시 나누는 일. **누가 나누는지**와 **한 번에 다 뺏는지/조금씩 옮기는지**가 핵심.

```mermaid
flowchart LR
  subgraph Classic["classic 프로토콜"]
    L["그룹 리더 컨슈머가<br/>assignor로 계산"]
    E["eager: 전부 반납 후 재배정<br/>(stop-the-world)"]
    I["cooperative: 옮길 것만 반납<br/>(증분, 2단계)"]
  end
  subgraph New["consumer 프로토콜 (KIP-848)"]
    B["브로커의 그룹 코디네이터가 계산<br/>(서버 측 assignor)"]
    H["하트비트로 조금씩 조정<br/>전역 멈춤 없음"]
  end
```

| 항목 | classic | consumer (KIP-848, 4.0 GA) |
|---|---|---|
| 켜는 법 | 기본값 (`group.protocol=classic`) | `group.protocol=consumer` |
| 배정 계산 | 클라이언트(그룹 리더)의 `partition.assignment.strategy` | **브로커**(`group.remote.assignor`로 uniform/range 고름) |
| 기본 assignor | `[RangeAssignor, CooperativeStickyAssignor]` | 서버 측 uniform |
| 생존 판정 | 클라이언트 `session.timeout.ms`(45 s) | 브로커 `group.consumer.session.timeout.ms`(45 s) — 클라이언트 설정은 **안 씀** |

| assignor | 특징 |
|---|---|
| `RangeAssignor` | 토픽별로 연속 구간 배정, eager |
| `RoundRobinAssignor` | 골고루, eager |
| `StickyAssignor` | 이전 배정 최대 유지, 그래도 eager |
| `CooperativeStickyAssignor` | sticky + **증분(cooperative)** — 안 옮기는 파티션은 계속 처리 |

!!! warning "시험 함정"
    - "sticky"라는 이름만 보고 증분이라고 고르면 틀려요. 증분은 **Cooperative**StickyAssignor.
    - KIP-848 모드에서는 클라이언트의 `partition.assignment.strategy`, `session.timeout.ms`, `heartbeat.interval.ms`를 설정해도 쓰지 않아요(서버 설정이 결정).

!!! tip "실무 연결"
    Debezium·Connect 워커가 롤링 재시작될 때 eager 리밸런스면 모든 태스크가 잠깐 멈춰요. Connect는 자체 증분 협력 리밸런싱을 쓰고, 일반 컨슈머 앱은 CooperativeSticky나 KIP-848로 멈춤을 줄여요.

---

## 3. 로그 정리 — 삭제(delete) vs 압축(compact), 그리고 unclean 선출

**한 줄 정의**: 오래된 데이터를 **시간/크기로 지우거나(delete)**, **키마다 최신 값만 남기거나(compact)**.

**비유**: delete = 오래된 신문 버리기. compact = 주소록 — 사람(키)마다 **최신 주소만** 남김. 툼스톤(값이 null) = "이 사람 주소록에서 지워 주세요" 쪽지.

| 설정 | 뜻 | 기본값 |
|---|---|---|
| `retention.ms` | 이 시간 지난 **세그먼트** 삭제 | 7일 |
| `retention.bytes` | **파티션당** 크기 상한(넘으면 오래된 세그먼트부터 삭제) | -1(무제한) |
| `cleanup.policy` | `delete` / `compact` / `delete,compact` | delete |
| `delete.retention.ms` | 압축 후 **툼스톤**을 남겨 두는 시간 | 1일 |
| `min.cleanable.dirty.ratio` | 미압축 비율이 이걸 넘으면 압축 시작 | 0.5 |
| `unclean.leader.election.enable` | ISR 밖 레플리카도 리더가 될 수 있나 | false |

```mermaid
sequenceDiagram
  participant P as 프로듀서
  participant L as compacted 토픽
  P->>L: key=u1, value=A
  P->>L: key=u1, value=B
  P->>L: key=u1, value=null (툼스톤)
  Note over L: 압축 → u1은 툼스톤 하나만 남음
  Note over L: delete.retention.ms 지나면 툼스톤도 사라짐 → 키 완전 삭제
```

!!! warning "시험 함정"
    - `retention.bytes`는 **토픽 전체가 아니라 파티션당**. 그리고 삭제 단위는 레코드가 아니라 **세그먼트**라서 딱 맞게 잘리지 않아요.
    - unclean 선출이 꺼져 있으면(기본) ISR이 다 죽었을 때 파티션은 **오프라인**(가용성 포기, 유실 없음). 켜면 반대(가용성, 유실 가능).

!!! tip "실무 연결"
    Debezium은 삭제 이벤트 뒤에 **툼스톤**을 하나 더 보내요(`tombstones.on.delete=true`). 그래야 compacted 토픽에서 그 키가 결국 사라져요.

---

## 4. Connect·MM2 — "누가 바이트로 바꾸고, 어디에 상태를 두나"

| 개념 | 한 줄 |
|---|---|
| **Converter** | Connect 내부 데이터 ↔ 바이트. `key.converter` / `value.converter` (프로듀서 `serializer` 아님!) |
| **SMT** | 레코드 한 건씩 가볍게 변형(필드 추가·이름 변경·라우팅). 포맷 변환 담당 아님 |
| 분산 모드 내부 토픽 | `config.storage.topic`(커넥터 설정), `offset.storage.topic`(소스 오프셋), `status.storage.topic`(상태) — 모두 **compacted** |
| 싱크 커넥터 오프셋 | 일반 컨슈머 그룹 `connect-<커넥터 이름>`으로 `__consumer_offsets`에 |
| `errors.tolerance` | 기본 `none`(바로 실패), `all`이면 건너뛰고 DLQ 가능 |

```mermaid
flowchart LR
  subgraph A["클러스터 A (source)"]
    T["orders"]
    G["그룹 g1 오프셋"]
  end
  subgraph B["클러스터 B (target)"]
    RT["A.orders"]
    CK["A.checkpoints.internal"]
    HB["heartbeats"]
  end
  T -- "MirrorSourceConnector<br/>데이터 복제" --> RT
  G -- "MirrorCheckpointConnector<br/>오프셋 변환" --> CK
  A -- "MirrorHeartbeatConnector" --> HB
```

| MM2 구성 요소 | 하는 일 |
|---|---|
| MirrorSourceConnector | 토픽 **데이터**·설정·ACL 복제 |
| MirrorCheckpointConnector | 컨슈머 그룹 **오프셋을 대상 기준으로 변환**해 checkpoints 토픽에 기록(옵션으로 그룹에 직접 동기화) |
| MirrorHeartbeatConnector | 연결 생존 확인용 heartbeats |
| DefaultReplicationPolicy | 대상 토픽 이름 = `<소스 별칭>.<토픽>` (IdentityReplicationPolicy면 이름 그대로) |

!!! warning "시험 함정"
    "Avro로 쓰려면 `value.serializer`를 바꾼다" ❌ — Connect에서는 **`value.converter`** (+ `value.converter.schema.registry.url`).

!!! tip "실무 연결"
    Debezium → MSK → Iceberg sink 파이프라인에서 포맷 문제는 거의 항상 **converter** 설정(소스와 싱크가 같은 converter를 써야 함)에서 나와요.

---

## 5. 보안·운영 — 최소 권한, 쿼터, 리더 변경, KRaft 도구

| 상황 | 기억할 것 |
|---|---|
| 컨슈머 ACL 최소 | **Topic READ + Group READ** (그룹 이름에도 권한 필요) |
| 프로듀서 ACL 최소 | Topic WRITE (+ 트랜잭션이면 TransactionalId WRITE, 멱등만이면 추가 없음 — 3.0+) |
| 쿼터 초과 | 에러가 아니라 **지연**: 브로커가 응답에 `throttle_time_ms`를 싣고 그만큼 채널을 멈춤 |
| 리더가 아닌 브로커로 보냄 | 브로커는 **전달하지 않음** → `NOT_LEADER_OR_FOLLOWER` → 클라이언트가 메타데이터 갱신 후 재시도 |
| 리더 쏠림 정리 | 데이터 이동 없이 `kafka-leader-election --election-type PREFERRED` (자동: `auto.leader.rebalance.enable`) |
| 데이터 위치 이동 | `kafka-reassign-partitions` |
| KRaft 쿼럼 상태 | `kafka-metadata-quorum --bootstrap-server … describe --status` / `--replication` |
| 프로그램으로 토픽 생성 | `Admin.createTopics(List.of(new NewTopic(name, partitions, (short) rf)))` |

!!! warning "시험 함정"
    - "쿼터를 넘으면 예외가 난다" ❌ — **느려질 뿐**.
    - "브로커가 리더에게 대신 전달한다" ❌ — 카프카 브로커는 프록시가 아니에요.

---

## 6. Streams 리파티션·GlobalKTable + Schema Registry FULL

| 상황 | 결과 |
|---|---|
| `map()` / `selectKey()` 뒤 `groupByKey()`·조인 | 키가 바뀌었을 **수 있으니** 내부 **repartition 토픽** 생성 |
| `mapValues()` 뒤 `groupByKey()` | 키 그대로 → 리파티션 **없음** |
| KStream–KTable 조인 | **코-파티셔닝** 필요(파티션 수 같아야 함) |
| KStream–**GlobalKTable** 조인 | 모든 인스턴스가 **전체 사본** → 코-파티셔닝 불필요, 키 선택 함수로 조인 키 지정, 작은 참조 테이블에 적합 |

| SR 모드 | 허용 변경 | 업그레이드 순서 |
|---|---|---|
| BACKWARD (기본) | 필드 삭제, default 있는 필드 추가 | 컨슈머 먼저 |
| FORWARD | 필드 추가, default 있는 필드 삭제 | 프로듀서 먼저 |
| FULL | **default 있는 필드만** 추가·삭제 | 순서 무관 |

!!! warning "시험 함정"
    FULL은 BACKWARD와 FORWARD를 **둘 다** 만족해야 해서, default 없는 필드는 추가도 삭제도 안 돼요. 타입 변경(int→string)은 어느 모드든 대부분 불가.

---

## 한눈에 요약

1. fetch: `fetch.min.bytes`(모아 받기) / `fetch.max.bytes`(전체) / `max.partition.fetch.bytes`(파티션당).
2. 증분 리밸런스 = **Cooperative**Sticky, KIP-848은 브로커가 배정하고 클라이언트 assignor·session timeout을 안 씀.
3. `retention.bytes`는 파티션당·세그먼트 단위, 툼스톤은 `delete.retention.ms`(1일) 뒤 사라짐, unclean 기본 off → 오프라인.
4. Connect 포맷 = **converter**, 내부 토픽 3개(config/offset/status), MM2 오프셋 변환 = Checkpoint.
5. 쿼터 = 지연, 비리더 = 에러 후 재시도, 리더 쏠림 = preferred election, GlobalKTable = 코-파티셔닝 불필요, FULL = default 필드만.

## 출처

- [Apache Kafka — Consumer configs](https://kafka.apache.org/documentation/#consumerconfigs) · [Topic configs](https://kafka.apache.org/documentation/#topicconfigs)
- [KIP-848 — The Next Generation of the Consumer Rebalance Protocol](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)
- [Apache Kafka — Kafka Connect](https://kafka.apache.org/documentation/#connect) · [Geo-replication (MirrorMaker 2)](https://kafka.apache.org/documentation/#georeplication)
- [Apache Kafka — Authorization and ACLs](https://kafka.apache.org/documentation/#security_authz) · [Quotas](https://kafka.apache.org/documentation/#design_quotas)
- [Confluent — Schema Evolution and Compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
- 출제 경향 참고: [Tech Exam Lexicon — CCDAK sample questions](https://techexamlexicon-com.pages.dev/confluent/ccdak/sample-questions/)

문제는 대화에서 풀어요.
