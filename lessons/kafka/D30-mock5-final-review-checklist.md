# D30 · 모의고사 5회 — 전 범위 최종 정리 + 시험 당일 체크리스트

!!! abstract "오늘 목표"
    1. 4회에서 틀린 **standby replica** 와 **interactive queries(`application.server`)** 를 장면 하나로 설명할 수 있다.
    2. Streams `commit.interval.ms`가 왜 **EOS에서 100 ms**로 짧아지는지 안다.
    3. 영역별 "이것만은" 표와 **시험 당일 체크리스트**로 30일 범위를 한 번에 훑는다.

**지난 진도와의 연결**: 어제 아침 모의고사 4회 18/20을 마쳤고, 틀린 두 문제(standby, application.server)는 변형으로 다시 맞혔어요. 오늘이 30일 계획의 마지막 날이라 **전 범위 지도 + 체크리스트**를 만들고, 대화에서 **모의고사 5회 20문항**을 풀어요. 이후(D31~)는 원할 때까지 모의고사를 계속해요. 12분이면 읽어요.

## 큰 그림 — 카프카 전체를 한 장으로

```mermaid
flowchart LR
  subgraph CL["클라이언트"]
    P["프로듀서<br/>acks · 멱등 · 배치 · 파티셔너"]
    C["컨슈머 그룹<br/>poll · 커밋 · 리밸런스"]
  end
  subgraph BR["클러스터 (KRaft)"]
    CTRL["컨트롤러 쿼럼<br/>메타데이터 로그"]
    B["브로커<br/>파티션 · 복제 · ISR · HW"]
    GC["그룹 코디네이터"]
    TC["트랜잭션 코디네이터"]
  end
  subgraph ECO["생태계"]
    SR["Schema Registry<br/>호환성 모드"]
    CN["Connect<br/>Converter · SMT · DLQ"]
    ST["Streams / ksqlDB<br/>KStream · KTable · 상태"]
    MM["MirrorMaker 2"]
  end
  P --> B
  B --> C
  C -.오프셋 커밋.-> GC
  P -.트랜잭션.-> TC
  CTRL -.메타데이터.-> B
  P -.스키마 ID.-> SR
  CN --> B
  ST --> B
  MM --> B
```

---

## 1. Standby replica — "상태 사본을 미리 데워 두는 예비 인스턴스"

**한 줄 정의**: `num.standby.replicas=N`이면 Streams가 각 상태 저장 태스크의 **로컬 상태(RocksDB) 사본을 다른 인스턴스 N곳에 미리 만들어** changelog를 계속 따라 읽게 한다. 장애가 나면 그 인스턴스가 **거의 복구 없이** 태스크를 넘겨받는다.

**비유**: 가게 장부(상태)가 있는 점원 A가 쓰러지면, 새 점원은 본사 보관소(changelog 토픽)에서 장부를 처음부터 베껴야 해요(느림). standby는 **옆 점원 B가 평소에 장부 사본을 같이 적어 두는 것** — A가 쓰러지면 B가 바로 이어받아요.

```mermaid
sequenceDiagram
  participant A as 인스턴스 A (active 태스크 0_1)
  participant CL as changelog 토픽
  participant B as 인스턴스 B (standby 0_1)
  A->>CL: 상태 변경 기록
  CL->>B: B가 계속 읽어 로컬 사본 갱신
  Note over A: A 장애
  B->>B: standby → active 승격 (남은 조금만 따라잡음)
  Note over B: standby가 없으면 새 인스턴스가<br/>changelog 전체를 처음부터 복원
```

| 설정 | 뜻 | 기본값 |
|---|---|---|
| `num.standby.replicas` | 상태 저장 태스크마다 둘 standby 사본 수 | **0** |
| `acceptable.recovery.lag` | 이만큼 이하로 뒤처진 인스턴스는 "따라잡았다"고 보고 active 배정 | 10000 (레코드) |
| `max.warmup.replicas` | 리밸런스 중 미리 데우는 임시 사본 수 | 2 |
| `replication.factor` (Streams) | changelog·리파티션 토픽의 RF | -1 (브로커 기본값 따름) |

!!! warning "시험 함정"
    - standby는 **changelog 토픽의 RF를 올리는 게 아니에요**(그건 Streams `replication.factor`). standby는 **클라이언트 쪽 로컬 상태 사본**이에요.
    - standby는 처리를 하지 않아요(입력 토픽을 읽지 않음). **복구 시간 단축**이 목적이에요.
    - 상태 없는 태스크(filter/map만)는 standby가 필요 없어요.

!!! tip "실무 연결"
    EKS 같은 곳에서 Streams 파드가 재시작될 때 RocksDB가 수 GB면 복원이 몇 분씩 걸려요. `num.standby.replicas=1`이면 다른 파드에 사본이 있어 장애 전환이 초 단위가 돼요. 대신 디스크·네트워크(changelog 읽기)를 두 배로 써요.

---

## 2. Interactive Queries — `application.server`로 "내 주소"를 알린다

**한 줄 정의**: Streams 앱의 상태 저장소를 **밖에서 조회**하는 기능. 키마다 상태가 어느 인스턴스에 있는지 다르므로, 각 인스턴스가 `application.server=host:port`로 자기 주소를 그룹 메타데이터에 실어 보내고, 조회를 받은 인스턴스는 키 주인을 찾아 **그쪽으로 요청을 넘긴다(직접 구현한 RPC/REST)**.

**비유**: 사물함(상태 저장소)이 여러 건물(인스턴스)에 나뉘어 있어요. 각 건물이 입구에 **"우리 건물 주소"(application.server)** 를 붙여 두면, 아무 건물에 가서 "키 42 사물함?" 하고 물어도 "그건 B 건물이에요, 주소 여기" 하고 안내해 줘요.

```
사용자 ──GET /count/42──► 인스턴스 A (application.server=a:8080)
                           │ streams.queryMetadataForKey("store", 42, serde)
                           │  → activeHost = b:8080 (키 42의 파티션은 B 담당)
                           └──HTTP 전달──► 인스턴스 B: store.get(42) → 7
```

| 무엇 | 어떻게 |
|---|---|
| 내 저장소 조회 | `streams.store(StoreQueryParameters.fromNameAndType("store", QueryableStoreTypes.keyValueStore()))` |
| 키 주인 찾기 | `streams.queryMetadataForKey(store, key, keySerializer)` → `activeHost()`, `standbyHosts()` |
| 내 주소 알리기 | `application.server=host:port` (기본 빈 문자열 = 알리지 않음) |
| 인스턴스 사이 통신 | **Kafka가 제공하지 않음** — REST 등을 직접 구현 |

!!! warning "시험 함정"
    - `bootstrap.servers`·`advertised.listeners`는 **브로커** 주소예요. Streams 인스턴스 주소는 **application.server**.
    - IQ는 **읽기 전용**이에요. 저장소에 쓰는 건 토폴로지만 해요.
    - standby가 있으면 장애 중에도 `standbyHosts()`에서 (조금 오래된) 값을 읽을 수 있어요.

---

## 3. Streams `commit.interval.ms` — 30초 vs 100 ms

**한 줄 정의**: Streams가 **오프셋을 커밋하고 상태 저장소·캐시를 flush하는 주기**. 기본 **30000 ms**, `processing.guarantee=exactly_once_v2`이면 **100 ms**.

**왜 EOS에서 짧은가**: EOS에서 커밋 = **트랜잭션 커밋**이에요. 다운스트림 `read_committed` 컨슈머는 커밋된 것만 보니까, 30초마다 커밋하면 결과가 **최대 30초 늦게** 보여요. 그래서 100 ms로 줄여 지연을 낮춰요.

| 설정 | 누구 | 뜻 | 기본값 |
|---|---|---|---|
| `commit.interval.ms` | **Streams** | 오프셋 커밋 + 저장소 flush 주기 | 30000 / **EOS 100** |
| `auto.commit.interval.ms` | 일반 컨슈머 | 자동 커밋 주기 (enable.auto.commit=true일 때) | 5000 |
| `offset.flush.interval.ms` | Connect 워커 | 소스 커넥터 오프셋 flush 주기 | 60000 |

**외우기**: "**커밋 3형제 — 컨슈머 5초, Streams 30초(EOS 0.1초), Connect 60초**". 이름에 `auto`가 붙으면 일반 컨슈머, `offset.flush`면 Connect.

---

## 4. 전 범위 "이것만은" 표

| 영역 | 꼭 기억 (Kafka 4.x 기준) |
|---|---|
| 프로듀서 | `acks=all`·`enable.idempotence=true` 기본(3.0+), `linger.ms` 5 ms(4.0+), `batch.size` 16 KB, `delivery.timeout.ms` 120 s ≥ linger + request.timeout(30 s), 멱등이면 in-flight ≤5에서 순서 보장 |
| 파티셔너 | 키 있으면 murmur2 해시 % 파티션 수, 키 없으면 내장 sticky(배치 단위로 바구니 채우기). `partitioner.class`(단수), `interceptor.classes`(복수) |
| 컨슈머 | `max.poll.interval.ms` 5분, `session.timeout.ms` 45 s, `heartbeat.interval.ms` 3 s, `max.poll.records` 500, `auto.offset.reset` latest(none=예외), 파티션당 `max.partition.fetch.bytes` 1 MB / 전체 `fetch.max.bytes` 50 MB |
| 리밸런스 | cooperative-sticky, static membership(`group.instance.id`), KIP-848 `group.protocol=consumer`(그룹 코디네이터가 서버에서 배정), revoked=커밋 OK / lost=커밋 금지 |
| 브로커·복제 | KRaft `process.roles`, `min.insync.replicas` 기본 1(실무 2), `unclean.leader.election.enable` false, 컨슈머는 **HW까지만** 읽음, ISR 탈락은 `replica.lag.time.max.ms`(30 s) 시간 기준 |
| 저장 | 세그먼트 `segment.bytes` 1 GB, 토픽 설정은 log. 없이(`segment.ms`, `retention.ms`), 브로커 `message.max.bytes` ↔ 토픽 `max.message.bytes`, 활성 세그먼트는 삭제·컴팩션 안 됨 |
| 컴팩션 | `cleanup.policy=compact`, 툼스톤 = 값 null, `delete.retention.ms` 1일 |
| EOS | 트랜잭션 코디네이터·`transactional.id`·epoch로 좀비 펜싱, `read_committed`는 **LSO까지**, `transaction.timeout.ms` 60 s ≤ 브로커 `transaction.max.timeout.ms` 15분 |
| Connect | Converter(직렬화) vs SMT(레코드 하나 가공) vs Predicate(조건), DLQ는 **싱크만** + `errors.tolerance=all`, 분산 모드 내부 토픽 3개(config·offset·status) |
| Schema Registry | 기본 BACKWARD → **컨슈머 먼저** 업그레이드, FORWARD → 프로듀서 먼저, FULL → 순서 무관(필드 추가·삭제는 기본값 필요), 와이어 포맷 = 매직 바이트 0 + 스키마 ID 4바이트 |
| Streams | KTable-KTable·KStream-KTable 조인은 코-파티셔닝 필요, **GlobalKTable은 불필요**, 윈도우 닫힘 = 끝 + grace, 테스트는 TopologyTestDriver(브로커 없음) |
| ksqlDB | push 쿼리 `EMIT CHANGES`(계속), pull 쿼리(현재값 한 번), persistent 쿼리(`CREATE ... AS SELECT`) |
| 보안 | SSL(암호화·mTLS 인증), SASL(PLAIN·SCRAM·GSSAPI·OAUTHBEARER), ACL은 DENY가 ALLOW보다 우선, 4.x 멱등 프로듀서는 토픽 WRITE만 |
| MM2 | 기본 정책이면 원격 토픽 이름 `소스별칭.토픽`, Checkpoint 커넥터가 그룹 오프셋 변환 |
| 운영 | `UnderReplicatedPartitions` > 0 경보, `OfflinePartitionsCount`, 컨슈머 `records-lag-max`, `kafka-consumer-groups --describe`로 LAG 확인 |

---

## 5. 시험 당일 체크리스트

```mermaid
flowchart TD
  A["전날: 이 표 + cheatsheet 한 번<br/>잠 충분히"] --> B["시작 전: 신분증 · 조용한 방 · 웹캠<br/>책상 위 정리 (온라인 감독)"]
  B --> C["90분 · 약 55~60문항<br/>문항당 평균 1.5분"]
  C --> D["1회차: 확실한 것만 풀고<br/>애매하면 표시(mark) 후 넘어가기"]
  D --> E["2회차: 표시한 문항<br/>보기 지우기(소거법)"]
  E --> F["남은 10분: 빈칸 없이 전부 찍기<br/>(오답 감점 없음)"]
```

| 체크 | 내용 |
|---|---|
| ☐ 버전 함정 | 보기에 ZooKeeper·`acks=1 기본`·`linger.ms=0 기본`이 나오면 옛 문제일 수 있어요. **문제가 묻는 맥락**(버전 언급)을 먼저 봐요 |
| ☐ "Select two" | 복수 정답 문항은 문장 끝을 꼭 확인 |
| ☐ 클라이언트 vs 브로커 | 같은 의미의 설정이 이름만 다른 경우(`message.max.bytes`/`max.message.bytes`, `transaction.timeout.ms`/`transaction.max.timeout.ms`) — **누가 설정하나** 먼저 |
| ☐ 최소 권한 / 가장 간단한 방법 | "most efficient", "minimum" 같은 단어가 있으면 가장 적은 변경을 고르기 |
| ☐ 순서 문제 | 트랜잭션 API: init → begin → send → sendOffsetsToTransaction → commit |
| ☐ 숫자 | 기본값은 이 페이지 4번 표 + cheatsheet의 "외우기" 섹션 |

!!! tip "실무 연결"
    시험 문제의 시나리오는 대개 "Debezium/MSK에서 겪어 본 장애"와 같은 모양이에요(커넥터 재시작 후 중복, 리밸런스 폭주, lag 증가). 낯선 문장이면 **"내 파이프라인이라면 어디서 막혔을까"** 로 바꿔 생각하면 보기가 줄어요.

---

## 모의고사 5회 범위 지도

1~4회를 섞은 **전 범위**예요(문제는 대화에서). 떠올려 볼 키워드만 적어요.

| 영역 | 떠올려 볼 키워드 |
|---|---|
| 프로듀서 | 키와 순서 · 재시도 안전성 · 배치 |
| 컨슈머 | 커밋 시점 · 컨슈머 수 vs 파티션 수 · 오프셋 리셋 |
| 브로커 | HW · LSO · unclean 선출 · 컴팩션 |
| Connect · SR | Converter · DLQ · 호환성과 업그레이드 순서 |
| Streams | 조인 조건 · standby · IQ · EOS 커밋 주기 |
| 보안 · 운영 · MM2 | 리스너 · ACL · 핵심 지표 · 원격 토픽 이름 |

## 한눈에 요약

1. `num.standby.replicas`(기본 0) = 상태 사본을 미리 데워 두는 **복구 시간 단축** 장치, changelog RF와 다름.
2. `application.server=host:port` = IQ에서 **내 주소 광고**, 인스턴스 간 통신은 직접 구현.
3. Streams `commit.interval.ms` 30 s, **EOS 100 ms** — 트랜잭션 커밋 주기 = 다운스트림 지연.
4. 커밋 3형제: 컨슈머 5 s · Streams 30 s(EOS 0.1 s) · Connect 60 s.
5. 시험장: 확실한 것 먼저 → 표시 → 소거법 → 빈칸 없이.

## 출처

- [Apache Kafka 4.1 — Kafka Streams configs (num.standby.replicas, commit.interval.ms, application.server, acceptable.recovery.lag, max.warmup.replicas)](https://kafka.apache.org/41/configuration/kafka-streams-configs/)
- [Apache Kafka — Streams Interactive Queries](https://kafka.apache.org/documentation/streams/developer-guide/interactive-queries)
- [Confluent — Configuring a Streams Application](https://docs.confluent.io/platform/7.3/streams/developer-guide/config-streams.html)
- [Confluent Certification (CCDAK 형식: 90분, 객관식)](https://confluent.io/certification)

문제는 대화에서 풀어요.
