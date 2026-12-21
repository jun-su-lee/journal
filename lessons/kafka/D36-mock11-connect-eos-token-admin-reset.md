# D36 · 모의고사 11회 — "직접 쓰는 이름" 5종 + Connect 오류 처리·테스트·관측 지도

!!! abstract "오늘 목표"
    1. 모의 10회에서 **직접 써야 해서 놓친 이름 5개**(Connect EOS 워커 설정, 위임 토큰 접속법, `createPartitions`, `--by-duration`, `describe --replication`)를 **상황 → 이름**으로 바로 꺼낸다.
    2. 카드에서 놓친 **내부 토픽 기본값**(`__transaction_state` 50, `transactional.id` 7일)을 `__consumer_offsets`와 짝으로 외운다.
    3. 시험 비중이 큰데 덜 본 영역 — **Connect 오류 처리·컨버터·SMT, 클라이언트 테스트 도구, 클라이언트 지표** — 를 지도 한 장으로 잡는다.

**지난 진도와의 연결**: 모의 10회는 15/20. 시나리오·순서·코드는 전부 맞혔고, 틀린 5개 중 4개가 **"이름을 직접 쓰는 주관식"** 이었어요(0/4). 오늘은 이름을 **문장 하나에 묶어** 외워요. 10~12분.

## 큰 그림

```mermaid
flowchart TB
  S["시험 상황"] --> A{"무엇을 하려나?"}
  A -->|"소스 커넥터를 EOS로"| E["워커: exactly.once.source.support=enabled<br/>커넥터: exactly.once.support=required"]
  A -->|"Spark·배치 잡이 토큰으로 접속"| T["SASL/SCRAM + tokenauth=true<br/>username=토큰ID, password=HMAC"]
  A -->|"파티션 수 늘리기(코드)"| P["Admin.createPartitions()<br/>NewPartitions.increaseTo(n)"]
  A -->|"N분 전으로 되감기"| R["--reset-offsets --by-duration PT30M"]
  A -->|"컨트롤러 노드별 Lag"| Q["kafka-metadata-quorum.sh describe --replication"]
  A -->|"덜 본 영역"| X["Connect 오류·컨버터·SMT<br/>테스트 도구 · 클라이언트 지표"]
```

---

## 1. Connect EOS — 설정이 **두 층**

**한 줄 정의**: 소스 커넥터의 정확히 한 번은 **워커(클러스터 전체)** 가 먼저 켜 주고, **커넥터** 가 "나 EOS 필요해"라고 요구하는 두 단계예요.

**비유**: 건물(워커)에 스프링클러 배관을 먼저 깔아야(`enabled`) 각 사무실(커넥터)이 "우리 방도 스프링클러 필수"(`required`)라고 요구할 수 있어요.

| 층 | 설정 | 값 / 기본값 | 메모 |
|---|---|---|---|
| 워커 (분산 모드만) | `exactly.once.source.support` | `disabled`(기본) → `preparing` → `enabled` | 기존 클러스터는 **두 번 롤링**: 전부 `preparing` → 전부 `enabled` |
| 커넥터 | `exactly.once.support` | `requested`(기본) / `required` | `required`인데 커넥터가 지원 못 하면 생성 실패 |
| 커넥터 | `transaction.boundary` | `poll`(기본) / `interval` / `connector` | 트랜잭션을 어디서 끊을지 |

```
외우기 문장: "워커는 소스(source) 지원(support)을 켜고(enabled), 커넥터는 지원을 요구(required)한다"
            exactly.once.source.support=enabled   /   exactly.once.support=required
```

!!! warning "시험 함정"
    - `processing.guarantee=exactly_once_v2`는 **Kafka Streams** 설정이에요. Connect가 아니에요.
    - 워커 설정 이름엔 **`source`가 들어가고**, 커넥터 설정엔 없어요.
    - 싱크 쪽 EOS는 Connect 프레임워크 설정이 아니라 **커넥터 구현**(멱등 쓰기·오프셋을 대상 시스템에 저장)에 달렸어요.

!!! tip "실무 연결"
    Debezium(MSK Connect)을 EOS로 돌리려면 워커 수준 설정이 필요해요. Iceberg 싱크는 커밋할 때 오프셋을 Iceberg 스냅샷 속성에 같이 적어 중복을 막아요(커넥터 구현 쪽 EOS).

## 2. 위임 토큰 — "SCRAM 옷을 입은 토큰"

**한 줄 정의**: 카프카가 **직접 발급하는 가벼운 비밀번호 쌍**(토큰 ID + HMAC). 수백 개 Spark 익스큐터가 Kerberos 없이 접속할 때 써요.

```
① 발급 (Kerberos·mTLS 등 "진짜" 인증으로 접속한 상태에서)
   kafka-delegation-tokens.sh --bootstrap-server b:9092 --create \
     --max-life-time-period -1 --command-config admin.properties \
     --renewer-principal User:spark-driver
   → TOKENID=abc..  HMAC=xyz..

② 익스큐터 접속 설정
   security.protocol=SASL_SSL
   sasl.mechanism=SCRAM-SHA-512
   sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
       username="abc.." password="xyz.." tokenauth="true";
```

| 항목 | 기억할 것 |
|---|---|
| 접속 방식 | **SASL/SCRAM** + `tokenauth="true"` (username = 토큰 ID, password = HMAC) |
| 브로커 필수 | `delegation.token.secret.key`(옛 이름 `...master.key`) — 모든 브로커·컨트롤러에 같은 값 + SCRAM 메커니즘 켜기 |
| 수명 | `delegation.token.expiry.time.ms` 1일(갱신 필요) · `delegation.token.max.lifetime.ms` 7일(최대) |
| 금지 | **토큰으로 인증한 연결에서는 새 토큰 발급·갱신 불가** (토큰으로 토큰을 무한 복제하지 못하게) |

!!! warning "시험 함정"
    OAUTHBEARER(외부 OAuth 서버 토큰)·PLAIN과 헷갈리게 내요. **카프카가 발급 → SCRAM으로 사용**이 짝이에요.

## 3. 파티션 늘리기 — `createPartitions`

**한 줄 정의**: 이미 있는 토픽의 파티션 **수를 늘리는** Admin API는 이름이 "create"예요(파티션을 **만들어 붙이니까**).

```java
admin.createPartitions(
    Map.of("orders", NewPartitions.increaseTo(12))   // 6 → 12, 줄이기는 불가
).all().get();
```

| 하려는 일 | 코드 / CLI |
|---|---|
| 파티션 수 늘리기 | `createPartitions(Map<String, NewPartitions>)` / `kafka-topics.sh --alter --topic orders --partitions 12` |
| 토픽 설정 바꾸기 | `incrementalAlterConfigs(...)` / `kafka-configs.sh --alter --add-config` |
| 새 토픽 만들기 | `createTopics(List.of(new NewTopic("orders", 12, (short) 3)))` |

!!! warning "시험 함정"
    - `num.partitions`는 **자동 생성 토픽의 기본값**(브로커 설정)이라 기존 토픽엔 영향 없어요.
    - 늘리면 **키 → 파티션 매핑이 바뀌어** 같은 키의 옛 레코드와 새 레코드가 다른 파티션에 있을 수 있어요.

## 4. 오프셋 되감기 — `--by-duration`

**한 줄 정의**: "지금으로부터 **얼마 전**" = `--by-duration` + ISO-8601 기간(`PnDTnHnMnS`). "**특정 시각**" = `--to-datetime`.

| 원하는 위치 | 옵션 | 값 예 |
|---|---|---|
| 30분 전 | `--by-duration` | `PT30M` (1시간 `PT1H`, 하루 `P1D`) |
| 특정 시각 | `--to-datetime` | `2026-12-22T07:00:00.000` |
| 처음 / 끝 | `--to-earliest` / `--to-latest` | – |
| 오프셋 개수만큼 앞뒤 | `--shift-by` | `-100` (시간 아님!) |
| 정확한 오프셋 | `--to-offset` | `1000` |

```
kafka-consumer-groups.sh --bootstrap-server b:9092 --group g1 --topic orders \
  --reset-offsets --by-duration PT30M --dry-run     # 미리보기(기본)
                                      --execute     # 실제 적용
```

!!! warning "시험 함정"
    - 그룹이 **활성 상태(멤버 있음)면 리셋 거부** — 컨슈머를 먼저 멈춰요.
    - `--execute`가 없으면 아무것도 안 바뀌어요(dry-run이 기본).
    - `PT`의 **T**: 시·분·초 앞에는 T가 꼭 있어야 해요(`P30M`은 30**개월**!).

## 5. `describe --status` vs `--replication` — 다시 한 번

```
describe --status       → 한 줄 요약: LeaderId · LeaderEpoch · HighWatermark · MaxFollowerLag · CurrentVoters
describe --replication  → 노드마다 한 줄: NodeId · DirectoryId · LogEndOffset · Lag · LastFetchTimestamp · Status
```

외우기: **"표(행이 여러 개)면 replication, 한 장 요약이면 status"**. 열 이름에 `NodeId`·`Lag`가 보이면 무조건 `--replication`이에요.

## 6. 카드에서 놓친 내부 토픽 기본값 — 짝으로

| 내부 토픽 | 파티션 기본 | RF | min.isr | 관련 만료 |
|---|---|---|---|---|
| `__consumer_offsets` | `offsets.topic.num.partitions` **50** | 3 | – | 오프셋 보관 `offsets.retention.minutes` 7일 |
| `__transaction_state` | `transaction.state.log.num.partitions` **50** | 3 | `transaction.state.log.min.isr` **2** | `transactional.id.expiration.ms` **7일** |

외우기: **"내부 토픽 둘 다 50·3, 잊히는 데 둘 다 7일"**. (멱등 프로듀서 ID 만료 `producer.id.expiration.ms`만 **1일**)

---

## 7. 덜 본 영역 지도 ① — Connect 오류 처리·컨버터·SMT

```mermaid
flowchart LR
  subgraph SRC["소스 커넥터"]
    P1["poll()"] --> T1["SMT 체인<br/>(transforms 순서대로)"] --> C1["Converter<br/>(Connect 데이터 → 바이트)"] --> K1["Kafka"]
  end
  subgraph SNK["싱크 커넥터"]
    K2["Kafka"] --> C2["Converter<br/>(바이트 → Connect 데이터)"] --> T2["SMT 체인"] --> P2["put()"]
  end
```

| 주제 | 핵심 |
|---|---|
| 컨버터 | `key.converter` / `value.converter` (워커 기본, 커넥터에서 덮어쓰기). `JsonConverter`의 `schemas.enable=true`면 메시지마다 `{"schema":…, "payload":…}` 봉투가 붙어요. `AvroConverter`는 Schema Registry에 스키마 저장, 메시지엔 **매직 바이트 + 스키마 ID** |
| SMT | **레코드 하나씩** 가볍게 고치기(필드 추가·이름 변경·토픽 라우팅). 조인·집계는 못 함 → Streams. `predicates`(예: `TopicNameMatches`)로 조건부 적용 |
| 오류 허용 | `errors.tolerance` = `none`(기본, 첫 오류에 태스크 실패) / `all`(건너뛰고 계속) |
| 재시도 | `errors.retry.timeout`(기본 0 = 재시도 안 함, -1 = 무한) |
| 로그 | `errors.log.enable`, `errors.log.include.messages` |
| DLQ (싱크만) | `errors.deadletterqueue.topic.name`, 오류 맥락 헤더 `errors.deadletterqueue.context.headers.enable` |

!!! warning "시험 함정"
    DLQ는 **싱크 커넥터 전용**이고 컨버터·SMT 단계 오류에 적용돼요. `errors.tolerance=none`이면 DLQ 토픽을 적어도 태스크가 멈춰요.

## 8. 덜 본 영역 지도 ② — 테스트 도구

| 도구 | 무엇을 흉내 | 자주 쓰는 메서드 |
|---|---|---|
| `MockProducer` | 프로듀서 (브로커 없음) | `history()` 보낸 레코드 목록, `autoComplete`, `completeNext()` / `errorNext()` |
| `MockConsumer` | 컨슈머 | `assign()` / `rebalance()`, `updateBeginningOffsets()`, `addRecord()`, `schedulePollTask()` |
| `TopologyTestDriver` | Streams 토폴로지 전체 | `createInputTopic().pipeInput()`, `createOutputTopic().readKeyValuesToList()`, `getKeyValueStore()`, `advanceWallClockTime()` |
| Testcontainers / 임베디드 클러스터 | 진짜 브로커 | 통합 테스트용 |

`TopologyTestDriver`는 레코드를 **하나씩 동기 처리**하고 매 레코드 뒤에 커밋해요(그래서 캐시 때문에 출력이 늦어지는 일이 실제 앱보다 적어요).

## 9. 덜 본 영역 지도 ③ — 클라이언트 지표(관측)

| 어디 | 지표 | 뜻 |
|---|---|---|
| 프로듀서 | `record-error-rate`, `record-retry-rate` | 실패·재시도 |
| 프로듀서 | `request-latency-avg`, `record-queue-time-avg` | 브로커 응답 시간, 배치가 버퍼에서 기다린 시간 |
| 프로듀서 | `buffer-available-bytes`, `bufferpool-wait-time-ns-total` | 버퍼(`buffer.memory`)가 모자라 `send()`가 기다린 시간 |
| 컨슈머 | `records-lag`, `records-lag-max` | 파티션별 / 최대 lag (레코드 수) |
| 컨슈머 | `fetch-rate`, `fetch-latency-avg` | 가져오기 빈도·지연 |
| 컨슈머 | `commit-latency-avg`, `rebalance-rate-per-hour` | 커밋 지연, 리밸런스 빈도 |

관련 타임아웃 한 줄: `send()`가 메타데이터·버퍼를 기다리는 최대 시간 `max.block.ms` **60초** / 요청 하나 `request.timeout.ms` **30초** / 레코드 전체 `delivery.timeout.ms` **120초**(≥ `linger.ms` + `request.timeout.ms`).

!!! tip "실무 연결"
    MSK에선 `records-lag-max`와 CloudWatch `MaxOffsetLag`(그룹·토픽 수준)이 같은 신호예요. Debezium Connect 태스크가 자꾸 멈추면 먼저 `errors.tolerance`·DLQ 설정과 컨버터 일치(소스 Avro ↔ 싱크 Avro)를 봐요.

---

## 한눈에 요약

1. Connect EOS = 워커 `exactly.once.source.support=enabled` + 커넥터 `exactly.once.support=required`.
2. 위임 토큰 = 카프카 발급, **SCRAM + `tokenauth="true"`**, 토큰 연결로 새 토큰 못 만듦.
3. 파티션 늘리기 = `createPartitions(NewPartitions.increaseTo(n))`, 되감기 = `--by-duration PT30M`.
4. 노드별 LEO·Lag 표 = `describe --replication`, 한 장 요약 = `--status`.
5. Connect 오류 = `errors.tolerance` + DLQ(싱크만), 테스트 = Mock*·TopologyTestDriver, lag 지표 = `records-lag-max`.

## 출처

- [KIP-618 — Exactly-once support for source connectors](https://cwiki.apache.org/confluence/display/KAFKA/KIP-618%3A+Exactly-Once+Support+for+Source+Connectors) · [Apache Kafka — Connect configs](https://kafka.apache.org/documentation/#connectconfigs)
- [Apache Kafka — Delegation tokens](https://kafka.apache.org/documentation/#security_delegation_token)
- [Apache Kafka — Admin API `createPartitions`](https://kafka.apache.org/documentation/#adminapi) · [Basic ops: consumer group reset](https://kafka.apache.org/documentation/#basic_ops_consumer_group)
- [Apache Kafka — KRaft `kafka-metadata-quorum`](https://kafka.apache.org/documentation/#kraft_metadata_tool)
- [KIP-298 — Error handling in Connect (DLQ)](https://cwiki.apache.org/confluence/display/KAFKA/KIP-298%3A+Error+Handling+in+Connect)
- [Kafka Streams — Testing (TopologyTestDriver)](https://kafka.apache.org/documentation/streams/developer-guide/testing.html)
- [Apache Kafka — Monitoring (producer/consumer metrics)](https://kafka.apache.org/documentation/#monitoring)
- 출제 범위 참고: [A Guide to Cloud — CCDAK 영역 비중](https://www.aguidetocloud.com/guided/confluent-ccdak/)

문제는 대화에서 풀어요.
