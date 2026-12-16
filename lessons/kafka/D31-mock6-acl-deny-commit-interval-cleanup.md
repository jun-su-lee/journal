# D31 · 모의고사 6회 — 30일 결산 + ACL DENY · 커밋 주기 · cleanup.policy 다시 보기

!!! abstract "오늘 목표"
    1. ACL에서 **DENY가 언제나 이긴다**는 규칙을 그림 하나로 설명할 수 있다.
    2. "커밋 주기 3형제"(컨슈머 / Streams / Streams EOS)의 이름과 기본값을 구분한다.
    3. 토픽의 **기본 cleanup.policy가 delete**라는 것과, compact는 "따로 신청하는 것"임을 안다.

**지난 진도와의 연결**: 30일 계획은 어제(D30) 모의고사 5회 19/20으로 끝났어요. 오늘부터는 원할 때까지 모의고사를 계속해요. 5회에서 틀린 문제(ACL DENY)와 설정 카드에서 두 번 연속 헷갈린 두 설정을 먼저 정리하고, 대화에서 **모의고사 6회 20문항**을 풀어요. 10분이면 읽어요.

## 30일 결산 — 점수 추이

```
모의고사 (20점 만점)
1회 D25  ███████████████      15
2회 D27  █████████████████    17
3회 D28  ███████████████████  19
4회 D29  ██████████████████   18
5회 D30  ███████████████████  19
```

| 구분 | 상태 |
|---|---|
| 모의고사 | 15 → 17 → 19 → 18 → 19 (최근 3회 평균 18.7/20 ≈ 93%) |
| 강한 영역 | 프로듀서 흐름·acks·멱등, 오프셋 커밋, 복제·ISR, MM2 이름 규칙, 운영 지표 |
| 남은 약점 (자주 흔들림) | 설정 **이름** 외우기(`partitioner.class`/`interceptor.classes`, `process.roles`, `seek()` 인자), Streams 기본값(`commit.interval.ms`, grace), ACL 평가 규칙, `cleanup.policy` 기본값 |
| 앞으로 | 매일 아침 모의고사 20문항 + 복습. 약점은 카드와 복습에서 계속 섞어 내요 |

---

## 1. ACL — DENY는 거부권이다

**한 줄 정의**: 어떤 요청에 대해 맞는 ACL 중 **DENY가 하나라도 있으면 거부**, DENY가 없고 ALLOW가 있으면 허용, 아무것도 없으면 거부(기본).

**비유**: 회의에서 찬성(ALLOW)이 아무리 많아도, **거부권(DENY) 한 표**면 안건이 통과하지 못해요. 누가 먼저 투표했는지, 와일드카드(`User:*`)인지 특정인인지도 상관없어요.

```mermaid
flowchart TD
  R["요청: User:bob 이 토픽 t 에 Write"] --> M["t 에 맞는 ACL 모두 모으기<br/>(리터럴 + 접두사 + 와일드카드 *)"]
  M --> D{"DENY 가 하나라도 맞나?"}
  D -- 예 --> X["❌ 거부"]
  D -- 아니오 --> A{"ALLOW 가 맞나?"}
  A -- 예 --> O["✅ 허용"]
  A -- 아니오 --> N["❌ 거부<br/>(allow.everyone.if.no.acl.found=false 기본)"]
```

| 흔한 오해 | 실제 |
|---|---|
| 먼저 만든 ACL이 이긴다 | 순서는 의미 없음 |
| 더 구체적인 주체(`User:bob`)가 와일드카드(`User:*`)보다 우선 | 구체성도 의미 없음 — DENY면 끝 |
| 나중에 만든 ALLOW가 덮어쓴다 | 덮어쓰지 않음. DENY를 **삭제**해야 풀림 |
| ACL이 없으면 다 허용 | 기본은 거부. `allow.everyone.if.no.acl.found=true`일 때만 허용 |

```bash
# 인턴만 빼고 모두 쓰기 허용
kafka-acls.sh --bootstrap-server b:9092 --add --allow-principal 'User:*' --operation Write --topic t
kafka-acls.sh --bootstrap-server b:9092 --add --deny-principal  User:intern --operation Write --topic t
# → intern 은 거부(DENY 우선), 나머지는 허용
```

!!! warning "시험 함정"
    보기에 "가장 최근 ACL", "더 구체적인 principal", "ALLOW가 먼저 매칭"이 나오면 전부 오답이에요. **DENY > ALLOW > (없음 = 거부)** 한 줄만 기억하세요.

!!! tip "실무 연결"
    MSK에서 IAM이 아닌 SASL/SCRAM + Kafka ACL을 쓸 때, "전체 허용 + 특정 서비스 차단" 패턴이 바로 이 규칙에 기대요. Debezium 커넥터 계정에 `User:*` ALLOW가 걸려 있어도 DENY가 하나 있으면 쓰기가 막혀요.

---

## 2. 커밋 주기 3형제 — 누가, 몇 초마다?

**한 줄 정의**: "오프셋(또는 트랜잭션)을 얼마나 자주 커밋하나"를 정하는 설정은 **주체에 따라 이름과 기본값이 달라요**.

```mermaid
flowchart LR
  C["일반 컨슈머<br/>enable.auto.commit=true"] -->|"auto.commit.interval.ms"| C1["5초 (5000)"]
  S["Kafka Streams<br/>at_least_once"] -->|"commit.interval.ms"| S1["30초 (30000)"]
  E["Kafka Streams<br/>exactly_once_v2"] -->|"commit.interval.ms"| E1["0.1초 (100)"]
```

| 주체 | 설정 이름 | 기본값 | 왜 그 값? |
|---|---|---|---|
| 일반 컨슈머 (자동 커밋) | `auto.commit.interval.ms` | 5000 ms | 다음 `poll()` 때 5초 지났으면 커밋 |
| Streams, `at_least_once` | `commit.interval.ms` | 30000 ms | 커밋이 비싸니 드물게, 장애 시 재처리 감수 |
| Streams, `exactly_once_v2` | `commit.interval.ms` | **100 ms** | 커밋 = 트랜잭션 커밋 → 그 전까지 `read_committed` 소비자에게 결과가 **안 보임** → 지연을 줄이려 짧게 |

**외우는 법**: 이름 — Streams에는 `auto.`가 없다("Streams는 자동이 아니라 스스로 커밋"). 숫자 — **5 / 30 / 0.1초**, "EOS는 결과가 커밋돼야 보이니까 가장 자주".

!!! warning "시험 함정"
    "Streams에서 EOS를 켰더니 다운스트림 지연이 늘었다, 무엇을 줄이나?" → `commit.interval.ms`. `auto.commit.interval.ms`는 Streams가 쓰지 않아요(Streams는 내부 컨슈머의 자동 커밋을 끔).

---

## 3. cleanup.policy — 기본은 delete

**한 줄 정의**: 토픽의 오래된 데이터를 정리하는 방식. **기본 `delete`**(시간·크기 리텐션으로 세그먼트 삭제), `compact`(키별 최신값만 남김), 또는 둘 다 `delete,compact`.

**비유**: `delete` = 유통기한 지난 신문을 통째로 버림. `compact` = 사람마다 최신 주소 카드 한 장만 남기고 옛 카드를 버림.

| 값 | 무엇을 기준으로 지우나 | 누가 이걸 쓰나 |
|---|---|---|
| `delete` (**기본**) | `retention.ms`(7일) / `retention.bytes`(-1=무제한) 넘은 **닫힌 세그먼트** | 보통 이벤트 토픽 전부 |
| `compact` | 같은 키의 옛 값(키별 최신값 유지) | `__consumer_offsets`, Streams changelog, Connect 내부 토픽, CDC 최신 상태 토픽 |
| `delete,compact` | 둘 다 | 키별 최신값 + 기간 제한 |

```mermaid
flowchart LR
  N["토픽 생성<br/>(설정 안 함)"] --> D["cleanup.policy = delete<br/>(브로커 log.cleanup.policy 기본)"]
  I["카프카/Streams/Connect가<br/>내부 토픽 생성"] --> CP["cleanup.policy = compact<br/>(만들 때 명시)"]
```

**왜 헷갈렸나**: `__consumer_offsets`나 changelog처럼 **자주 보는 내부 토픽이 compact**라서 기본도 compact처럼 느껴져요. 그 토픽들은 만들 때 compact를 **명시**한 거예요. 브로커 기본 `log.cleanup.policy=delete`.

!!! warning "시험 함정"
    "설정 없이 만든 토픽의 cleanup.policy?" → **delete**. 브로커 설정 이름은 `log.cleanup.policy`, 토픽 설정은 `cleanup.policy`(브로커=`log.`+토픽 이름 규칙).

!!! tip "실무 연결"
    Debezium CDC 토픽을 Iceberg로 싱크하면 보통 `delete`(기간 보관)로 충분해요. "키별 최신 상태"를 다른 서비스가 처음부터 다시 읽어야 한다면 `compact`를 명시해서 만들어요. Debezium의 schema history 토픽은 무한 보관이 필요해 `retention.ms=-1` 같은 설정을 따로 줘요.

---

## 한눈에 요약

1. ACL: **DENY > ALLOW > 아무것도 없음(거부)**. 순서·구체성 무관.
2. 컨슈머 자동 커밋 `auto.commit.interval.ms` **5 s**.
3. Streams `commit.interval.ms` **30 s**, `exactly_once_v2`면 **100 ms**.
4. 토픽 기본 `cleanup.policy` = **delete**; compact는 내부 토픽처럼 명시해야 함.
5. 모의고사 점수 15→17→19→18→19 — 이제 설정 이름 정확도가 마지막 퍼즐.

## 출처

- [Apache Kafka — Authorization and ACLs](https://kafka.apache.org/documentation/#security_authz)
- [Apache Kafka — Kafka Streams configs (`commit.interval.ms`)](https://kafka.apache.org/documentation/streams/developer-guide/config-streams.html)
- [Apache Kafka — Consumer configs (`auto.commit.interval.ms`)](https://kafka.apache.org/documentation/#consumerconfigs)
- [Apache Kafka — Topic configs (`cleanup.policy`)](https://kafka.apache.org/documentation/#topicconfigs)

문제(모의고사 6회 20문항)는 대화에서 풀어요.
