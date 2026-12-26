# D41 · 모의고사 13회 — 오답 재정리: 오프셋 만료 · JSON 봉투 · 소스 오프셋 저장 · 창 개수 · 내부 이름 · REST Proxy

!!! abstract "오늘 목표"
    1. **커밋 오프셋이 사라지는 시점**(`offsets.retention.minutes`)과 Connect **소스 오프셋이 저장되는 주기**(`offset.flush.interval.ms`)를 "시계 두 개"로 구분한다.
    2. `JsonConverter`의 **schema+payload 봉투**가 기본으로 켜져 있다는 걸 그림으로 기억한다.
    3. Streams의 **커밋 주기 두 값(30초 / 100ms)**, **창 개수 계산**, **내부 토픽 이름 규칙**, REST Proxy **컨슈머 3단계**를 한 장씩 정리한다.

**지난 진도와의 연결**: 모의 12회 16/20(80%) — 11회 65%에서 올랐어요. 틀린 4개는 모두 **기본값·이름·계산**이었고, 변형에서 JSON 봉투와 오프셋 만료가 다시 흔들렸어요. 난이도는 그대로 두고 이 부분을 집중해서 봐요. 10~12분.

## 큰 그림

```mermaid
flowchart TB
  M["모의 12회 오답·흔들린 곳"] --> A["시계 ①<br/>그룹이 비면 커밋 오프셋 만료"]
  M --> B["시계 ②<br/>Connect 소스 오프셋 flush"]
  M --> C["JsonConverter<br/>schema+payload 봉투"]
  M --> D["Streams 커밋 주기<br/>ALO 30s · EOS 100ms"]
  M --> E["창 개수<br/>hopping = size ÷ advance"]
  M --> F["내부 이름<br/>app.id-이름-changelog"]
  M --> G["REST Proxy<br/>인스턴스 → 구독 → 읽기"]
```

---

## 1. 커밋 오프셋은 영원하지 않다 — `offsets.retention.minutes`

**한 줄 정의**: 그룹의 컨슈머가 **모두 떠나 그룹이 빈 뒤** 이 시간이 지나면 브로커(그룹 코디네이터)가 `__consumer_offsets`에서 그 그룹의 커밋 오프셋을 지워요. 기본 **10080분 = 7일**.

**비유**: 주차장(그룹 코디네이터)은 차가 빠진 자리의 "주차 위치 메모"를 7일만 보관해요. 7일 넘게 안 오면 메모를 버리고, 다시 오면 "처음 온 차" 취급이에요.

```
컨슈머 전부 종료 ─────── (그룹 Empty) ───────── 7일 ────────▶ 오프셋 삭제
                                                              │
다시 시작하면? ─ 7일 이내 → 마지막 커밋 위치부터 이어서
               └ 7일 이후 → 커밋 오프셋 없음 → auto.offset.reset 적용
                               latest(기본) = 끝부터(그 사이 데이터 건너뜀)
                               earliest     = 남아 있는 가장 오래된 것부터(재처리)
                               none         = NoOffsetForPartitionException
```

| 설정 | 어디 | 기본값 | 역할 |
|---|---|---|---|
| `offsets.retention.minutes` | 브로커 | **10080 (7일)** | 빈 그룹의 커밋 오프셋 보관 기간 |
| `offsets.topic.replication.factor` | 브로커 | 3 | `__consumer_offsets` 복제 수 |
| `offsets.topic.num.partitions` | 브로커 | 50 | `__consumer_offsets` 파티션 수 |

!!! warning "시험 함정"
    - 2.0 이전 기본은 1440분(1일)이었고, **2.0부터 7일**이에요. 옛 문제 은행엔 1일로 나오기도 해요.
    - 시계는 **그룹이 비었을 때부터** 돌아요. 컨슈머가 살아 있으면(그룹이 Stable) 오래 커밋하지 않아도 지워지지 않아요.
    - "만료 후 재시작"의 결과는 `auto.offset.reset`이 정해요 — 위 그림의 세 갈래.

!!! tip "실무 연결"
    MSK에서 배치성 컨슈머(주 1회 도는 Iceberg 적재 등)를 7일 넘게 세워 두면 오프셋이 사라져요. `earliest`면 보존 기간 안의 데이터를 통째로 재처리하니, 쉬는 기간이 길면 오프셋을 외부에 저장하거나 보관 기간을 늘려요.

## 2. Connect 소스 오프셋은 주기적으로 저장된다 — `offset.flush.interval.ms`

**한 줄 정의**: 소스 커넥터(예: Debezium)가 "원천에서 어디까지 읽었나"를 **워커가 60초마다**(`offset.flush.interval.ms` 기본 **60000**) 오프셋 저장소에 커밋해요.

```
소스 태스크 poll() → 레코드 + 소스 오프셋(binlog 위치 등) → 카프카로 전송
                                               │
              60초마다 flush ───────────────────┘  → offset.storage.topic (분산 모드)
                                                   → offset.storage.file.filename (단독 모드)
장애 → 재시작 → 마지막 flush 위치부터 다시 읽음 → 그 사이 레코드는 다시 보내짐(중복)
```

| 시계 | 누구의 진도 | 기본값 | 헷갈리는 짝 |
|---|---|---|---|
| `offset.flush.interval.ms` | **Connect 워커**(소스 오프셋) | **60000 (60초)** | |
| `auto.commit.interval.ms` | **일반 컨슈머** 자동 커밋 | 5000 (5초) | 이름에 commit |
| `commit.interval.ms` | **Kafka Streams** | 30000 / EOS 100 | 3절 |

```
외우기: "Connect는 1분(flush), 컨슈머는 5초(auto.commit), Streams는 30초(EOS면 0.1초)"
```

!!! warning "시험 함정"
    Connect 설정에는 `commit`이 아니라 **`flush`**가 들어가요. "소스 커넥터 재시작 후 일부 레코드가 다시 들어왔다" = 마지막 flush 이후 분량이 다시 전송된 것(기본은 at-least-once). 중복을 없애려면 소스 EOS(`exactly.once.source.support`)를 켜요.

## 3. `JsonConverter`는 기본으로 봉투를 씌운다 — `schemas.enable=true`

**한 줄 정의**: `JsonConverter`의 `schemas.enable` 기본값은 **true**라서, 값마다 `{"schema": …, "payload": …}` 봉투가 붙어요.

```
schemas.enable=true (기본)                     schemas.enable=false
┌───────────────────────────────┐              ┌──────────────────────┐
│ {"schema": {"type":"struct",  │              │ {"id": 7,            │
│             "fields":[…]},    │              │  "name": "kim"}      │
│  "payload": {"id": 7,         │              └──────────────────────┘
│              "name": "kim"}}  │               평범한 JSON (스키마 정보 없음)
└───────────────────────────────┘
 메시지마다 스키마가 같이 실림(크다)
```

| 설정 | 기본값 | 의미 |
|---|---|---|
| `key.converter` / `value.converter` | (워커에서 지정, 필수) | 바이트 ↔ Connect 데이터 변환 클래스 |
| `value.converter.schemas.enable` | **true** | JSON 봉투(schema+payload) |
| `key.converter.schemas.enable` | **true** | 키도 따로 설정 |

!!! warning "시험 함정"
    - "평범한 JSON을 원한다" → `value.converter.schemas.enable=false`. 키는 `key.converter.…`를 따로 꺼야 해요.
    - 반대로 **싱크가 봉투 없는 JSON을 읽는데 `true`면** "JsonConverter with schemas.enable requires schema and payload fields" 오류로 태스크가 실패해요.
    - 컨버터는 워커 기본값을 두고 **커넥터마다 덮어쓸 수 있어요**(`value.converter=…`를 커넥터 설정에).

!!! tip "실무 연결"
    Debezium + JsonConverter 기본 설정이면 이벤트마다 스키마가 실려 토픽이 몇 배 커져요. 그래서 실무는 Avro/Protobuf + Schema Registry(스키마는 ID만)를 쓰거나, JSON이면 `schemas.enable=false`로 꺼요.

## 4. Streams 커밋 주기 — 두 숫자

| `processing.guarantee` | `commit.interval.ms` 기본 | 아래에서 보이는 것 |
|---|---|---|
| `at_least_once` (기본) | **30000 (30초)** | 오프셋·상태 flush 주기 |
| `exactly_once_v2` | **100 (0.1초)** | 트랜잭션 커밋 주기 = `read_committed` 소비자가 결과를 보는 지연 |

```
EOS: [ 트랜잭션 열기 ─ 처리·출력 ─ 100ms ─ 커밋 ] → read_committed 컨슈머에게 보임
     커밋 전까지 출력은 LSO 뒤에 숨어 있음 → 주기를 늘리면 지연↑ 처리량↑
```

!!! warning "시험 함정"
    지난 회차에 ALO 기본을 100으로 적었어요. **100은 EOS일 때만** — "정확히 한 번은 자주 커밋해야 빨리 보인다"로 기억해요.

## 5. 창이 몇 개에 걸치나 — hopping · tumbling · session

```
hopping: size 10분, advance 5분
 창A [00 ─────── 10)
 창B      [05 ─────── 15)
 창C           [10 ─────── 20)
 레코드 07분 →  A, B 두 창에 들어감      개수 = size ÷ advance = 2
```

| 창 | 정의 | 레코드 하나가 들어가는 창 수 |
|---|---|---|
| tumbling | size = advance, 겹침 없음 | 1 |
| hopping | size > advance, 겹침 | **size ÷ advance** (나누어떨어질 때) |
| session | 비활성 간격(gap)으로 끊김, 크기 가변 | 1 (가까운 세션은 합쳐짐) |
| sliding (join·`SlidingWindows`) | 두 레코드의 시간 차가 기준 | — |

```
session: gap 5분, 이벤트 10:00, 10:03, 10:10
  10:00 ─ 10:03 (3분 차, 같은 세션) │ 10:10 (7분 차 > 5분 → 새 세션)  ⇒ 세션 2개
```

!!! warning "시험 함정"
    hopping 개수를 "advance 한 칸 = 창 1개"로 세면 1이 나와요. **창 길이 동안 몇 번 새 창이 시작되나** = size ÷ advance.

## 6. Streams 내부 토픽 이름 — `<application.id>-<이름>-<종류>`

```
application.id = fraud
  .groupByKey().aggregate(…, Materialized.as("txn-sum"))
        └─ changelog 토픽:   fraud-txn-sum-changelog
  .groupBy(…, Grouped.as("by-card"))
        └─ repartition 토픽: fraud-by-card-repartition
```

| 순서 | 1 | 2 | 3 |
|---|---|---|---|
| 들어가는 것 | application.id | 저장소/연산자 이름 | `changelog` / `repartition` |

```
외우기: "누구의(app) → 무엇(store) → 무슨 용도(changelog)" — 소유자가 맨 앞, 용도가 맨 뒤
```

이름을 안 주면 `KSTREAM-AGGREGATE-STATE-STORE-0000000003` 같은 자동 번호가 들어가서, 토폴로지가 바뀌면 이름이 바뀌어요 → 그래서 실무에선 이름을 꼭 줘요.

## 7. REST Proxy로 읽기 — 인스턴스 → 구독 → 읽기

```
① POST /consumers/billing                    → 그룹 billing 안에 컨슈머 인스턴스 생성
                                                응답: instance_id, base_uri
② POST /consumers/billing/instances/c1/subscription   {"topics":["orders"]}
③ GET  /consumers/billing/instances/c1/records        → 레코드
④ (끝나면) DELETE /consumers/billing/instances/c1
```

| 동작 | 상태 있음? | 경로 |
|---|---|---|
| 쓰기 | 없음 | `POST /topics/orders` (바로 가능) |
| 읽기 | **있음**(컨슈머 인스턴스가 REST Proxy 서버에 살아 있음) | 위 ①→②→③ |

!!! warning "시험 함정"
    **읽기는 `GET /topics/…/records`로 바로 못 해요.** 먼저 인스턴스를 만들어야 해요(쓰기와 다른 점). 인스턴스는 그 REST Proxy 서버에 붙어 있으니, 로드밸런서 뒤에서는 같은 서버로 가야 해요.

## 한눈에 요약

1. 빈 그룹의 커밋 오프셋은 `offsets.retention.minutes`(기본 7일) 뒤 삭제 → 재시작 시 `auto.offset.reset`.
2. Connect 소스 오프셋은 `offset.flush.interval.ms`(60초)마다 저장 → 장애 시 그 사이분 중복.
3. `JsonConverter` `schemas.enable` 기본 **true**(봉투), 평범한 JSON은 false.
4. Streams `commit.interval.ms` 30초(ALO) / 100ms(EOS), hopping 창 수 = size ÷ advance.
5. 내부 토픽 = `<app.id>-<이름>-changelog|repartition`, REST Proxy 읽기 = 인스턴스 → 구독 → records.

## 출처

- [Apache Kafka — Broker configs (`offsets.retention.minutes`)](https://kafka.apache.org/documentation/#brokerconfigs_offsets.retention.minutes)
- [Apache Kafka — Connect worker configs (`offset.flush.interval.ms`)](https://kafka.apache.org/documentation/#connectconfigs_offset.flush.interval.ms)
- [Apache Kafka — Kafka Streams configs (`commit.interval.ms`)](https://kafka.apache.org/documentation/streams/developer-guide/config-streams.html#commit-interval-ms)
- [Apache Kafka — Streams DSL windowing](https://kafka.apache.org/documentation/streams/developer-guide/dsl-api.html#windowing)
- [Confluent — Kafka Connect converters (JsonConverter)](https://docs.confluent.io/platform/current/connect/userguide.html#connect-configuring-converters)
- [Confluent — REST Proxy API v2](https://docs.confluent.io/platform/current/kafka-rest/api.html)

문제는 대화에서 풀어요.
