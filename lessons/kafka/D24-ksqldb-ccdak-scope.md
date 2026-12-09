# D24 · ksqlDB 핵심 + CCDAK 범위 점검

!!! abstract "오늘 목표"
    1. ksqlDB의 **STREAM과 TABLE** 차이를 그림 한 장으로 말할 수 있다.
    2. 쿼리 3종(**persistent / push / pull**)을 "누가, 얼마나 오래, 결과가 어디로"로 구분한다.
    3. 시험 범위 체크리스트를 보고 **모의고사 전에 내가 약한 칸**을 안다.

**지난 진도와의 연결**: D21~D23에서 Java로 Kafka Streams 앱을 짰어요. ksqlDB는 **그 Streams 앱을 SQL로 쓰게 해 주는 서버**예요. 오늘은 밀린 복습이 많아서 개념을 3개로 줄였어요.

## 큰 그림

```mermaid
flowchart LR
  T1[("Kafka 토픽<br/>orders")] --> S["STREAM orders<br/>(이벤트 줄줄이)"]
  S -- "CREATE TABLE ... AS SELECT<br/>(persistent query)" --> TB["TABLE totals<br/>(키별 최신값)"]
  TB --> T2[("Kafka 토픽<br/>TOTALS + changelog")]
  subgraph KSQL["ksqlDB 서버 (안에서는 Kafka Streams 앱이 돈다)"]
    S
    TB
  end
  C1["대시보드"] -- "push query<br/>SELECT ... EMIT CHANGES" --> TB
  C2["웹 페이지"] -- "pull query<br/>SELECT ... WHERE id=42" --> TB
```

- 데이터는 여전히 **카프카 토픽**에 있다. ksqlDB는 그 위에 **이름(STREAM/TABLE)과 SQL**을 얹을 뿐.
- 결과를 계속 만들어 토픽에 쓰는 건 **persistent query**, 클라이언트가 결과를 받아 가는 건 **push / pull query**.

---

## 1. STREAM vs TABLE — 그리고 ksqlDB 실행 모델

**한 줄 정의**: STREAM은 **변하지 않는 이벤트의 끝없는 목록**(append-only), TABLE은 **키마다 지금 값**(같은 키가 오면 덮어씀).

**비유**: 통장.

- **STREAM** = 거래 내역(입금 +1만, 출금 −3천 …) — 한 줄도 지우지 않고 계속 쌓인다.
- **TABLE** = 잔액 — 사람(키)마다 숫자 하나, 거래가 오면 바뀐다.

D21의 **KStream / KTable** 과 똑같은 개념이에요.

| | STREAM | TABLE |
|---|---|---|
| 의미 | 사실(이벤트)의 연속 | 키별 최신 상태 |
| 같은 키가 또 오면 | 새 줄 추가 | 기존 값 **갱신** (값이 null이면 삭제 = tombstone) |
| Streams 대응 | `KStream` | `KTable` |
| 키 선언 | `KEY` (선택) | **`PRIMARY KEY` 필수** |
| 예 | 클릭, 주문, 결제 이벤트 | 사용자 프로필, 계좌 잔액, 집계 결과 |

```sql
-- 이미 있는 토픽 위에 이름만 붙이기 (데이터 복사 없음)
CREATE STREAM orders (order_id VARCHAR KEY, user_id INT, amount DOUBLE)
  WITH (KAFKA_TOPIC='orders', VALUE_FORMAT='AVRO');

CREATE TABLE users (user_id INT PRIMARY KEY, name VARCHAR)
  WITH (KAFKA_TOPIC='users', VALUE_FORMAT='JSON');
```

### 실행 모델 — ksqlDB 서버는 "Streams 앱을 대신 돌려 주는 곳"

```mermaid
flowchart TB
  CLI["ksql CLI / REST API"] --> SRV1 & SRV2
  subgraph CL["ksqlDB 클러스터 (같은 ksql.service.id)"]
    SRV1["서버 1<br/>Kafka Streams 런타임"]
    SRV2["서버 2<br/>Kafka Streams 런타임"]
  end
  CL <--> K[("Kafka 브로커<br/>입력·출력·내부 토픽")]
```

| 항목 | 내용 |
|---|---|
| 쿼리를 실제로 실행하는 것 | ksqlDB 서버 안의 **Kafka Streams** 애플리케이션 (persistent query 1개 ≈ Streams 토폴로지 1개) |
| 서버들을 한 클러스터로 묶는 설정 | **`ksql.service.id`** (같은 값이면 같은 클러스터, 작업을 나눠 가짐) |
| 쿼리 정의 저장 | 카프카의 **command topic** (`_confluent-ksql-<service.id>_command_topic`) — 서버가 재시작해도 여기서 다시 읽음 |
| 모드 | **interactive**(CLI·REST로 쿼리 제출, 기본) / **headless**(`queries.file`의 SQL만 실행, REST로 제출 불가) |
| 스키마 | AVRO·PROTOBUF·JSON_SR 포맷은 **Schema Registry** 에 스키마를 등록·조회 |

!!! warning "시험 함정"
    - ksqlDB는 **브로커 안에서 돌지 않는다**. 별도 서버 프로세스이고, 그 안에서 **Kafka Streams** 가 돈다(Connect 워커가 아님).
    - 서버끼리 묶는 이름은 `application.id`도 `group.id`도 아니고 **`ksql.service.id`**. (내부적으로 Streams의 application.id는 이 값으로 만들어진다.)
    - `CREATE STREAM ... WITH (KAFKA_TOPIC=...)`(AS SELECT 없음)은 **기존 토픽에 이름만** 붙인다 — 쿼리가 돌지 않는다.

!!! tip "실무 연결"
    Debezium CDC 토픽(op=c/u/d)을 `CREATE STREAM`으로 받고, PK별 최신 행을 `CREATE TABLE ... AS SELECT ... GROUP BY` 또는 `LATEST_BY_OFFSET`으로 만들면 **"DB 테이블의 지금 모습"** 이 돼요. Iceberg sink 전에 가볍게 정제할 때 ksqlDB를 쓰기도 하지만, 요즘 Confluent는 이 역할을 **Flink SQL** 로 옮기는 추세예요(MSK 환경이면 Managed Flink).

---

## 2. 쿼리 3종 — persistent / push / pull

**한 줄 정의**:

- **persistent query**: 서버에서 **영원히** 돌며 결과를 **새 카프카 토픽**에 쓴다 (`CREATE STREAM/TABLE ... AS SELECT`, `INSERT INTO`).
- **push query**: 클라이언트가 **구독**해서 결과가 바뀔 때마다 **계속 받는다** (`SELECT ... EMIT CHANGES`). 결과는 저장 안 됨.
- **pull query**: 클라이언트가 **지금 값**을 한 번 묻고 답을 받으면 **연결 종료** (`SELECT ... WHERE 키 = ...`, EMIT CHANGES 없음). RDBMS 조회처럼.

**비유**: 날씨.

- persistent = 기상청이 **계속 관측해서 기록부(토픽)에 적는 일**
- push = **날씨 알림 구독** — 바뀔 때마다 폰에 옴
- pull = **지금 기온 한 번 검색** — 답 받고 끝

```mermaid
sequenceDiagram
  participant C as 클라이언트
  participant K as ksqlDB 서버
  Note over K: persistent: CREATE TABLE totals AS SELECT ... (토픽에 계속 씀)
  C->>K: push: SELECT * FROM totals EMIT CHANGES;
  K-->>C: 행1
  K-->>C: 행2 (바뀔 때마다 계속…)
  C->>K: pull: SELECT * FROM totals WHERE user_id=42;
  K-->>C: 지금 값 1행, 연결 닫힘
```

| | persistent | push | pull |
|---|---|---|---|
| 문법 | `CREATE ... AS SELECT`, `INSERT INTO` | `SELECT ... EMIT CHANGES` | `SELECT ... WHERE key=...` |
| 얼마나 도나 | 서버에서 **무기한** | 클라이언트가 끊을 때까지 | **한 번** 답하고 끝 |
| 결과 위치 | **카프카 토픽**에 저장 | 클라이언트로 흘려보냄(저장 X) | 클라이언트로 1회 응답(저장 X) |
| 흐름 | 스트림 처리 | 비동기(실시간 구독) | 동기 요청/응답 |
| 주 대상 | 스트림·테이블 → 새 스트림·테이블 | 스트림 또는 테이블 | **구체화된 테이블**(materialized view)의 현재 상태 |
| 쓰임 | 파이프라인, 집계 결과 저장 | 실시간 대시보드, 알림 | 페이지 로딩 때 "지금 값" 조회 |

```sql
-- persistent: 사용자별 주문 합계를 계속 계산해 TOTALS 토픽에 씀
CREATE TABLE totals AS
  SELECT user_id, SUM(amount) AS total
  FROM orders GROUP BY user_id EMIT CHANGES;

-- push: 바뀔 때마다 계속 받기
SELECT * FROM totals EMIT CHANGES;

-- pull: 지금 값 한 번
SELECT total FROM totals WHERE user_id = 42;
```

!!! warning "시험 함정"
    - **`EMIT CHANGES` 가 붙으면 push**, 없으면 pull. (persistent 쿼리 안의 SELECT에도 EMIT CHANGES가 붙을 수 있다 — 앞에 `CREATE ... AS`가 있으면 persistent.)
    - push/pull 결과는 **토픽에 저장되지 않는다**. 저장하려면 `CREATE ... AS SELECT`(persistent)로 바꿔야 한다.
    - pull query는 **구체화된 테이블**(집계 등으로 상태 저장소가 있는 TABLE)의 현재 값을 빨리 읽는 용도 — 상태 저장소가 곧 D22의 **state store** 다.

!!! tip "실무 연결"
    "고객 화면에서 지금 잔액" = pull, "운영 대시보드에 실시간 반영" = push, "집계 결과를 다른 팀이 토픽으로 구독" = persistent. MSK에는 ksqlDB가 기본 제공되지 않으므로 직접 띄우거나(ECS/EKS) Flink로 대체해요.

---

## 3. CCDAK 범위 점검 — 모의고사 전 체크리스트

시험: **90분, 객관식(단일·복수 정답)·매칭·순서 배열**, 영어. 공식 페이지는 "Kafka 핵심 API와 플랫폼 기능으로 실시간 스트리밍 앱을 개발·배포·유지하는 지식"을 본다고 해요. 지금까지 배운 것을 영역별로 묶으면:

| 영역 | 배운 Day | 시험에서 자주 묻는 것 | 내 상태 |
|---|---|---|---|
| 기본·브로커·토픽 | D1~D2 | 파티션·리플리카·리텐션, 브로커 vs 토픽 설정 이름 | 🔺 설정 이름(`message.max.bytes` vs `max.message.bytes`) |
| 프로듀서 | D3~D6 | acks, 멱등성, 배치·linger, 파티셔너, 재시도 순서 | 🔺 파티셔너/인터셉터 설정 이름 |
| 컨슈머 | D7~D8 | 그룹·리밸런스·오프셋 커밋·`seek`·static membership | 🔺 `seek` 시그니처, 하트비트·세션 기본값 |
| AdminClient | D8 | 토픽 생성·설정 변경 API | ✅ |
| 내부·신뢰성 | D9~D12 | ISR·HW·min.insync·unclean election·컴팩션 | 🔺 ISR 시간 기준 이유, tombstone 보관 |
| 정확히 한 번 | D13~D14 | 트랜잭션 흐름, `sendOffsetsToTransaction`, read_committed | 🔺 (꾸준히 좋아지는 중) |
| Connect | D15~D16 | 컨버터, SMT, DLQ, 분산 모드 내부 토픽, 오프셋 REST | 🔺 오프셋 리셋 순서 |
| MirrorMaker 2·보안 | D17~D18 | 토픽 이름 규칙, 체크포인트, SSL/SASL/ACL | 🔺 SASL PLAIN vs SCRAM |
| Schema Registry | D19 | 호환성 모드·업그레이드 순서·subject 전략 | 🔺 FULL과 기본값 |
| 운영·모니터링 | D20 | 선호 리더 선출 vs 재할당, 주요 JMX, lag | 🔺 지표 구분 |
| Kafka Streams | D21~D23 | KStream/KTable, 조인·윈도우, EOS, TopologyTestDriver | 🔺 Processor API·테스트 |
| ksqlDB | **D24(오늘)** | STREAM/TABLE, 쿼리 3종, 실행 모델 | 오늘 |

**아직 안 다룬 것 중 시험에 가끔 나오는 것** (모의고사 해설에서 짧게 보충):

- **Kafka 클라이언트 헤더(Headers)** — 레코드에 메타데이터 붙이기(`ProducerRecord`의 headers). 키·값과 별개.
- **REST Proxy** — HTTP로 produce/consume (Confluent 컴포넌트).
- **Confluent Cloud / Flink SQL** — 최근 Confluent 교육 과정이 Flink 쪽으로 넓어지는 중. 시험 비중은 작다고 보고 개념만.

!!! tip "D25부터 모의고사"
    회차당 20문항, 시험처럼 영어 객관식. 위 표의 🔺 칸이 오답으로 나오면 그 개념은 다시 쉬운 단계로 내려서 재확인해요.

---

## 한눈에 요약

1. STREAM = 이벤트 목록(append), TABLE = 키별 최신값(`PRIMARY KEY` 필수) — KStream/KTable과 같다.
2. ksqlDB 서버 안에서 **Kafka Streams** 가 쿼리를 실행. 서버 묶음 = **`ksql.service.id`**, 쿼리 정의는 command topic에.
3. persistent = `CREATE ... AS SELECT` → 결과를 **토픽에 저장**, 무기한.
4. push = `SELECT ... EMIT CHANGES` → 계속 구독, pull = `SELECT ... WHERE key=` → 지금 값 한 번(구체화 테이블).
5. 다음은 모의고사 — 🔺 칸(설정 이름, seek, Connect 오프셋, Streams 테스트)을 집중 복습.

## 출처

- [Confluent — Queries in ksqlDB (persistent / push / pull)](https://docs.confluent.io/platform/8.1/ksqldb/concepts/queries.html)
- [Confluent — SELECT (Push Query) reference](https://docs.confluent.io/platform/8.4/ksqldb/developer-guide/ksqldb-reference/select-push-query.html)
- [Confluent Developer — Push queries and pull queries](https://developer.confluent.io/courses/ksqldb/push-queries-and-pull-queries)
- [Confluent — KSQL compared with ksqlDB](https://docs.confluent.io/platform/8.4/ksqldb/operate-and-deploy/ksql-vs-ksqldb.html)
- [Confluent Certification (시험 형식)](https://confluent.io/certification)

문제는 대화에서 풀어요.
