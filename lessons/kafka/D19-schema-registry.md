# D19 · Schema Registry 심화 — 호환성 모드 · 업그레이드 순서 · Subject 이름

!!! abstract "오늘 목표"
    1. BACKWARD / FORWARD / FULL / NONE이 **누구를 보호하는지** 말할 수 있다.
    2. 모드마다 **컨슈머를 먼저 올릴지, 프로듀서를 먼저 올릴지** 고를 수 있다.
    3. `_TRANSITIVE`와 subject 이름 전략(`TopicNameStrategy` 등)의 차이를 안다.

**지난 진도와의 연결**: D5에서 Avro 직렬화기가 메시지에 스키마 전체가 아니라 **스키마 ID(4바이트)** 만 넣는다는 걸 배웠어요. 오늘은 그 스키마를 **바꿀 때** 레지스트리가 무엇을 검사하는지 봅니다. (Schema Registry는 Apache Kafka가 아니라 Confluent 구성요소라 Kafka 4.x로 바뀐 점은 없어요.)

## 큰 그림

```mermaid
flowchart LR
  P["프로듀서<br/>새 스키마 v2"] -- "① 등록 요청<br/>subject: orders-value" --> SR{"Schema Registry<br/>호환성 검사"}
  SR -- "통과 → ID 7 발급" --> P
  SR -- "실패 → 409 Conflict" --> X["등록 거부<br/>(프로듀서 직렬화 실패)"]
  P -- "② [magic 0][ID 7][데이터]" --> T[("토픽 orders")]
  T --> C["컨슈머<br/>ID 7로 스키마 조회 → 역직렬화"]
```

- 검사 단위는 **subject**(스키마의 이력 폴더)이고, 기준은 그 subject의 **호환성 모드**다.
- 기본 모드는 **BACKWARD**. 레지스트리 전체 기본값을 바꾸거나 subject마다 따로 정할 수 있다.

---

## 1. 호환성 모드 4가지

**한 줄 정의**: 새 스키마를 등록할 때 "이전 버전과 같이 읽고 쓸 수 있나"를 어느 방향으로 검사할지 정하는 규칙.

**비유**: 사전 개정판.

- **BACKWARD** = 새 사전(새 스키마)으로 **옛날 책(옛 데이터)** 을 읽을 수 있다 → 독자(컨슈머)가 새 사전을 먼저 사도 된다.
- **FORWARD** = 옛 사전으로 **새 책(새 데이터)** 을 읽을 수 있다 → 작가(프로듀서)가 먼저 새 판으로 써도 된다.
- **FULL** = 둘 다.

```mermaid
flowchart LR
  subgraph BACKWARD
    direction LR
    D1["옛 데이터 (v1)"] --> R2["새 스키마 v2로 읽기 ✅"]
  end
  subgraph FORWARD
    direction LR
    D2["새 데이터 (v2)"] --> R1["옛 스키마 v1로 읽기 ✅"]
  end
```

| 모드 | 검사 내용 | 허용되는 변경 (Avro) | 먼저 올릴 쪽 |
|---|---|---|---|
| **BACKWARD** (기본) | 새 스키마로 옛 데이터를 읽을 수 있나 | 필드 **삭제**, **default 있는** 필드 추가 | **컨슈머** |
| **FORWARD** | 옛 스키마로 새 데이터를 읽을 수 있나 | 필드 **추가**, **default 있는** 필드 삭제 | **프로듀서** |
| **FULL** | 양쪽 다 | **default 있는** 필드만 추가·삭제 | 순서 상관없음 |
| **NONE** | 검사 안 함 | 무엇이든 | 조심해서 함께 |

!!! note "왜 BACKWARD에서 '추가'에는 default가 필요할까?"
    새 스키마 v2로 옛 데이터 v1을 읽으면, v1에는 새 필드 값이 **없다**. 그 빈칸을 채울 값이 default다. default가 없으면 읽을 수 없으니 등록이 거부된다.
    반대로 필드 **삭제**는 그냥 된다. v2 독자는 v1 데이터에 있는 그 필드를 **무시**하면 되니까.

!!! warning "시험 함정"
    - "BACKWARD에서 default 없는 필드 추가" → **거부**. "필드 삭제" → **허용**.
    - FORWARD는 거울상: "추가"는 그냥 되고, "삭제"할 필드에 default가 있어야 한다.
    - 필드 **이름 바꾸기**는 "삭제 + 추가"와 같다. 별칭(aliases) 없이는 대부분 깨진다.

!!! tip "실무 연결 (Debezium CDC)"
    원천 DB에 `ALTER TABLE ... ADD COLUMN`을 하면 Debezium이 v2 스키마를 등록한다. 새 컬럼이 NULL 허용이면 Avro에서 `["null", ...]` + `default: null`이 되어 BACKWARD를 통과한다. **NOT NULL에 기본값 없는 컬럼**을 추가하면 등록이 거부되어 커넥터 태스크가 실패할 수 있다.

---

## 2. 업그레이드 순서와 `_TRANSITIVE`

**한 줄 정의**: 호환성 모드는 "어느 쪽 애플리케이션을 먼저 배포해야 안전한지"를 알려 주는 규칙이고, `_TRANSITIVE`는 검사 범위를 **직전 버전 하나**에서 **모든 이전 버전**으로 넓힌다.

### 배포 순서 (BACKWARD 예)

```mermaid
sequenceDiagram
  participant SR as Schema Registry
  participant C as 컨슈머
  participant P as 프로듀서
  Note over SR: v2 등록 (BACKWARD 검사 통과)
  C->>C: ① 컨슈머를 v2로 먼저 배포
  Note over C: 토픽엔 아직 v1 데이터뿐 → v2로 읽기 OK
  P->>P: ② 그다음 프로듀서를 v2로 배포
  Note over C: 이제 v1·v2 데이터가 섞여도 v2 컨슈머가 둘 다 읽음
```

- FORWARD면 거꾸로: **프로듀서 먼저**(옛 컨슈머가 새 데이터를 읽을 수 있으니까).
- FULL이면 아무 쪽이나 먼저.
- 외우기: **BACKWARD = 뒤(과거 데이터)를 돌아보는 쪽**, 즉 읽는 컨슈머가 먼저 / **FORWARD = 앞으로 나가는 쪽**, 즉 새 데이터를 쓰는 프로듀서가 먼저.

### 직전 버전만 vs 모든 버전

| 모드 | 비교 대상 |
|---|---|
| BACKWARD / FORWARD / FULL | **바로 앞 버전 하나** |
| BACKWARD_TRANSITIVE / FORWARD_TRANSITIVE / FULL_TRANSITIVE | **이전 모든 버전** |

```mermaid
flowchart RL
  V3["v3 (새)"] -- "BACKWARD: v2만 검사" --> V2["v2"]
  V3 -. "BACKWARD_TRANSITIVE: v2, v1 모두 검사" .-> V1["v1"]
  V2 --> V1
```

!!! warning "시험 함정"
    v1→v2→v3가 **각각 한 칸씩은** 호환돼도, v3가 v1 데이터를 못 읽을 수 있다. 토픽에 **오래된 데이터가 남아 있고 처음부터 다시 읽을 일**(리플레이, 새 컨슈머 그룹)이 있다면 `BACKWARD_TRANSITIVE`가 안전하다.

!!! tip "실무 연결 (Iceberg sink)"
    Iceberg sink를 새로 붙여 `auto.offset.reset=earliest`로 몇 달 치를 다시 읽는 경우가 바로 "모든 옛 버전을 읽어야 하는" 상황이다. 이런 토픽은 TRANSITIVE 모드가 맞다.

### 모드 바꾸기 (REST)

```bash
# subject 하나만 FULL_TRANSITIVE로
curl -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "FULL_TRANSITIVE"}' \
  http://localhost:8081/config/orders-value

# 등록 전에 미리 검사만 해 보기
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema": "..."}' \
  http://localhost:8081/compatibility/subjects/orders-value/versions/latest
```

---

## 3. Subject 이름 전략

**한 줄 정의**: 직렬화기가 스키마를 **어느 subject(폴더)에 등록·조회할지** 이름을 정하는 규칙. 호환성 검사는 같은 subject 안에서만 일어난다.

**비유**: 서류철 이름 붙이기. "토픽별로 한 철"(기본)이냐, "서류 종류별로 한 철"이냐.

| 전략 | subject 이름 (토픽 `orders`, 레코드 `com.shop.OrderCreated`) | 한 토픽에 여러 타입? |
|---|---|---|
| **TopicNameStrategy** (기본) | `orders-value` (키는 `orders-key`) | ❌ 토픽당 값 스키마 1종 |
| **RecordNameStrategy** | `com.shop.OrderCreated` | ✅ (타입별 subject, 토픽을 넘어 공유) |
| **TopicRecordNameStrategy** | `orders-com.shop.OrderCreated` | ✅ (토픽 + 타입별 subject) |

```mermaid
flowchart TB
  T[("토픽 orders<br/>OrderCreated + OrderCancelled 섞임")]
  T --> A["TopicNameStrategy<br/>orders-value 하나 → 두 타입이 서로 호환돼야 함 ❌"]
  T --> B["TopicRecordNameStrategy<br/>orders-com.shop.OrderCreated<br/>orders-com.shop.OrderCancelled ✅"]
```

| 설정 (직렬화기 쪽) | 기본값 |
|---|---|
| `key.subject.name.strategy` | `TopicNameStrategy` |
| `value.subject.name.strategy` | `TopicNameStrategy` |
| `auto.register.schemas` | `true` (운영에선 보통 false + CI에서 등록) |

!!! warning "시험 함정"
    - subject 이름 = `<토픽>-value`. "토픽 이름 그대로"나 "레코드 이름"이 기본이 **아니다**.
    - **한 토픽에 여러 이벤트 타입**을 넣으려면 RecordNameStrategy 또는 TopicRecordNameStrategy(또는 Avro union + 스키마 참조).
    - 호환성 모드는 **subject 단위**로 걸린다. 전략을 바꾸면 subject가 달라져 이력이 새로 시작된다.

!!! tip "실무 연결 (MSK + Debezium)"
    Debezium은 기본으로 테이블마다 토픽(`서버.스키마.테이블`)을 만들고 TopicNameStrategy를 쓰므로 subject는 `서버.스키마.테이블-value`가 된다. 레지스트리 UI에서 subject 목록이 토픽 목록과 거의 같아 보이는 이유다.

---

## 한눈에 요약
1. 기본 모드 **BACKWARD** = 새 스키마로 옛 데이터 읽기 → **컨슈머 먼저** 배포. 필드 삭제 OK, 추가는 default 필요.
2. **FORWARD** = 옛 스키마로 새 데이터 읽기 → **프로듀서 먼저**. 추가 OK, 삭제는 default 필요.
3. **FULL** = 둘 다, 순서 무관, default 있는 필드만 추가·삭제. **NONE** = 검사 없음.
4. `_TRANSITIVE` = 직전 하나가 아니라 **모든 이전 버전**과 검사 → 긴 리플레이가 있는 토픽에 적합.
5. subject 기본 이름 = `<토픽>-key` / `<토픽>-value`(TopicNameStrategy). 한 토픽 여러 타입 → RecordNameStrategy / TopicRecordNameStrategy.

## 출처
- Confluent, Schema Evolution and Compatibility: <https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html>
- Confluent, Formats, Serializers, and Deserializers (subject name strategy): <https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html>
- Confluent, Schema Registry API Reference (`/config`, `/compatibility`): <https://docs.confluent.io/platform/current/schema-registry/develop/api.html>

---

📱 **문제는 대화에서 풀어요.** 다 읽었으면 대화로 돌아가 "다 읽었어"를 눌러 주세요.
