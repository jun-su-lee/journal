---
title: "9장 데이터 파이프라인 구축 — Kafka Connect"
chapter: 9
days: [D15, D16]
updated: 2026-12-05
---

# 9장 데이터 파이프라인 구축 — Kafka Connect

## 개요
Kafka Connect는 코드를 고칠 수 없는 외부 시스템(DB, S3, ES 등)과 카프카 사이에서 데이터를 옮기는 프레임워크다. 구성은 세 층으로 나뉜다. Worker는 JVM 프로세스이고, Connector는 일을 몇 조각으로 나눌지 정하며, Task가 실제로 데이터를 복사한다. 데이터 형식은 Converter가, 가벼운 레코드 변환은 SMT가 맡는다. 오류 처리는 `errors.*`와 DLQ로 하고, 오프셋은 소스·싱크가 서로 다른 곳에 저장한다. 소스 커넥터의 정확히 한 번은 KIP-618로 지원된다. Debezium(소스), Iceberg sink(싱크), MSK Connect(관리형 워커)가 모두 이 구조 위에서 동작한다.

## 그림으로 보기

```mermaid
flowchart LR
  DB[("MySQL")] --> SC["Source 커넥터<br/>(Debezium) 태스크"]
  SC --> SMT1["SMT"] --> CV1["Converter<br/>(Avro/JSON)"] --> K[("Kafka 토픽")]
  K --> CV2["Converter"] --> SMT2["SMT"] --> SK["Sink 커넥터<br/>(Iceberg) 태스크"] --> ICE[("Iceberg")]
  SK -. "변환·처리 실패<br/>errors.tolerance=all" .-> DLQ[("DLQ 토픽")]
  subgraph W["Connect 워커 클러스터 (distributed)"]
    SC
    SK
  end
  W -. "config / offset / status 내부 토픽" .-> K
```

## 목차
1. [파이프라인 고려사항 — 왜 Connect인가](#1-파이프라인-고려사항--왜-connect인가)
2. [Worker · Connector · Task](#2-worker--connector--task)
3. [Standalone vs Distributed · 내부 토픽](#3-standalone-vs-distributed--내부-토픽)
4. [Converter (Avro / JSON / schemas.enable)](#4-converter-avro--json--schemasenable)
5. [REST API](#5-rest-api)
6. [SMT · Predicate · Filter](#6-smt--predicate--filter)
7. [에러 처리 · DLQ](#7-에러-처리--dlq)
8. [오프셋 관리](#8-오프셋-관리)
9. [Exactly-once 소스 (KIP-618)](#9-exactly-once-소스-kip-618)

---

## 1. 파이프라인 고려사항 — 왜 Connect인가

**한 줄 정의**: 외부 시스템과 카프카를 잇는 일을 직접 프로듀서·컨슈머로 짜지 않고, 표준화된 프레임워크(Connect)에 맡긴다.

**비유**: 이사할 때 트럭을 직접 만드는 것(클라이언트 코드)과 이삿짐센터(Connect)를 부르는 것의 차이.

**동작 원리**
- 책이 꼽는 고려사항은 다음과 같다.
  - 적시성: 배치와 실시간을 모두 받는다. 중간의 카프카가 버퍼 역할을 한다.
  - 신뢰성: 기본은 at-least-once이고, 일부 커넥터는 EOS를 지원한다.
  - 처리량: 파티션 단위로 확장한다.
  - 데이터 형식: 컨버터가 맡아서 커넥터와 분리된다.
  - 변환: 카프카 안에서는 SMT로 가벼운 변환만 한다(ETL보다 ELT 쪽). 무거운 변환은 Streams가 맡는다.
  - 그 밖에 보안, 장애 처리, **결합도 낮추기**(소스와 싱크가 서로를 모름)가 있다.
- 결정 규칙: 코드를 고칠 수 있는 앱 → **클라이언트** / 코드를 못 고치는 외부 시스템과의 연결 → **Connect** / 조인·집계 같은 무거운 변환 → **Kafka Streams**.

**시험 함정**
- "레거시 DB의 변경을 카프카로" 문제의 답은 커스텀 프로듀서가 아니라 **소스 커넥터**(Debezium 등)다.
- Connect의 기본 보장은 at-least-once다. EOS는 별도로 설정해야 한다(9절 참고).

**실무 연결**
- Debezium은 MySQL/Postgres **소스 커넥터**, Iceberg sink는 **싱크 커넥터**이고, MSK Connect는 관리형 Connect 워커다.

---

## 2. Worker · Connector · Task

**한 줄 정의**: Worker는 실행 프로세스, Connector는 일을 나누는 팀장, Task는 실제로 데이터를 복사하는 일꾼이다.

**비유**: 이삿짐센터에 빗대면 다음과 같다.
- 워커 = 직원(JVM 프로세스)
- 커넥터 = 작업 지시서이자 팀장. 어디서 어디로 옮길지, 일을 몇 조각으로 나눌지 정한다.
- 태스크 = 실제로 짐을 나르는 일꾼

**동작 원리**
- Connector 인스턴스는 설정을 받아 `taskConfigs(maxTasks)`로 일을 나누고, **`tasks.max` 이하**의 태스크 설정을 만든다. Connector 자신은 데이터를 옮기지 않는다.
- Source는 외부에서 카프카 방향이다. `SourceTask.poll()`이 레코드를 넘기면 워커가 내부 프로듀서로 보낸다.
- Sink는 카프카에서 외부 방향이다. 워커가 내부 컨슈머로 읽어 `SinkTask.put()`에 넘긴다. 이때 컨슈머 그룹 이름은 `connect-<커넥터이름>`이다.
- `tasks.max`는 **상한**일 뿐이다.
  - JDBC 소스로 테이블 3개를 읽으면 `tasks.max=10`이어도 태스크는 3개다.
  - Debezium MySQL은 binlog가 하나라서 태스크가 1개다.
  - FileStreamSource는 파일 하나를 쪼갤 수 없어서 태스크가 1개다.
  - 싱크는 입력 파티션 수보다 태스크가 많으면 남는 태스크가 논다.
- 소스 커넥터 설정은 `topic`(단수), 싱크는 `topics`(복수) 또는 `topics.regex`를 쓴다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `tasks.max` (커넥터) | 1 | 상한. 실제 수는 Connector가 결정 |

**시험 함정**
- 문제에서 "몇 개 도나?"를 물으면 `min(나눌 수 있는 조각 수, tasks.max)`로 계산한다.
- 상태를 조회하면 Connector와 Task가 따로 표시된다. 커넥터가 RUNNING이어도 태스크는 FAILED일 수 있다.

**실무 연결**
- Debezium MySQL 소스는 `tasks.max`를 올려도 처리량이 늘지 않는다(binlog 1개 → 태스크 1개).
- Iceberg sink는 입력 토픽의 파티션 수까지만 태스크를 늘리는 의미가 있다.

**내가 헷갈렸던 점**
- 틀린 생각: 태스크 수는 사람이 `tasks.max`로 정한다.
  - 바로잡기: 정하는 주체는 **Connector 인스턴스**다. 일을 나눠 tasks.max **이하**로 만든다. 철자는 `tasks.max`(s 붙음).
- 틀린 생각: Connector 인스턴스가 곧 Task다.
  - 바로잡기: 팀장 1명(taskConfigs로 나누기만 함)과 직원 N명(poll/put)은 별개다. status에도 따로 나오고 `tasks/{id}/restart`로 태스크만 재시작할 수 있다.

---

## 3. Standalone vs Distributed · 내부 토픽

**한 줄 정의**: Standalone은 워커 1개와 로컬 파일로 돌고, Distributed는 같은 `group.id`를 가진 워커 여러 개가 카프카 내부 토픽에 상태를 공유한다.

**비유**: 소스 오프셋을 어디에 두느냐로 보면 이렇다.
- standalone = 🏠 내 책상 서랍(로컬 파일)
- distributed = 🏢 회사 게시판(카프카 토픽)

**동작 원리**
- **Standalone**
  - 워커 1개, 커넥터 설정은 로컬 properties 파일이다.
  - 소스 오프셋은 `offset.storage.file.filename`에 저장한다.
  - 장애 조치가 없다. 개발·테스트용이나 특정 머신의 로그 수집에 쓴다.
- **Distributed**
  - 같은 `group.id`를 가진 워커들이 하나의 Connect 클러스터가 된다.
  - 워커가 추가되거나 죽으면 리밸런스(기본 incremental cooperative)로 태스크를 재분배한다. 커넥터를 다시 등록할 필요는 없다.
  - 커넥터 관리는 **REST API로만** 한다(포트 8083).
- 내부 토픽 3개(모두 `cleanup.policy=compact`)
  - `config.storage.topic`: 커넥터·태스크 설정. 모든 워커가 변경 순서를 똑같이 봐야 해서 **파티션이 반드시 1개**다.
  - `offset.storage.topic`: **소스** 오프셋. 25 파티션.
  - `status.storage.topic`: 커넥터·태스크 상태. 5 파티션.
- **싱크** 오프셋은 내부 토픽이 아니라 `__consumer_offsets`(그룹 `connect-<이름>`)에 저장된다.
- 소스 오프셋은 `offset.flush.interval.ms` 주기로 저장된다. 크래시가 나면 마지막 플러시 이후 레코드를 다시 보낸다(at-least-once로 정상 동작).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `group.id` (distributed 워커) | 없음(필수) | 같은 값이면 같은 Connect 클러스터 |
| `config.storage.topic` | 없음(필수) | 파티션 1개 필수, compact |
| `offset.storage.topic` | 없음(필수) | `offset.storage.partitions` 기본 **25** |
| `status.storage.topic` | 없음(필수) | `status.storage.partitions` 기본 **5** |
| `*.storage.replication.factor` | 3 | -1이면 브로커 기본값 |
| `offset.storage.file.filename` (standalone) | — | 소스 오프셋을 로컬 파일에 |
| `offset.flush.interval.ms` | 60000 | 소스 오프셋 저장 주기 |

암기: 파티션 수는 **1 · 25 · 5**.

```properties
# connect-distributed.properties (단일 브로커 실습)
bootstrap.servers=localhost:9092
group.id=connect-cluster
config.storage.topic=connect-configs
offset.storage.topic=connect-offsets
status.storage.topic=connect-status
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
plugin.path=/opt/kafka/libs/connect-file-4.1.0.jar
```

**시험 함정**
- `connect-configs`를 6 파티션으로 미리 만들면 워커가 시작하지 못한다. 1 파티션 + compact로 다시 만들어야 한다.
- 단일 브로커에서 `*.storage.replication.factor`를 3으로 두면 내부 토픽을 만들지 못해 시작에 실패한다.
- Kafka 3.2부터 FileStream 커넥터 jar가 기본 클래스패스에서 빠졌다. `plugin.path`에 직접 넣어야 한다.
- 내부 토픽 이름은 Connect 클러스터마다 달라야 한다.

**실무 연결**
- Debezium 오프셋(binlog 파일·위치, GTID)은 `connect-offsets` 토픽에 있다.
- MSK Connect의 Iceberg sink lag는 `connect-<이름>` 그룹의 lag으로 본다.

**내가 헷갈렸던 점**
- 틀린 생각: standalone도 소스 오프셋을 `offset.storage.topic`에 둔다.
  - 바로잡기: **로컬 파일**(`offset.storage.file.filename`)에 둔다. 디스크가 날아가면 처음부터 다시 읽는다.
  - 판단 순서: standalone이면 서랍, distributed면 게시판(offset.storage.topic), 싱크면 `__consumer_offsets`.

---

## 4. Converter (Avro / JSON / schemas.enable)

**한 줄 정의**: Connect 내부 데이터(Struct + Schema)와 카프카 바이트 사이를 바꿔 주는 직렬화 계층이다.

**비유**: 통역사. 커넥터는 Connect 공용어로만 말하고, 카프카에 적거나 읽을 때 통역은 Converter가 한다. 그래서 같은 JDBC 커넥터로 JSON이든 Avro든 쓸 수 있다.

**동작 원리**
- `key.converter`와 `value.converter`는 워커 기본값이고, 커넥터 설정에서 **그 커넥터만** 덮어쓸 수 있다.
- `JsonConverter`: `schemas.enable=true`(기본)이면 `{"schema":..., "payload":...}` 봉투로 감싼다.
- `AvroConverter`, `ProtobufConverter`, `JsonSchemaConverter`(Confluent): `*.schema.registry.url`이 필요하다.
- `StringConverter`, `ByteArrayConverter`(그대로 통과).
- 쓰는 쪽과 읽는 쪽의 컨버터 형식이 같아야 한다. Avro로 썼으면 Avro로 읽는다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `key.converter` / `value.converter` | — | 워커 기본, 커넥터에서 덮어쓰기 가능 |
| `value.converter.schemas.enable` (JsonConverter) | true | schema+payload 봉투. 평범한 JSON이면 false |
| `value.converter.schema.registry.url` | — | Avro/Protobuf/JsonSchema 컨버터에 필요 |

```json
"value.converter": "io.confluent.connect.avro.AvroConverter",
"value.converter.schema.registry.url": "http://sr:8081"
```

**시험 함정**
- 평범한 JSON(`{"id":1}`) 토픽을 JsonConverter + `schemas.enable=true`로 읽으면 "requires 'schema' and 'payload' fields" 오류가 난다. 해결책은 `value.converter.schemas.enable=false`다.
- Avro(매직 바이트 + 스키마 ID)로 쓰인 토픽을 JsonConverter로 읽으면 역직렬화에 실패한다. 싱크도 AvroConverter + `schema.registry.url`로 맞춰야 한다.
- 커넥터 하나만 형식을 바꾸려면 워커 기본값을 건드리지 말고 그 커넥터 설정에 `value.converter`를 넣는다.

**실무 연결**
- Debezium은 AvroConverter + Schema Registry 조합이 흔하고, Iceberg sink도 같은 Avro 컨버터로 읽어야 한다.

---

## 5. REST API

**한 줄 정의**: distributed 모드에서 커넥터를 만들고, 바꾸고, 상태를 보고, 재시작하는 유일한 창구다(포트 8083).

**비유**: 이삿짐센터 콜센터. 주문, 변경, 진행 확인, 재작업 요청을 모두 전화(HTTP)로 한다.

**동작 원리**
- `GET /connectors` 목록 · `POST /connectors` 생성(name + config) · `DELETE /connectors/{n}`
- `PUT /connectors/{n}/config`: **생성 또는 수정, 멱등**이라 배포 자동화에 좋다.
- `GET /connectors/{n}/status`: 커넥터와 tasks 배열의 상태(RUNNING/PAUSED/FAILED + trace)
- `PUT .../pause` · `PUT .../resume` · `POST .../restart?includeTasks=true&onlyFailed=true` · `POST .../tasks/{id}/restart`
- `GET /connector-plugins`, `PUT /connector-plugins/{class}/config/validate`
- 3.5 이상: `PUT .../stop`(STOPPED 상태), `GET|PATCH|DELETE .../offsets`(8절 참고)

```bash
curl -X PUT localhost:8083/connectors/file-sink/config -H 'Content-Type: application/json' -d '{
  "connector.class":"org.apache.kafka.connect.file.FileStreamSinkConnector",
  "tasks.max":"1", "topics":"lines", "file":"/tmp/out.txt"}'
curl -s localhost:8083/connectors/file-sink/status | jq
```

**시험 함정**
- 커넥터가 RUNNING이어도 태스크는 FAILED일 수 있다. status의 **tasks 배열**까지 봐야 한다.
- 실패한 태스크는 **자동으로 재시작되지 않는다**. 원인을 고친 뒤 `restart?includeTasks=true&onlyFailed=true`를 호출한다.
- 기존 커넥터 설정을 바꿀 때는 `PUT /connectors/{n}/config`를 쓴다.

**실무 연결**
- 커넥터 배포 파이프라인(CI)은 `PUT .../config`의 멱등성에 기대면 같은 요청을 반복해도 안전하다.

---

## 6. SMT · Predicate · Filter

**한 줄 정의**: SMT(Single Message Transform)는 레코드를 **한 건씩, 상태 없이** 가볍게 바꾼다. Predicate는 적용 조건을 걸고, Filter는 레코드를 버린다.

**비유**: 택배 컨베이어 벨트의 라벨러.
- 상자를 하나씩 들어 라벨을 붙이거나, 주소를 바꾸거나, 내용물을 가린다.
- 상자 두 개를 합치거나(조인) 개수를 세지는(집계) 못한다.
- Predicate는 라벨러에 단 "빨간 상자에만 적용" 스위치다.

**동작 원리**
- 위치
  - 소스: `poll()` → **SMT** → Converter → 카프카
  - 싱크: 카프카 → Converter → **SMT** → `put()`
- `transforms=a,b`는 나열한 순서대로 체인이 된다. `$Key`/`$Value` 접미사로 키 또는 값을 지정한다.
- 대표 SMT
  - 필드 조작: InsertField, ReplaceField, MaskField, Cast, Flatten, HoistField, TimestampConverter
  - 키 만들기: ValueToKey + ExtractField$Key
  - 토픽 이름 바꾸기: RegexRouter, TimestampRouter
  - 헤더: InsertHeader, HeaderFrom, DropHeaders
  - 버리기: Filter
- Predicate(KIP-585)는 내장 3개가 있다: **TopicNameMatches**(regex), **HasHeaderKey**, **RecordIsTombstone**.
  - 변환에 `transforms.x.predicate=<이름>`으로 연결하고, `negate=true`로 조건을 뒤집는다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `transforms` / `transforms.<a>.type` | — | 나열 순서대로 체인 |
| `predicates` / `transforms.<a>.predicate` / `.negate` | — / — / false | 내장 predicate 3개 |

```properties
transforms=route
transforms.route.type=org.apache.kafka.connect.transforms.RegexRouter
transforms.route.regex=dbserver1\.inventory\.(.*)
transforms.route.replacement=cdc_$1

# 툼스톤 버리기
transforms=dropTomb
transforms.dropTomb.type=org.apache.kafka.connect.transforms.Filter
transforms.dropTomb.predicate=isTomb
predicates=isTomb
predicates.isTomb.type=org.apache.kafka.connect.transforms.predicates.RecordIsTombstone
```

**시험 함정**
- SMT로는 조인, 집계, 레코드 여러 개 생성을 할 수 없다. 이런 작업은 Streams가 맡는다.
- Filter를 predicate 없이 쓰면 **전부 버려진다**.
- Predicate는 조건만 정할 뿐 스스로 레코드를 버리지 않는다.

**실무 연결**
- Debezium `io.debezium.transforms.ExtractNewRecordState`(unwrap: before/after 봉투를 벗기고 after 행만 남김)도 SMT다.
- Iceberg sink 앞에서 툼스톤을 걸러낼 때는 Filter + RecordIsTombstone을 쓴다.

**내가 헷갈렸던 점**
- 틀린 생각: 툼스톤을 버리려면 `RecordIsTombstone`만 쓰면 된다.
  - 바로잡기: **Filter** SMT가 실제로 버리고, predicate는 대상만 고른다. 둘을 짝지어 쓴다.
  - 요령: Predicate = "누구를?", Filter = "버린다".
  - 철자 주의: `TopicNameMatches`(Matched 아님).

---

## 7. 에러 처리 · DLQ

**한 줄 정의**: `errors.tolerance`로 불량 레코드가 나왔을 때 멈출지 건너뛸지를 정한다. 싱크 커넥터는 건너뛴 레코드를 DLQ 토픽에 모을 수 있다(KIP-298).

**비유**: 공장 불량품 처리. 기본은 불량 하나에 라인 전체를 멈추는 것(`none`)이다. `all`이면 불량품을 옆 상자(DLQ)로 빼고 라인을 계속 돌린다.

**동작 원리**
- 처리 범위는 **Converter·SMT 단계의 실패**(역직렬화 불가, 변환 실패)다.
- `put()`에서 대상 시스템 쓰기에 실패하면 기본적으로 태스크가 FAILED가 된다. 커넥터가 KIP-610 ErrantRecordReporter를 쓰면 DLQ로 보낼 수 있다.
- DLQ는 **싱크 전용**이다. DLQ도 평범한 토픽이라 RF 기본값이 3이다.
- `context.headers.enable=true`로 두면 실패 이유가 `__connect.errors.*` 헤더에 붙는다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `errors.tolerance` | **none** | none = 태스크 FAILED / all = 건너뜀 |
| `errors.retry.timeout` | **0** | 재시도 안 함, -1이면 무한 |
| `errors.retry.delay.max.ms` | 60000 | 재시도 간 최대 대기 |
| `errors.log.enable` / `errors.log.include.messages` | false / false | 불량 일지 |
| `errors.deadletterqueue.topic.name` | ""(없음) | 싱크 전용 |
| `errors.deadletterqueue.topic.replication.factor` | **3** | 단일 브로커면 1로 |
| `errors.deadletterqueue.context.headers.enable` | false | 실패 이유를 헤더로 |

```properties
errors.tolerance=all
errors.deadletterqueue.topic.name=dlq-orders
errors.deadletterqueue.topic.replication.factor=1
errors.deadletterqueue.context.headers.enable=true
errors.log.enable=true
```

**시험 함정**
- 기본값(`none`)에서는 불량 1건으로 태스크가 실패하고 멈춘다.
- 소스 커넥터에 DLQ를 설정해도 지원되지 않는다. 레코드는 건너뛰어지고, 로깅을 켰을 때만 기록된다.
- `tolerance=all`만 켜고 DLQ와 로그를 안 켜면 불량 레코드가 **조용히 사라진다**.
- 단일 브로커에서 DLQ 생성에 실패하면 DLQ RF 기본값 3이 원인이다.

**실무 연결**
- Iceberg sink에서 스키마가 깨진 레코드가 올 때 DLQ + context headers를 켜 두면, 라인을 멈추지 않고 나중에 원인을 볼 수 있다.

**내가 헷갈렸던 점**
- 틀린 생각: 단일 브로커에서 DLQ 생성이 실패하는 건 `errors.log.enable=false` 때문이다.
  - 바로잡기: 원인은 `errors.deadletterqueue.topic.replication.factor` 기본값 **3**이다. DLQ도 평범한 토픽이라 내부 토픽처럼 RF 3을 따른다. `errors.log.enable`은 불량 일지를 쓸지 여부일 뿐이다.

---

## 8. 오프셋 관리

**한 줄 정의**: 소스 오프셋은 커넥터가 정의한 "어디까지 읽었나" 값이고, 싱크 오프셋은 일반 컨슈머 그룹 오프셋이다. 3.5 이상에서는 REST로 조회·수정·초기화할 수 있다(KIP-875).

**비유**: TV 리모컨 순서. ⏹ 정지 → 👀 확인 → 🧹 지우기/수정 → ▶️ 재생. 일시정지(⏸) 상태에서는 지울 수 없다.

**동작 원리**
- 소스 레코드에는 `sourcePartition`(예: `{table: orders}`)과 `sourceOffset`(예: `{binlog: mysql-bin.0003, pos: 1234}`)이 붙는다. 카프카 오프셋이 아니다.
- 소스 오프셋은 **커넥터 이름**을 기준으로 offset.storage.topic(또는 standalone 파일)에 저장된다.
  - 예: key `["file-src",{"filename":"/tmp/in.txt"}]`, value `{"position":24}`
- 싱크 오프셋은 그룹 `connect-<이름>`의 일반 컨슈머 오프셋이다. 그룹 이름은 `consumer.override.group.id`로 바꿀 수 있다(워커 override 정책이 허용할 때).
- 개발 API
  - `Connector.taskConfigs(maxTasks)`
  - `SourceTask.poll()` → `List<SourceRecord>`
  - `SinkTask.put()`, `flush()`, `preCommit()`(오프셋 커밋 전에 호출)
- 오프셋 REST
  - `GET .../offsets`는 3.5부터, `PATCH`와 `DELETE`는 3.6부터 된다.
  - **STOPPED 상태에서만** 바꿀 수 있다(PAUSED에서는 안 됨).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `connector.client.config.override.policy` (워커) | All | 3.0+ 기본, 커넥터의 `consumer.override.*` 허용 |

```bash
curl -X PUT    localhost:8083/connectors/orders-sink/stop
curl -s        localhost:8083/connectors/orders-sink/offsets
curl -X DELETE localhost:8083/connectors/orders-sink/offsets
curl -X PUT    localhost:8083/connectors/orders-sink/resume
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group connect-orders-sink
```

**시험 함정**
- 커넥터를 DELETE해도 소스 오프셋은 남는다. 같은 이름으로 다시 만들면 이전 위치부터 이어 읽는다. 처음부터 읽으려면 offsets DELETE를 하거나 다른 이름을 쓴다.
- pause 후 DELETE offsets를 보내면 거부된다. 반드시 stop을 먼저 한다.
- 싱크 lag는 `kafka-consumer-groups.sh --describe --group connect-<이름>`으로 본다.

**실무 연결**
- Debezium을 재스냅샷하려면 커넥터 이름을 바꾸거나, stop → DELETE offsets 순서로 해야 한다.
- Iceberg sink를 재처리할 때도 같은 리모컨 순서를 쓴다.

**내가 헷갈렸던 점**
- 틀린 생각: 오프셋은 Stopped 상태에서 seek으로 바꾼다.
  - 바로잡기: 상태(STOPPED)는 맞다. 다만 `seek()`은 컨슈머 Java API이고 Connect에는 없다.
  - 순서: `PUT /connectors/{n}/stop` → `DELETE`(또는 `PATCH`) `/connectors/{n}/offsets` → `PUT /connectors/{n}/resume`.

---

## 9. Exactly-once 소스 (KIP-618)

**한 줄 정의**: 소스 커넥터가 보낸 레코드와 소스 오프셋 쓰기를 **하나의 트랜잭션**으로 묶어 중복을 없앤다(3.3 이상, distributed 전용).

**비유**: 회사 결재 방식 바꾸기. 먼저 전원을 교육하고(preparing), 그다음 전원에게 적용한다(enabled).

**동작 원리**
- 기본 at-least-once에서 중복이 생기는 이유: 레코드 전송과 오프셋 플러시(`offset.flush.interval.ms`)가 따로 일어나서 크래시 사이에 틈이 생긴다.
- EOS 소스는 8장의 트랜잭션을 재사용해 전송과 오프셋을 함께 커밋한다. 읽는 쪽은 `isolation.level=read_committed`여야 의미가 있다.
- 기존 클러스터를 전환하는 순서
  1. 모든 워커를 `preparing`으로 롤링한다.
  2. 다시 `enabled`로 롤링한다.
  - 롤링 중에는 옛 워커와 새 워커가 섞여 있으므로 좀비 펜싱 준비가 필요해서 두 단계로 나뉜다.
  - 새 클러스터는 바로 `enabled`로 시작해도 된다.
- 싱크 EOS는 이 설정과 무관하다. 커넥터 구현(멱등 쓰기, 오프셋을 대상에 함께 저장)에 달려 있다.
- 비교: Streams는 `processing.guarantee=exactly_once_v2`, Connect 소스는 `exactly.once.source.support`로 켠다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `exactly.once.source.support` (워커) | **disabled** | disabled / preparing / enabled, distributed만 |
| `exactly.once.support` (소스 커넥터) | requested | required면 커넥터가 지원 못 할 때 생성 실패 |
| `transaction.boundary` (소스 커넥터) | **poll** | poll / interval(`transaction.boundary.interval.ms`) / connector |

**시험 함정**
- EOS를 켤 때 워커 한 대만 `enabled`로 바꾸는 건 틀리다. preparing → enabled 순서로 2단계 롤링이 필요하다.
- `processing.guarantee`는 Streams 설정이라 Connect와 혼동하면 안 된다.
- standalone에서는 지원되지 않는다.

**실무 연결**
- Iceberg sink의 EOS는 이 설정이 아니라 커넥터 자체의 커밋 코디네이터와 control 토픽으로 구현된다.
- MM2도 3.5 이상의 dedicated 모드에서 이 설정으로 정확히 한 번 복제를 한다(10장 참고).

**내가 헷갈렸던 점**
- 질문: preparing → enabled 2단계 롤링이 무슨 뜻인가?
  - 답: 롤링 재시작 도중에는 옛 워커와 새 워커가 섞여 있다. 그래서 먼저 전원이 새 방식을 "알게" 하고(preparing, 좀비 펜싱 준비), 그다음 전원이 적용한다(enabled). 처음부터 새로 만드는 클러스터는 바로 enabled로 시작한다.

---

## 복습에서 새로 헷갈린 점

- **(D35 아침 모의고사 10회 Q21) EOS 소스를 켜는 워커 설정을 쓰지 못함** → `exactly.once.source.support=enabled`(분산 워커, 기본 disabled, 기존 클러스터는 preparing을 거침). 커넥터 쪽은 `exactly.once.support`(requested/required)·`transaction.boundary`. 요령: 워커=source.support, 커넥터=support.

- **(D31 아침 모의고사 6회 Q23) 싱크 커넥터의 오프셋 저장 위치를 `offset.storage.topic`으로 고름** → 싱크는 컨슈머 그룹 `connect-<커넥터 이름>`이라 **`__consumer_offsets`**. `offset.storage.topic`(connect-offsets)은 **소스** 커넥터의 "Kafka 밖" 위치(Debezium binlog 위치 등). 싱크 진도 확인: `kafka-consumer-groups --describe --group connect-<name>`.

- (D20 저녁 복습) 레코드→바이트 구성요소를 'Serializer, 프로듀서 설정'으로, 커넥터별 Avro를 `value.serializer`로 2번 고름 → Connect에는 serializer 설정이 없음. **Converter**(`key.converter`/`value.converter`)를 워커에 두고 커넥터 설정에서 덮어씀. 순서: Task → SMT → Converter → Kafka.

## 관련 노트
- [01-kafka-basics.md](01-kafka-basics.md)
- [02-broker-topic-kraft.md](02-broker-topic-kraft.md)
- [03-producer.md](03-producer.md)
- [04-consumer.md](04-consumer.md)
- [05-admin-client.md](05-admin-client.md)
- [06-internals.md](06-internals.md) — 컴팩션(내부 토픽, 툼스톤)
- [07-reliability.md](07-reliability.md)
- [08-exactly-once.md](08-exactly-once.md) — 트랜잭션(EOS 소스의 기반)
- [10-mirroring.md](10-mirroring.md) — MM2 = Connect 위의 커넥터
- [11-security.md](11-security.md)

## 출처
- Apache Kafka 문서 — Kafka Connect: https://kafka.apache.org/documentation/#connect
- Apache Kafka 문서 — Connect configs: https://kafka.apache.org/documentation/#connectconfigs
- Apache Kafka 4.x — Kafka Connect Configs: https://kafka.apache.org/44/configuration/kafka-connect-configs/
- Apache Kafka 3.2 업그레이드 노트 (FileStream 클래스패스 제외): https://kafka.apache.org/documentation/#upgrade_320_notable
- Confluent — Kafka Connect Worker Configuration Properties: https://docs.confluent.io/platform/current/connect/references/allconfigs.html
- Confluent — Connect REST API: https://docs.confluent.io/platform/current/connect/references/restapi.html
- Confluent — Converters and Serialization: https://www.confluent.io/blog/kafka-connect-deep-dive-converters-serialization-explained/
- Confluent — JDBC Source connector config: https://docs.confluent.io/kafka-connectors/jdbc/current/source-connector/source_config_options.html
- KIP-298 Error Handling in Connect: https://cwiki.apache.org/confluence/spaces/KAFKA/pages/80453065/KIP-298+Error+Handling+in+Connect
- KIP-618 Exactly-Once Support for Source Connectors: https://cwiki.apache.org/confluence/display/KAFKA/KIP-618:+Exactly-Once+Support+for+Source+Connectors
- KIP-875 First-class offsets support in Kafka Connect: https://cwiki.apache.org/confluence/display/KAFKA/KIP-875%3A+First-class+offsets+support+in+Kafka+Connect
- (D38 저녁 모의 Q7) DLQ 3형제: errors.deadletterqueue.topic.name / .topic.replication.factor / .context.headers.enable(기본 false, __connect.errors.* 헤더). 변형 V1 ✅
