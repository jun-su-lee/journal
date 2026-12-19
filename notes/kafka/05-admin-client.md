---
title: "5장 Managing Apache Kafka Programmatically — AdminClient"
chapter: 5
days: [D8]
updated: 2026-12-05
---

# 5장 AdminClient 개념 노트

## 개요

AdminClient(Admin API)는 `kafka-topics.sh`, `kafka-configs.sh`, `kafka-consumer-groups.sh` 같은 CLI로 손으로 하던 관리 작업을 코드로 하는 도구다. 모든 메서드는 비동기라 즉시 `XxxResult`(안에 `KafkaFuture`)를 돌려주고, 결과와 에러는 `.get()`을 부를 때에야 `ExecutionException`으로 감싸져 나온다. 결과는 최종 일관성이라 만든 직후 다른 브로커가 아직 모를 수 있다. Kafka 4.x 기준으로 설정 변경은 `incrementalAlterConfigs`만 남았고(`alterConfigs`는 4.0에서 제거), 그룹 오프셋 수정은 그룹이 비어 있어야 한다.

## 그림으로 보기

```mermaid
flowchart LR
  APP["앱 코드"] -- "createTopics / describeConfigs ..." --> AC["AdminClient"]
  AC -- "요청" --> BR["아무 브로커"]
  BR -- "컨트롤러로 전달 (토픽 생성 등)" --> CT["KRaft 컨트롤러"]
  AC -- "즉시 반환" --> F["KafkaFuture"]
  F -- ".get() / .all().get()" --> APP
```

## 목차

1. [AdminClient 기초와 비동기 KafkaFuture](#adminclient-기초와-비동기-kafkafuture)
2. [토픽 관리](#토픽-관리)
3. [설정 관리](#설정-관리)
4. [컨슈머 그룹 관리](#컨슈머-그룹-관리)
5. [클러스터 메타데이터와 고급 작업](#클러스터-메타데이터와-고급-작업)

---

## AdminClient 기초와 비동기 KafkaFuture

**한 줄 정의** — `Admin.create(props)`로 만든 관리 클라이언트로, 모든 호출이 비동기이며 `.all().get()`으로 완료를 기다리고 에러는 `ExecutionException`으로 받는다.

**비유** — 원격 관리 리모컨. 버튼을 누르면 영수증(Future)만 받고, `.get()`을 해야 결과·에러를 본다.

**동작 원리**
- 생성: `Admin.create(props)` 또는 `AdminClient.create(props)`. 다 쓰면 `close(Duration)`(try-with-resources).
- 호출 → `CreateTopicsResult` 등 → `KafkaFuture` → `.all().get()`(전체) 또는 항목별 future.
- 메서드가 예외를 직접 던지지 않는다. 실패는 `.get()`에서 `ExecutionException`, 실제 원인은 `getCause()`(예: `TopicExistsException`, `InvalidReplicationFactorException`).
- 최종 일관성: 컨트롤러가 메타데이터를 모든 브로커에 전파하기 전에는 다른 앱이 `UnknownTopicOrPartitionException`을 볼 수 있다 → 잠시 후 재시도/describe로 확인.

| 설정 | 기본값 | 메모 |
|---|---|---|
| request.timeout.ms | 30000 | 요청 하나 응답 대기 |
| default.api.timeout.ms | 60000 | API 호출 전체 기본 타임아웃 |

```java
Properties p = new Properties();
p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
try (Admin admin = Admin.create(p)) {
  try {
    admin.createTopics(List.of(new NewTopic("orders", 6, (short) 3))).all().get();
  } catch (ExecutionException e) {
    if (!(e.getCause() instanceof TopicExistsException)) throw e;
  }
}
```

**시험 함정**
- "createTopics가 바로 리턴했는데 에러는?" → `.get()`에서 `ExecutionException`. 콜백 필수도, 동기 반환도 아니다.
- 생성 직후 다른 클라이언트가 토픽을 모르는 건 버그가 아니라 최종 일관성.

**실무 연결**
- MSK 토픽 프로비저닝 스크립트·IaC, Debezium/Connect가 내부 토픽을 자동 생성할 때 내부적으로 이 API를 쓴다.

**내가 헷갈렸던 점**
- 오해: 단일 브로커에서 RF 3으로 `createTopics(...).all().get()` 결과 모름. → 정정: `ExecutionException`(원인 `InvalidReplicationFactorException`). 메서드가 직접 던지지 않고 Future에 싸서 준다.

---

## 토픽 관리

**한 줄 정의** — `listTopics`, `describeTopics`, `createTopics`, `deleteTopics`, `createPartitions`로 토픽을 조회·생성·삭제·확장한다.

**비유** — `NewTopic(이름, 파티션 수, (short) RF)` = `kafka-topics --create --topic --partitions --replication-factor`.

**동작 원리**
- `new NewTopic(name, partitions, (short) rf)`, 또는 `Optional.empty()`로 브로커 기본값 사용. `.configs(Map.of("retention.ms", "86400000"))`로 토픽 설정 동시 지정.
- `CreateTopicsOptions().validateOnly(true)` = 실제 생성 없이 검증만.
- `describeTopics(names).allTopicNames()` → 파티션별 리더·ISR.
- 흔한 패턴: describe → `UnknownTopicOrPartitionException`이면 create.
- `createPartitions(Map.of("orders", NewPartitions.increaseTo(12)))` — **늘리기만**. 키→파티션 매핑이 바뀌어 키 순서가 깨질 수 있다.

```java
TopicDescription d = admin.describeTopics(List.of("orders")).allTopicNames().get().get("orders");
d.partitions().forEach(pi -> System.out.println(pi.partition()+" leader="+pi.leader().id()+" isr="+pi.isr()));
```

**시험 함정**
- 브로커 수 < RF → `InvalidReplicationFactorException`(단골).
- 파티션 줄이기 → `InvalidPartitionsException`.
- RF 변경은 `createPartitions`가 아니라 **reassignment**(`alterPartitionReassignments` / `kafka-reassign-partitions.sh`).

**실무 연결**
- Debezium 토픽을 미리 만들 때 파티션 수를 넉넉히: 나중에 늘리면 같은 PK의 이벤트 순서가 파티션을 넘나들 수 있다.

**내가 헷갈렸던 점**
- 질문: `createTopics(new NewTopic("orders", 6, (short) 3))`가 무슨 뜻? → CLI `--topic orders --partitions 6 --replication-factor 3` 대응. `(short)`는 RF 타입이 short라서.

---

## 설정 관리

**한 줄 정의** — `ConfigResource`로 대상을 고르고 `describeConfigs`로 조회, `incrementalAlterConfigs` + `AlterConfigOp`로 바꿀 항목만 바꾼다.

**비유** — 토픽 설정 = 브로커 기본값 위에 붙인 포스트잇. 떼기 = `OpType.DELETE`(SET "" 아님). incremental = 조금씩 바꾸기.

**동작 원리**
- `new ConfigResource(ConfigResource.Type.TOPIC | BROKER, name)`.
- `describeConfigs` 결과의 `source()`(DEFAULT_CONFIG vs DYNAMIC_TOPIC_CONFIG 등), `isDefault()`로 기본값인지 구분.
- `AlterConfigOp.OpType`: `SET`, `DELETE`(오버라이드 제거 → 브로커 기본값), `APPEND`/`SUBTRACT`(리스트형 설정, 예: `cleanup.policy=compact,delete`).
- 옛 `alterConfigs`(전체 덮어쓰기)는 deprecated → **4.0에서 제거**(KAFKA-17610). `kafka-configs.sh`도 incremental을 쓴다(KIP-1011).

```java
ConfigResource r = new ConfigResource(ConfigResource.Type.TOPIC, "orders");
admin.incrementalAlterConfigs(Map.of(r, List.of(
    new AlterConfigOp(new ConfigEntry("cleanup.policy", "compact"), AlterConfigOp.OpType.SET),
    new AlterConfigOp(new ConfigEntry("retention.ms", null), AlterConfigOp.OpType.DELETE)
))).all().get();
```
CLI 대응: `kafka-configs.sh --alter --entity-type topics --entity-name orders --add-config cleanup.policy=compact --delete-config retention.ms`

**시험 함정**
- 4.x에서 `retention.ms` 하나만 바꾸기 → `incrementalAlterConfigs` + SET.
- 토픽 오버라이드 제거 → DELETE(ConfigEntry 값은 null 가능).
- 토픽 설정 이름은 `log.`가 빠진 형태(브로커 `log.retention.ms` ↔ 토픽 `retention.ms`).

**실무 연결**
- MSK에서 Debezium 스키마 히스토리 토픽 같은 특정 토픽만 리텐션을 바꿀 때 다른 오버라이드를 날리지 않는 방법.

**내가 헷갈렸던 점**
- 오해: 한 설정만 바꾸는 메서드·오버라이드 제거 OpType 모름 → 이후 `incrementalAlterConfigs` + `SET ""`. → 정정: 제거는 `OpType.DELETE`(포스트잇 떼기).

---

## 컨슈머 그룹 관리

**한 줄 정의** — `listConsumerGroups`, `describeConsumerGroups`, `listConsumerGroupOffsets`, `alterConsumerGroupOffsets` 등으로 그룹 상태·커밋 오프셋·lag를 다루며, 오프셋 수정은 그룹이 비어 있을 때만 된다.

**비유** — 그룹들의 책갈피 대장. 책갈피를 옮기려면 그 책을 읽는 사람이 모두 자리를 비워야 한다.

**동작 원리**
- `describeConsumerGroups`: 멤버·할당·상태.
- lag = `listOffsets(Map<TP, OffsetSpec.latest()>)`(로그 끝) − `listConsumerGroupOffsets(group)`(커밋).
- `OffsetSpec.earliest()` / `latest()` / `forTimestamp(ts)` — "1시간 전 위치"를 찾아 되감기 = CLI `--to-datetime` / `--by-duration`.
- `alterConsumerGroupOffsets(group, Map.of(tp, new OffsetAndMetadata(1000)))` — 활성 멤버가 있으면 실패(`UnknownMemberIdException`). 멤버들이 곧 덮어쓰기 때문.
- `deleteConsumerGroups`, `removeMembersFromConsumerGroup`(정적 멤버 내보내기).

```java
var committed = admin.listConsumerGroupOffsets("g-sink").partitionsToOffsetAndMetadata().get();
var req = committed.keySet().stream().collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
var ends = admin.listOffsets(req).all().get();
committed.forEach((tp, om) -> System.out.println(tp + " lag=" + (ends.get(tp).offset() - om.offset())));
```

CLI 대응 (`kafka-consumer-groups.sh`):
```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group g-sink --topic orders \
  --reset-offsets --by-duration PT1H --dry-run   # 미리보기(기본)
kafka-consumer-groups.sh ... --reset-offsets --to-earliest --execute   # 적용
```
옵션: `--to-earliest`, `--to-latest`, `--to-offset N`, `--shift-by ±N`, `--to-datetime`, `--by-duration`, `--to-current`, `--from-file`.

**시험 함정**
- 커밋 1200, latest 1500 → lag 300 (두 호출: `listConsumerGroupOffsets` + `listOffsets(OffsetSpec.latest())`).
- 활성 그룹에 `alterConsumerGroupOffsets` 또는 `--reset-offsets --execute` → 실패("Assignments can only be reset if the group is inactive").
- `--execute` 없으면 미리보기만.

**실무 연결**
- Debezium → Iceberg sink를 1시간 전부터 다시 넣기 = 커넥터 정지 → `--by-duration PT1H --execute` → 재시작. (Connect 4.x는 REST로도 가능 — 09장)
- MSK lag 대시보드(Burrow/CloudWatch)가 내부적으로 같은 latest − committed 계산.

---

## 클러스터 메타데이터와 고급 작업

**한 줄 정의** — `describeCluster`로 클러스터 정보를 보고, `deleteRecords`·`electLeaders`·`alterPartitionReassignments`로 데이터·리더·복제본을 조작하며, `MockAdminClient`로 테스트한다.

**비유** — 리더 쏠림 복구 = 반장에게 완장 돌려주기(preferred election, 데이터 이동 없음). 복제본 이동 = 전학(reassign, 데이터 복사).

**동작 원리**
- `describeCluster().clusterId() / controller() / nodes()`.
- `deleteRecords(Map.of(tp, RecordsToDelete.beforeOffset(500)))` — 세그먼트 삭제가 아니라 log start offset(low watermark)을 500으로 이동. CLI `kafka-delete-records.sh --offset-json-file`.
- `electLeaders(ElectionType.PREFERRED, partitions)` — 리더를 복제본 리스트 첫 번째로. `UNCLEAN` — ISR 밖에서도 선출(유실 위험).
- `alterPartitionReassignments` — 복제본 이동·RF 변경.
- `MockAdminClient` — 브로커 없이 단위 테스트.

**시험 함정**
- `deleteRecords(beforeOffset(500))` 후 offset 100으로 seek(earliest) → 범위 밖 → 500부터 읽음.
- 브로커 재시작 후 리더를 첫 복제본으로 되돌리기 → PREFERRED.
- RF 2→3 → `alterPartitionReassignments`(createPartitions·incrementalAlterConfigs 아님).

**실무 연결**
- MSK 브로커 교체 후 리더 쏠림은 `kafka-leader-election.sh --election-type PREFERRED`(= electLeaders)로 해결, 데이터 이동이 필요할 때만 reassign.

**내가 헷갈렸던 점**
- 오해: 리더 쏠림 복구 = `kafka-reassign-partitions`. → 정정: preferred election(완장만 돌려줌). reassign은 데이터 이동.

---

## 관련 노트

- [01-kafka-basics.md](01-kafka-basics.md)
- [02-broker-topic-kraft.md](02-broker-topic-kraft.md) — 브로커·토픽 설정, CLI
- [04-consumer.md](04-consumer.md) — 그룹·오프셋 커밋·auto.offset.reset
- [06-internals.md](06-internals.md) — 리더 선출, reassign, log start offset
- [09-connect.md](09-connect.md) — 커넥터 오프셋 리셋(REST)

## 출처

- Admin API Javadoc (Kafka 4.0): https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/admin/Admin.html
- Apache Kafka 4.0 Admin Configs: https://kafka.apache.org/40/configuration/admin-configs/
- Kafka 4.0.0 Release Notes (KAFKA-17610): https://apache.cs.uu.nl/kafka/4.0.0/RELEASE_NOTES.html
- KIP-1011: https://cwiki.apache.org/confluence/display/KAFKA/KIP-1011:+Use+incrementalAlterConfigs+when+updating+broker+configs+by+kafka-configs.sh
- Apache Kafka 4.0 Consumer Configs: https://kafka.apache.org/40/configuration/consumer-configs/
- Confluent, manage consumer groups: https://docs.confluent.io/kafka/operations-tools/manage-consumer-groups.html

## 내가 헷갈렸던 점 (모의고사·복습)

- (D33 저녁 모의 Q21) 기존 토픽 파티션 늘리기 = createPartitions(NewPartitions.increaseTo(n)). alterConfigs로 num.partitions를 바꾸는 게 아님(num.partitions는 자동 생성 토픽 기본값인 브로커 설정).
