# 5장 · Managing Apache Kafka Programmatically — 코드로 카프카 관리하기

!!! abstract "이 장 한 줄"
    `kafka-topics.sh` 같은 CLI로 손으로 하던 관리 작업(토픽·설정·컨슈머 그룹·파티션·리더)을 **AdminClient(Admin API)** 로 코드에서 하는 법을 다뤄요. 핵심은 **모든 호출이 비동기(KafkaFuture)이고 결과는 최종 일관성**이라는 점이에요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x(KRaft, `alterConfigs` 제거)로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① AdminClient 개요<br/>비동기·최종 일관성"] --> B["② 수명 주기<br/>생성·설정·close"]
  B --> C["③ 토픽 관리"]
  C --> D["④ 설정 관리"]
  D --> E["⑤ 컨슈머 그룹 관리"]
  E --> F["⑥ 클러스터 메타데이터"]
  F --> G["⑦ 고급 작업<br/>파티션 추가·레코드 삭제<br/>리더 선출·재할당"]
  G --> H["⑧ 테스트<br/>MockAdminClient"]
```

---

## ① AdminClient 개요 — 영수증부터 주는 리모컨

```
admin.createTopics(...)  ──▶ 즉시 CreateTopicsResult 반환 (안에 KafkaFuture)
                                  │
                       .all().get()  ← 여기서 기다림, 실패는 ExecutionException(getCause()에 진짜 원인)
```

| 특징 | 뜻 |
|---|---|
| 비동기 | 메서드는 바로 `XxxResult`를 돌려주고, 결과·에러는 `.get()` 때 나와요 |
| 최종 일관성 | 컨트롤러가 받아들였어도 모든 브로커가 알기까지 잠깐 걸려요 → 만든 직후 다른 앱은 토픽을 모를 수 있음 |
| 옵션 객체 | 메서드마다 `XxxOptions`(예: `validateOnly`, `timeoutMs`) |
| 평평한 구조 | 계층 없이 `Admin` 인터페이스 하나에 메서드가 다 있음 |

## ② 수명 주기 — 만들고, 설정하고, 닫기

- 생성: `Admin.create(props)` (필수 `bootstrap.servers`). try-with-resources로 `close()`.
- 알아 둘 설정: `client.dns.lookup`(DNS 별칭·여러 IP 처리), `request.timeout.ms`(30 s), `default.api.timeout.ms`(60 s).

## ③ 토픽 관리

| 할 일 | 메서드 | CLI 짝 |
|---|---|---|
| 목록 | `listTopics()` | `kafka-topics --list` |
| 상세(리더·ISR) | `describeTopics()` | `--describe` |
| 생성 | `createTopics(new NewTopic(이름, 파티션, (short) RF))` | `--create` |
| 삭제 | `deleteTopics()` | `--delete` |

흔한 패턴: describe → `UnknownTopicOrPartitionException`이면 create. 브로커 수 < RF면 `InvalidReplicationFactorException`.

## ④ 설정 관리

- 조회 `describeConfigs(ConfigResource)` — 토픽·브로커·브로커 로거 리소스. 기본값인지 덮어쓴 값인지(`source`)도 알려 줘요.
- 변경 `incrementalAlterConfigs` — SET / DELETE / APPEND / SUBTRACT 연산 단위로 바꿔요.

## ⑤ 컨슈머 그룹 관리

| 할 일 | 메서드 |
|---|---|
| 그룹 목록·상세 | `listConsumerGroups()` · `describeConsumerGroups()` |
| 커밋 오프셋 보기 | `listConsumerGroupOffsets()` |
| 끝 오프셋(lag 계산) | `listOffsets(OffsetSpec.latest())` |
| 오프셋 수정 | `alterConsumerGroupOffsets()` — **그룹이 비어 있어야** 함 |
| 그룹 삭제 | `deleteConsumerGroups()` |

lag = 파티션 끝 오프셋 − 커밋 오프셋. 모니터링 도구가 이렇게 계산해요.

## ⑥ 클러스터 메타데이터

`describeCluster()` → 클러스터 ID, 브로커 목록, 컨트롤러. (KRaft에서는 `describeMetadataQuorum()`으로 쿼럼 상태도 볼 수 있어요.)

## ⑦ 고급 작업

| 작업 | 메서드 | 주의 |
|---|---|---|
| 파티션 늘리기 | `createPartitions(NewPartitions.increaseTo(n))` | **늘리기만**, 키→파티션 매핑이 바뀜 |
| 앞부분 레코드 삭제 | `deleteRecords(오프셋 이전)` | 로그 시작 오프셋을 앞으로 당김 |
| 리더 선출 | `electLeaders(PREFERRED / UNCLEAN)` | UNCLEAN은 데이터 유실 위험 |
| 레플리카 재할당 | `alterPartitionReassignments()` | 새 브로커에 자동으로 안 옮겨 주니 직접 |

## ⑧ 테스트 — MockAdminClient

실제 클러스터 없이 `MockAdminClient`로 관리 로직을 단위 테스트해요(일부 메서드만 흉내 냄).

!!! warning "2판 → 4.x에서 달라진 점"
    - `alterConfigs`(전체 덮어쓰기)는 **4.0에서 제거** → `incrementalAlterConfigs`만 남음.
    - ZooKeeper 직접 접근 도구들이 사라지고, 모든 관리는 **브로커/컨트롤러 API**(AdminClient·`--bootstrap-server`)로.
    - KRaft 관련 API 추가: `describeMetadataQuorum`, `addRaftVoter`/`removeRaftVoter`(동적 쿼럼), 피처 버전 `describeFeatures`/`updateFeatures`.
    - 새 그룹 프로토콜(KIP-848) 그룹도 `describeConsumerGroups`로 조회(그룹 type 표시).

!!! tip "실무 연결"
    MSK에서 토픽·ACL을 Terraform이나 배포 스크립트로 관리할 때 속에서 쓰는 게 이 API예요. Debezium/Connect가 내부 토픽을 만들 때도, lag 대시보드(Burrow·Cruise Control류)가 lag을 계산할 때도 AdminClient를 써요. Iceberg 싱크 재처리 전에 `alterConsumerGroupOffsets`로 오프셋을 되돌릴 땐 **커넥터를 먼저 멈춰서 그룹을 비워야** 해요.

## 시험 포인트 (CCDAK)

1. AdminClient 호출은 **비동기** → 에러는 `.get()`에서 `ExecutionException`.
2. 파티션은 `createPartitions`로 **늘리기만** 가능, `num.partitions`는 자동 생성 기본값.
3. 설정 변경은 `incrementalAlterConfigs`.
4. 그룹 오프셋 수정은 **그룹이 비어 있을 때만**.
5. RF > 브로커 수 → `InvalidReplicationFactorException`.

## 더 보기

- 개념 노트: [5장 AdminClient](../../notes/kafka/05-admin-client.md)
- 다음 요약: 6장 Kafka Internals (요청 처리, 복제, 세그먼트·인덱스, 컴팩션)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka — Admin API](https://kafka.apache.org/documentation/#adminapi) · [Admin Javadoc (4.x)](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/admin/Admin.html)
