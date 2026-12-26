# 12장 · Administering Kafka — 카프카 관리하기

🎬 [영상](https://claude.ai/artifact/LC9mvimnjRJQ1Z3KeZdqZi) · 🃏 [그림카드](https://claude.ai/artifact/LniqaEAW4m5nTjfTdVCuhY) — claude.ai에서 열려요

!!! abstract "이 장 한 줄"
    운영자가 매일 쓰는 CLI 도구 모음이에요. **토픽**(만들기·늘리기·지우기) → **컨슈머 그룹**(조회·오프셋 리셋) → **동적 설정**(재시작 없이 바꾸기·쿼터) → **콘솔 프로듀서/컨슈머** → **파티션 관리**(선호 리더·재할당·로그 덤프) → 마지막으로 **위험한 작업**까지. "어떤 문제에 어떤 `kafka-*.sh`를 꺼내나"를 잡는 장이에요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x(모든 도구가 `--bootstrap-server`만 받음, ZooKeeper 옵션·직접 조작 절 삭제)로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 토픽 작업<br/>kafka-topics"] --> B["② 컨슈머 그룹<br/>kafka-consumer-groups"]
  B --> C["③ 동적 설정<br/>kafka-configs"]
  C --> D["④ 콘솔로 쓰고 읽기<br/>console producer/consumer"]
  D --> E["⑤ 파티션 관리<br/>leader-election · reassign · dump-log"]
  E --> F["⑥ 기타 도구"]
  F --> G["⑦ 위험한 작업"]
```

---

## ① 토픽 작업 — `kafka-topics.sh`

| 하고 싶은 것 | 옵션 | 메모 |
|---|---|---|
| 만들기 | `--create --topic t --partitions 6 --replication-factor 3` | `--if-not-exists`로 이미 있으면 조용히 넘어감 |
| 목록 | `--list` | `--exclude-internal`로 `__consumer_offsets` 등 숨김 |
| 상세 | `--describe` | 리더·복제·ISR, 토픽별 설정 덮어쓰기 |
| 문제 파티션만 | `--describe --under-replicated-partitions` / `--under-min-isr-partitions` / `--unavailable-partitions` | 장애 확인 1순위 |
| 파티션 늘리기 | `--alter --partitions 12` | **줄이기는 불가**, 키→파티션 매핑이 바뀜 |
| 지우기 | `--delete` | 브로커 `delete.topic.enable=true`(기본) 필요, 비동기 |

```
파티션을 줄이고 싶다? → 불가능. 새 토픽을 만들어 옮기는 수밖에 없어요.
키가 있는 토픽에서 늘리면? → hash(key) % N 이 바뀌어 같은 키가 다른 파티션으로 → 순서 깨짐 주의
```

## ② 컨슈머 그룹 — `kafka-consumer-groups.sh`

| 하고 싶은 것 | 옵션 |
|---|---|
| 그룹 목록 | `--list` (4.x는 모든 그룹 유형을 보는 `kafka-groups.sh`도 있음) |
| 그룹 상세(lag 표) | `--describe --group g` → CURRENT-OFFSET, LOG-END-OFFSET, LAG, CONSUMER-ID |
| 멤버·상태만 | `--describe --members` / `--state` |
| 그룹 삭제 | `--delete --group g` (멤버가 없어야 함) |
| 오프셋 리셋 | `--reset-offsets --to-earliest / --to-latest / --to-datetime / --by-duration / --shift-by / --to-offset --topic t` |
| 오프셋 내보내기·가져오기 | `--reset-offsets … --export` → CSV, `--from-file` |

```
--reset-offsets 는 기본이 '미리보기'(--dry-run).  실제 적용은 --execute.
그룹이 활성(멤버 있음) 상태면 리셋이 거부돼요 → 컨슈머를 먼저 멈추기.
```

## ③ 동적 설정 — `kafka-configs.sh`

재시작 없이 바꾸는 설정을 **엔터티 유형**별로 다뤄요.

| `--entity-type` | 예 | 쓰는 곳 |
|---|---|---|
| `topics` | `--alter --add-config retention.ms=86400000` | 토픽별 덮어쓰기 |
| `brokers` | `--entity-name 1` 또는 `--entity-default` | 브로커 하나 / 클러스터 기본(동적) |
| `clients` · `users` | `--add-config producer_byte_rate=1048576,consumer_byte_rate=…` | **쿼터** |
| `ips` | `connection_creation_rate` | IP별 연결 쿼터 |

| 동작 | 옵션 |
|---|---|
| 보기 | `--describe` (`--all`이면 기본값까지) |
| 추가·변경 | `--alter --add-config k=v` |
| 되돌리기 | `--alter --delete-config k` → 상위 기본값으로 돌아감 |

```
설정이 적용되는 우선순위
  토픽 덮어쓰기 > 브로커별 동적 > 클러스터 동적 기본(--entity-default) > server.properties > 코드 기본값
```

## ④ 콘솔 프로듀서·컨슈머

| 도구 | 자주 쓰는 옵션 |
|---|---|
| `kafka-console-producer.sh` | `--property parse.key=true --property key.separator=:` (키 넣기), `--producer-property acks=all` |
| `kafka-console-consumer.sh` | `--from-beginning`, `--group g`, `--max-messages N`, `--partition p --offset o`, `--property print.key=true print.timestamp=true` |
| 내부 토픽 들여다보기 | `--topic __consumer_offsets --formatter …OffsetsMessageFormatter` |

콘솔 컨슈머는 `--group`을 안 주면 임시 그룹(`console-consumer-…`)을 만들어요.

## ⑤ 파티션 관리

```
선호 리더(preferred leader) = 복제 목록의 첫 번째 브로커
브로커 재시작 → 리더가 다른 곳으로 몰림 → 되돌리기:
  자동: auto.leader.rebalance.enable=true (기본, 주기적 검사)
  수동: kafka-leader-election.sh --election-type PREFERRED --all-topic-partitions
```

| 작업 | 도구 | 요점 |
|---|---|---|
| 선호 리더 복귀 | `kafka-leader-election.sh` | `--election-type UNCLEAN`은 위험(유실) |
| 복제 위치·개수 바꾸기 | `kafka-reassign-partitions.sh` | `--generate` → `--execute --throttle` → `--verify`(throttle 해제) |
| 복제 수(RF) 늘리기 | 같은 도구 | JSON에 브로커를 더 적어서 실행 |
| 세그먼트 열어 보기 | `kafka-dump-log.sh --files 000…0.log --print-data-log` | 배치·오프셋·인덱스 확인 |
| 디스크별 크기 | `kafka-log-dirs.sh --describe` | JBOD 디스크 사용량 |

## ⑥ 기타 도구 (4.x 기준)

| 도구 | 용도 |
|---|---|
| `kafka-acls.sh` | ACL (11장) |
| `kafka-metadata-quorum.sh` | KRaft 쿼럼 현황(`describe --status` / `--replication`) |
| `kafka-features.sh` | `metadata.version` 등 기능 레벨 |
| `kafka-storage.sh` | 새 노드 디스크 포맷(`format`) |
| `kafka-transactions.sh` | 걸린 트랜잭션 찾기·중단 |
| `kafka-delete-records.sh` | 특정 오프셋 이전 레코드 삭제 |
| `kafka-producer-perf-test.sh` / `kafka-consumer-perf-test.sh` | 성능 측정 |

## ⑦ 위험한 작업

책은 컨트롤러를 강제로 옮기거나, 지워지지 않는 토픽을 ZooKeeper에서 직접 지우는 방법을 "최후의 수단"으로 소개해요. **4.x에는 ZooKeeper가 없어서 이 절은 대부분 해당 없음**이에요. 지금 위험한 작업은 `UNCLEAN` 선출, `kafka-delete-records`, 쓰는 중인 그룹의 오프셋 리셋 같은 "되돌릴 수 없는" 명령이에요.

!!! warning "2판 → 4.x에서 달라진 점"
    - 모든 관리 도구에서 **`--zookeeper` 옵션이 사라졌어요**(KIP-604). `--bootstrap-server`(+ `--command-config`로 보안 설정)만 써요.
    - 옛 `kafka-preferred-replica-election.sh`는 없어지고 **`kafka-leader-election.sh`**가 대신해요.
    - 컨트롤러 이동·ZooKeeper 직접 수정 절은 KRaft에선 해당 없음. 대신 `kafka-metadata-quorum.sh`·`kafka-storage.sh`·`kafka-features.sh`가 생겼어요.
    - `kafka-replica-verification.sh`는 3.9에서 deprecated(5.0 제거 예정, KIP-1067)라 대신 `--under-replicated-partitions`·지표로 확인해요.

!!! tip "실무 연결"
    MSK에서도 이 CLI를 그대로 써요(IAM이면 `--command-config`에 `sasl.mechanism=AWS_MSK_IAM`). Debezium 재적재 전엔 `kafka-consumer-groups --reset-offsets --to-datetime … --dry-run`으로 미리보기 → `--execute`. Iceberg sink 커넥터 그룹은 이름이 `connect-<커넥터 이름>`이라 그 이름으로 lag를 봐요. 브로커 교체 시 `kafka-reassign-partitions --throttle`로 복제 트래픽을 묶어 두고, 끝나면 `--verify`로 throttle을 풀어요.

## 시험 포인트 (CCDAK)

1. 파티션은 **늘리기만** 가능(`kafka-topics --alter --partitions`), 키 순서가 깨질 수 있다.
2. 오프셋 리셋은 그룹이 **비활성**일 때, 기본 dry-run → `--execute`.
3. 토픽 설정 바꾸기 = `kafka-configs --entity-type topics --alter --add-config`, 되돌리기 = `--delete-config`.
4. 선호 리더 복귀 = `kafka-leader-election --election-type PREFERRED`, 복제 이동 = `kafka-reassign-partitions`.
5. 쿼터는 `kafka-configs --entity-type users/clients`의 `producer_byte_rate`·`consumer_byte_rate`.

## 더 보기

- 개념 노트: [12·13장 운영과 모니터링](../../notes/kafka/12-operations-monitoring.md) · 관련: [5장 AdminClient](../../notes/kafka/05-admin-client.md), [2장 브로커·KRaft](../../notes/kafka/02-broker-topic-kraft.md), [4장 컨슈머(오프셋)](../../notes/kafka/04-consumer.md)
- 다음 요약: 13장 Monitoring Kafka (지표·SLO·lag 모니터링)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka — Basic Kafka Operations](https://kafka.apache.org/documentation/#basic_ops) · [Apache Kafka — Broker configs](https://kafka.apache.org/documentation/#brokerconfigs) · [KIP-604 Remove ZooKeeper flags](https://cwiki.apache.org/confluence/display/KAFKA/KIP-604%3A+Remove+ZooKeeper+Flags+from+the+Administrative+Tools) · [KIP-1067 ReplicaVerificationTool 제거](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/311627623/KIP-1067+Remove+ReplicaVerificationTool+in+5.0+deprecate+in+3.9)
