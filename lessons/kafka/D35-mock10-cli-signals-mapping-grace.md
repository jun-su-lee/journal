# D35 · 모의고사 10회 — CLI 신호등 · 매핑 규칙 · grace 판정 + 오래 안 본 EOS·Connect

!!! abstract "오늘 목표"
    1. `kafka-topics --describe` 필터 4종과 `kafka-metadata-quorum describe` 2종을 **상황 → 옵션**으로 바로 고른다.
    2. SSL principal 매핑 규칙의 **`$숫자`(괄호 번호)·`/L`·`/U`** 를 손으로 계산한다.
    3. 윈도우 **grace 판정**을 "도착 순간의 stream time"으로 한 줄씩 할 수 있다.
    4. 오래 안 본 영역(트랜잭션 코디네이터·2단계 커밋, Connect EOS·오프셋 REST, Processor API·테스트, 위임 토큰)을 표 한 장으로 다시 떠올린다.

**지난 진도와의 연결**: 어제 아침 9회는 20/20이었지만, 저녁 복습은 11/17이었어요. 틀린 건 전부 **"직접 써야 하는 CLI 옵션·규칙 계산·시간 판정"** 이에요. 오늘은 그 셋을 그림 한 장씩으로 고정하고, 오래 안 본 영역을 짧게 훑어요. 10분이면 읽어요.

## 큰 그림

```mermaid
flowchart TB
  S["시험 상황"] --> T{"무엇을 묻나?"}
  T -->|"파티션 상태 찾기"| D["kafka-topics.sh --describe<br/>+ 필터 4종"]
  T -->|"KRaft 컨트롤러 상태"| Q["kafka-metadata-quorum.sh describe<br/>--status / --replication"]
  T -->|"인증서 → principal"| M["ssl.principal.mapping.rules<br/>RULE:정규식/치환/대소문자"]
  T -->|"늦은 레코드 받나?"| G["stream time ≥ 창 끝 + grace ?<br/>→ 버림"]
  T -->|"오래 안 본 영역"| O["EOS · Connect · Processor API · 위임 토큰"]
```

---

## 1. CLI 신호등 — 상황을 보고 옵션 고르기

**한 줄 정의**: `kafka-topics.sh --describe`에 붙이는 필터는 "**ISR이 얼마나 줄었나**"의 단계별 신호등이고, 컨트롤러(KRaft) 상태는 아예 다른 도구 `kafka-metadata-quorum.sh`로 봐요.

**비유**: 교실 출석부. 정원(RF) 3명, 최소 인원(min.insync.replicas) 2명.

| 출석(ISR) 상태 (RF 3, min.isr 2) | 🟡 `--under-replicated-partitions` | 🟢 `--at-min-isr-partitions` | 🟠 `--under-min-isr-partitions` | 🔴 `--unavailable-partitions` |
|---|---|---|---|---|
| ISR 3명 (정상) | – | – | – | – |
| ISR 2명 (= min) | ✅ | ✅ | – | – |
| ISR 1명 (< min, 리더 살아 있음) | ✅ | – | ✅ | – |
| 리더 없음 | ✅ | – | – | ✅ |

- **`acks=all`이 `NotEnoughReplicas`로 실패한다** → 가장 정확한 옵션은 🟠 `--under-min-isr-partitions`.
- **"다음에 하나만 더 빠지면 실패"** → 🟢 `--at-min-isr-partitions`.
- 조립법: `under` + `min-isr`(min.insync.replicas의 줄임) + `partitions`. 설정 이름(`--min-insync-replicas`)을 옵션으로 쓰면 오답!

### 컨트롤러 쪽은 다른 도구

```
kafka-metadata-quorum.sh --bootstrap-server b:9092 describe --status
  LeaderId: 3000  LeaderEpoch: 12  HighWatermark: 54321
  MaxFollowerLag: 0  CurrentVoters: [3000,3001,3002]  CurrentObservers: [1,2,3]

kafka-metadata-quorum.sh --bootstrap-server b:9092 describe --replication
  NodeId  LogEndOffset  Lag  LastFetchTimestamp  Status
  3000    54321         0    ...                 Leader
  3001    54321         0    ...                 Follower
  1       54300         21   ...                 Observer
```

| 묻는 것 | 명령 |
|---|---|
| 지금 대장(active controller)이 누구? 에포크·HW? | `describe --status` |
| 누가 얼마나 뒤처졌나(노드별 LEO·Lag)? | `describe --replication` |

!!! warning "시험 함정"
    - `describe`(동사)를 빼고 `--status`만 쓰면 명령이 안 돼요. **동사 + 옵션** 세트로 외워요.
    - 컨트롤러 질문에 `kafka-topics.sh --describe --topic __cluster_metadata`는 오답이에요.

!!! tip "실무 연결"
    MSK에선 브로커 셸을 못 쓰니 CloudWatch의 `UnderMinIsrPartitionCount`·`OfflinePartitionsCount`가 같은 신호등이에요(🟠·🔴).

## 2. SSL principal 매핑 규칙 — 세 칸 계산

**한 줄 정의**: `RULE:<정규식>/<치환>/<대소문자>` — 인증서 DN이 정규식에 맞으면 **괄호로 잡은 조각**을 치환 칸 순서대로 이어 붙여요. 맞는 규칙이 없으면 `DEFAULT` = DN 전체.

```
DN       : CN=Loader,OU=ETL,O=Acme,C=KR
정규식    : ^CN=([^,]+),OU=([^,]+),.*$
             └ $1=Loader  └ $2=ETL
치환      : $2-$1        →  ETL-Loader      (쓰인 순서대로! $2가 먼저)
대소문자   : /L           →  etl-loader      (/U면 ETL-LOADER, 없으면 그대로)
결과 principal : User:etl-loader
```

| 칸 | 기억할 것 |
|---|---|
| `$숫자` | 정규식의 **몇 번째 괄호**인지. 치환 칸에 **쓰인 순서**대로 붙는다 |
| `/L` `/U` | 결과 전체를 소문자/대문자로 |
| 규칙 여러 개 | 왼쪽부터 **처음 맞는 규칙 하나만** |
| 아무것도 안 맞음 | `DEFAULT` → `User:CN=Loader,OU=ETL,O=Acme,C=KR` |

!!! warning "시험 함정"
    - ACL에 쓰는 이름은 항상 **`User:` 접두어**가 붙은 형태예요.
    - `$1.$2`인데 순서를 뒤집어 쓰는 실수가 잦아요. 치환 칸을 **왼쪽부터 읽으며** 괄호 번호를 대입하세요.

## 3. grace 판정 — "도착 순간의 stream time"

**한 줄 정의**: 창 `[시작, 끝)`은 **stream time ≥ 끝 + grace**가 되는 순간 닫혀요. 늦게 온 레코드는 **도착한 그 순간의 stream time**으로 판정해요.

stream time = 지금까지 본 레코드 타임스탬프의 **최댓값**(늦은 레코드는 stream time을 되돌리지 않음).

예) 텀블링 10분 `[12:00, 12:10)`, grace 2분 → **12:12에 닫힘**

| 도착 순서 | 레코드 시각 | 도착 후 stream time | 판정 (창 12:00) |
|---|---|---|---|
| 1 | 12:03 | 12:03 | 받음 |
| 2 | 12:11 | 12:11 | (다음 창으로) |
| 3 | 12:05 | 12:11 (그대로) | 12:11 < 12:12 → **받음** |
| 4 | 12:13 | 12:13 | (다음 창) → 이제 12:00 창 닫힘 |
| 5 | 12:08 | 12:13 | 12:13 ≥ 12:12 → **버림** |

→ 12:00 창의 count = **2**. `suppress(untilWindowCloses)`를 쓰면 4번째 레코드가 도착해 닫히는 순간 최종값 2를 **한 번** 내보내요.

!!! warning "시험 함정"
    - `ofSizeWithNoGrace` = grace 0 → 창 끝을 넘긴 stream time 이후 늦은 레코드는 바로 버림.
    - "레코드 시각이 창 안이니 받는다"는 반쪽 답이에요. **닫혔는지(stream time)** 를 먼저 봐요.

### 덤: co-partitioning
조인하는 두 토픽은 **파티션 수가 같아야** 하고(다르면 시작 시 `TopologyException`), **같은 키 → 같은 번호 파티션**(같은 파티셔너)이어야 해요. 카프카는 **파티션 수만 검사**하므로, 파티셔너가 다르면 에러 없이 **조인이 조용히 빠져요**. 해결: `repartition()`/`selectKey` 또는 `GlobalKTable`.

## 4. 오래 안 본 영역 한 장 정리

| 영역 | 꼭 기억할 것 |
|---|---|
| 트랜잭션 코디네이터 | `hash(transactional.id) % 50` → `__transaction_state` 그 파티션의 **리더 브로커**가 담당 (그룹 코디네이터·KRaft 컨트롤러와 다른 역할) |
| 2단계 커밋 | `commitTransaction()` → ① PrepareCommit을 `__transaction_state`에 기록 → ② 등록된 모든 파티션(+`__consumer_offsets`)에 **커밋 마커** → ③ CompleteCommit 기록 |
| 멈춘 트랜잭션 | 프로듀서가 죽으면 `transaction.timeout.ms`(기본 60초)가 지나야 코디네이터가 abort → 그동안 LSO가 멈추고 `read_committed` 컨슈머 lag이 쌓임 |
| Connect EOS 소스 | 워커 설정 `exactly.once.source.support=enabled`(분산 모드), 커넥터 `exactly.once.support=required`, 경계 `transaction.boundary=poll`(기본) |
| Connect 오프셋 REST (3.6+) | 커넥터를 **STOPPED**로(`PUT /connectors/x/stop`) → `GET/PATCH/DELETE /connectors/x/offsets`. PAUSED 상태로는 안 됨 |
| Processor API 펑추에이션 | `STREAM_TIME` = 레코드가 와서 stream time이 움직여야 실행 / `WALL_CLOCK_TIME` = 입력 없어도 실제 시간으로 실행 |
| TopologyTestDriver | 브로커 없이 실행. 벽시계 펑추에이터는 `driver.advanceWallClockTime()`, 레코드 시각은 `TestInputTopic.advanceTime()` |
| 위임 토큰 | 카프카가 직접 발급, 인증은 **SCRAM + `tokenauth="true"`**, 브로커에 `delegation.token.secret.key` 필요, **토큰으로 인증한 연결에서는 새 토큰을 만들 수 없음** |

!!! tip "실무 연결"
    Debezium on MSK Connect를 EOS 소스로 돌리려면 워커 수준 설정(`exactly.once.source.support`)이 필요해요. Iceberg 싱크 재처리 때 오프셋을 되돌리려면 **stop → DELETE/PATCH offsets → resume** 순서예요.

---

## 한눈에 요약

1. ISR < min.isr(리더 있음) = `--under-min-isr-partitions`, 컨트롤러 = `kafka-metadata-quorum.sh describe --status / --replication`.
2. 매핑 규칙 = 괄호 번호를 **치환 칸에 쓰인 순서대로**, `/L`·`/U`, 결과에 `User:`.
3. grace = **도착 순간 stream time ≥ 창 끝 + grace**면 버림.
4. co-partitioning = 파티션 수(검사함) + 같은 파티셔너(검사 안 함).
5. EOS 커밋 = Prepare → 마커 → Complete, Connect 오프셋 수정은 STOPPED에서.

## 출처

- [Apache Kafka — Basic ops: kafka-topics describe options](https://kafka.apache.org/documentation/#basic_ops)
- [Apache Kafka — KRaft: kafka-metadata-quorum tool](https://kafka.apache.org/documentation/#kraft_metadata_tool)
- [Apache Kafka — SSL principal mapping (`ssl.principal.mapping.rules`)](https://kafka.apache.org/documentation/#security_authz_ssl)
- [Kafka Streams — Windowing, grace period](https://kafka.apache.org/documentation/streams/developer-guide/dsl-api.html#windowing)
- [KIP-875 — First-class offsets support in Kafka Connect](https://cwiki.apache.org/confluence/display/KAFKA/KIP-875%3A+First-class+offsets+support+in+Kafka+Connect)
- [KIP-618 — Exactly-once support for source connectors](https://cwiki.apache.org/confluence/display/KAFKA/KIP-618%3A+Exactly-Once+Support+for+Source+Connectors)
- [Apache Kafka — Delegation tokens](https://kafka.apache.org/documentation/#security_delegation_token)

문제는 대화에서 풀어요.
