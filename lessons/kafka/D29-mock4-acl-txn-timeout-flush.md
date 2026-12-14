# D29 · 모의고사 4회 — ACL · 트랜잭션 타임아웃 · 플러시 바로잡기

!!! abstract "오늘 목표"
    1. Kafka 4.x에서 **멱등 프로듀서 / 트랜잭션 프로듀서 / 컨슈머**가 각각 어떤 ACL이 필요한지 표 한 장으로 구분한다.
    2. 이름이 비슷한 **transaction.timeout.ms(프로듀서)** 와 **transaction.max.timeout.ms(브로커)** 를 헷갈리지 않는다.
    3. 카프카가 **fsync를 직접 하지 않는 이유**와 `log.flush.*` 설정의 기본값을 설명할 수 있다.

**지난 진도와의 연결**: 어제 아침 모의고사 3회 19/20, 저녁 복습 11/12를 마쳤어요. 틀린 개념(멱등 쓰기 ACL, 트랜잭션 타임아웃 두 개, 플러시 설정)을 여기서 다시 잡고, 대화에서 **모의고사 4회 20문항**을 풀어요. 복습이 많이 밀려 있어서 이 페이지는 **개념 3개 + 4회 범위 지도**만 있어요. 8분이면 읽어요.

## 큰 그림 — 오늘 볼 3칸

```mermaid
flowchart LR
  subgraph ACL["① 누가 어떤 권한?"]
    P1["멱등 프로듀서<br/>Topic WRITE만"]
    P2["트랜잭션 프로듀서<br/>+ TransactionalId WRITE<br/>+ Group READ(오프셋)"]
  end
  subgraph TO["② 타임아웃 두 개"]
    T1["transaction.timeout.ms<br/>프로듀서가 요청 · 60초"]
    T2["transaction.max.timeout.ms<br/>브로커 상한 · 15분"]
    T1 -- "넘으면 거절" --> T2
  end
  subgraph FL["③ 디스크 플러시"]
    F1["쓰기 → 페이지 캐시"]
    F2["fsync는 OS에 맡김<br/>log.flush.* 기본 = 사실상 안 함"]
    F1 --> F2
  end
```

---

## 1. 프로듀서 ACL — 4.x에서는 IDEMPOTENT_WRITE가 필요 없다

**한 줄 정의**: Kafka 4.x에서 멱등 프로듀서(기본값)는 **토픽 WRITE 권한만** 있으면 된다. 트랜잭션을 쓰면 그때 **TransactionalId** 권한이 추가된다.

**비유**: 건물(클러스터) 출입증이 따로 있던 시절이 있었어요(IDEMPOTENT_WRITE). 지금은 **사무실(토픽) 열쇠가 있으면 건물 출입은 당연히 된다**고 바뀌었어요. 다만 **공동 금고(트랜잭션)** 를 쓰려면 금고 번호(transactional.id) 권한이 따로 필요해요.

| 클라이언트 | 필요한 ACL (Kafka 4.x) | 왜 |
|---|---|---|
| 멱등 프로듀서 (기본, transactional.id 없음) | **Topic: WRITE** | 2.8부터 토픽 WRITE가 멱등 쓰기를 포함(KIP-679), 3.0에서 IDEMPOTENT_WRITE deprecated |
| 트랜잭션 프로듀서 | Topic: WRITE + **TransactionalId: WRITE**(+DESCRIBE) | initTransactions·AddPartitionsToTxn이 transactional.id 권한 검사 |
| 트랜잭션 + 오프셋 커밋 (consume-transform-produce) | 위 + **Group: READ** | sendOffsetsToTransaction(AddOffsetsToTxn·TxnOffsetCommit)이 그룹 권한 검사 |
| 컨슈머 | Topic: READ + Group: READ | 읽기 + 그룹 오프셋 커밋 |

```bash
# 트랜잭션 consume-transform-produce 앱에 필요한 ACL 예시
kafka-acls --bootstrap-server b:9092 --add --allow-principal User:app \
  --operation Write --topic out
kafka-acls --bootstrap-server b:9092 --add --allow-principal User:app \
  --operation Write --operation Describe --transactional-id tx-1
kafka-acls --bootstrap-server b:9092 --add --allow-principal User:app \
  --operation Read --group g1
```

!!! warning "시험 함정"
    옛 문제 은행·공식 문서의 옛 표에는 "멱등 프로듀서 = Cluster IDEMPOTENT_WRITE 필요"라고 나와요. 지금(3.0+)은 **토픽 WRITE면 충분**하고, `kafka-acls`로 IDEMPOTENT_WRITE를 주면 deprecated 경고가 나요. 보기에 "WRITE on topic"과 "WRITE + IDEMPOTENT_WRITE"가 같이 있으면 **최소 권한 = WRITE on topic** 을 고르세요.

!!! tip "실무 연결"
    MSK IAM 인증을 쓰면 ACL 대신 IAM 정책 액션(`kafka-cluster:WriteData`, `kafka-cluster:AlterTransactionalId` 등)으로 같은 구분을 해요. Debezium(소스 커넥터)은 Connect 워커의 프로듀서로 쓰기 때문에 워커 principal에 대상 토픽 WRITE가 필요하고, EOS 소스(KIP-618)를 켜면 TransactionalId 권한도 필요해요.

---

## 2. 트랜잭션 타임아웃 두 개 — 요청값 vs 상한

**한 줄 정의**: `transaction.timeout.ms`는 **프로듀서가** "내 트랜잭션은 이 시간 안에 끝낼게"라고 요청하는 값, `transaction.max.timeout.ms`는 **브로커가** 허용하는 그 값의 상한이다.

**비유**: 도서관 대출 기간. 학생(프로듀서)이 "60일 빌릴게요"라고 신청하는 것이 transaction.timeout.ms, 도서관 규정 "최대 15일까지만"이 transaction.max.timeout.ms. 규정보다 길게 신청하면 **대출 자체가 거절**돼요.

```mermaid
sequenceDiagram
  participant P as 프로듀서 (transaction.timeout.ms)
  participant TC as 트랜잭션 코디네이터 (브로커)
  P->>TC: InitProducerId(타임아웃 60초 요청)
  alt 요청값 > transaction.max.timeout.ms
    TC-->>P: InvalidTxnTimeoutException (시작 불가)
  else 허용
    TC-->>P: PID + epoch
    P->>TC: beginTransaction 후 send...
    Note over TC: 60초 안에 commit/abort가 안 오면<br/>트랜잭션 코디네이터가 스스로 abort
  end
```

| 설정 | 어디 | 뜻 | 기본값 |
|---|---|---|---|
| `transaction.timeout.ms` | 프로듀서 | 트랜잭션 하나가 열려 있을 수 있는 최대 시간. 넘으면 트랜잭션 코디네이터가 abort | **60000 (60초)** |
| `transaction.max.timeout.ms` | 브로커 | 프로듀서가 요청할 수 있는 transaction.timeout.ms의 상한 | **900000 (15분)** |
| `transactional.id.expiration.ms` | 브로커 | 쓰이지 않는 transactional.id를 잊기까지 | 604800000 (7일) |

!!! warning "시험 함정"
    - "트랜잭션이 너무 오래 열려 있어 abort됐다" → 프로듀서 쪽 **transaction.timeout.ms**를 늘린다(브로커 상한 안에서).
    - "프로듀서가 시작부터 InvalidTxnTimeoutException" → 요청값이 브로커 **transaction.max.timeout.ms**보다 크다.
    - 열린 트랜잭션은 **LSO를 붙잡아** read_committed 컨슈머를 멈추게 해요. 타임아웃을 무작정 길게 하면 지연이 커져요.

!!! tip "실무 연결"
    Flink Kafka sink(EOS)는 체크포인트 간격보다 긴 트랜잭션 타임아웃을 요구해서, 흔히 프로듀서 transaction.timeout.ms를 15분 가까이 올려요. 브로커 상한(15분)을 넘기면 시작부터 실패하니 MSK 설정에서 transaction.max.timeout.ms도 같이 확인해요.

**외우기**: "**max가 붙으면 브로커**, 60초 요청 · 15분 상한".

---

## 3. 플러시 — 카프카는 fsync를 OS와 복제에 맡긴다

**한 줄 정의**: 브로커는 쓰기를 **페이지 캐시에 올리고 바로 응답**한다. 디스크로 내리는(flush) 시점은 OS가 정하고, 내구성은 **복제(ISR)** 로 확보한다. `log.flush.*` 기본값은 사실상 "강제 flush 안 함"이다.

**비유**: 메모장(페이지 캐시)에 적고 "받았어요" 한 뒤, 일기장(디스크)에 옮겨 적는 건 비서(OS)가 틈날 때 해요. 대신 **같은 메모를 다른 두 사람(팔로워)도 적어 두니까** 한 사람이 메모장을 잃어도 괜찮아요.

| 설정 (브로커 / 토픽) | 뜻 | 기본값 |
|---|---|---|
| `log.flush.interval.messages` / `flush.messages` | 이 개수만큼 쌓이면 강제 fsync | **9223372036854775807 (Long.MAX = 사실상 안 함)** |
| `log.flush.interval.ms` / `flush.ms` | 메시지가 메모리에 머무는 최대 시간 후 강제 fsync | **미설정(null)** → `log.flush.scheduler.interval.ms`(Long.MAX)를 따름 = 사실상 안 함 |
| `log.flush.scheduler.interval.ms` | 플러시가 필요한지 검사하는 주기 | Long.MAX |

```
프로듀서 ──► 리더 브로커: 페이지 캐시에 append ──► (acks=all이면) ISR 팔로워도 자기 페이지 캐시에 복제 ──► 응답
                                  │
                                  └─ 디스크 기록은 OS가 나중에(dirty page write-back)
```

!!! warning "시험 함정"
    - **acks=all = "ISR 전원의 메모리(페이지 캐시)에 들어감"** 이지 "디스크에 fsync됨"이 아니에요.
    - 내구성을 높이고 싶을 때 정답은 대개 `log.flush.*`를 줄이는 게 아니라 **RF 3 + min.insync.replicas=2 + acks=all** 이에요. flush를 자주 하면 처리량이 크게 떨어져요.
    - 프로세스만 죽으면 페이지 캐시는 OS에 남아 있어 안전, **전원이 나가면** 디스크에 안 내려간 부분은 잃을 수 있어요 → 그래서 복제가 필요해요.

!!! tip "실무 연결"
    MSK도 기본값 그대로(강제 flush 없음)이고, AZ 3개에 복제본을 나눠 전원 장애를 견뎌요. Debezium CDC 토픽처럼 유실이 치명적인 곳은 flush가 아니라 RF·min.insync.replicas·acks=all로 지켜요.

**외우기**: "카프카는 **적는 건 빨리, 지키는 건 여럿이**" — flush는 OS, 내구성은 복제.

---

## 모의고사 4회 범위 지도

3회까지 덜 나온 영역 위주로 나와요(문제는 대화에서). 미리 떠올려 볼 키워드만 적어요.

| 영역 | 떠올려 볼 키워드 |
|---|---|
| Streams 상태 | RocksDB · changelog · standby replica · interactive queries · 펑추에이션 시간 종류 |
| 컨슈머 그룹 | static membership · KIP-848(`group.protocol=consumer`) |
| 트랜잭션·ACL | API 호출 순서 · 오늘 1번 표 |
| CLI | `kafka-console-consumer` 옵션 · `kafka-configs` · `kafka-consumer-groups --reset-offsets` |
| Connect | 분산 모드 생성 방법 · 워커 장애 시 재배치 · tasks.max의 의미 |
| Schema Registry | 지원 포맷 · 기본 호환성 |
| 그 밖 | 파티션 늘리기와 키 순서 · min.insync.replicas 장애 · ksqlDB 쿼리 종류 |

## 한눈에 요약

1. 4.x 멱등 프로듀서는 **토픽 WRITE만**; IDEMPOTENT_WRITE는 3.0부터 deprecated.
2. 트랜잭션이면 **TransactionalId WRITE** 추가, 오프셋까지 트랜잭션에 넣으면 **Group READ** 추가.
3. `transaction.timeout.ms`(프로듀서, 60초) ≤ `transaction.max.timeout.ms`(브로커, 15분). 넘으면 InvalidTxnTimeoutException.
4. `log.flush.interval.messages` = Long.MAX, `log.flush.interval.ms` = 미설정 → 강제 fsync 사실상 없음.
5. 내구성은 flush가 아니라 **복제(RF·min.insync.replicas·acks=all)**.

## 출처

- [Apache Kafka — Authorization and ACLs (Operations and Resources on Protocols 표)](https://kafka.apache.org/44/security/authorization-and-acls/)
- [KIP-679: Producer will enable the strongest delivery guarantee by default (IDEMPOTENT_WRITE → WRITE, 3.0 deprecated)](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/165221843/KIP-679+Producer+will+enable+the+strongest+delivery+guarantee+by+default)
- [Apache Kafka — Producer configs (transaction.timeout.ms)](https://kafka.apache.org/documentation/#producerconfigs_transaction.timeout.ms)
- [Apache Kafka — Broker configs (transaction.max.timeout.ms, log.flush.*)](https://kafka.apache.org/documentation/#brokerconfigs)

문제는 대화에서 풀어요.
