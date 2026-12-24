---
title: "4장 Kafka Consumers — 컨슈머 그룹·리밸런스·오프셋 커밋"
chapter: 4
days: [D6, D7]
updated: 2026-12-05
---

# 4장 컨슈머 개념 노트

## 개요

컨슈머는 `group.id`로 묶인 그룹 단위로 토픽을 나눠 읽는다. 그룹 안에서 파티션 하나는 컨슈머 하나만 소유하고, 멤버가 들어오거나 나가면 리밸런스로 소유권을 다시 나눈다(eager는 전원 정지, cooperative는 옮길 것만). 컨슈머가 살아 있는지는 하트비트(`session.timeout.ms`)와 처리 진행(`max.poll.interval.ms`) 두 갈래로 판정한다. "어디까지 읽었나"는 `__consumer_offsets`에 그룹별 오프셋 커밋으로 남기며, 커밋 시점이 중복·유실을 결정한다. Kafka 4.x에서는 브로커가 배정을 계산하는 새 프로토콜(KIP-848, `group.protocol=consumer`)이 들어왔지만 기본값은 아직 `classic`이다.

## 그림으로 보기

```mermaid
sequenceDiagram
  participant C as 컨슈머
  participant GC as 그룹 코디네이터
  participant B as 리더 브로커
  C->>GC: 그룹 참여 (subscribe)
  GC-->>C: 파티션 할당
  loop poll 루프
    C->>B: fetch (poll)
    B-->>C: 레코드 배치
    C->>C: 처리
    C->>GC: 오프셋 커밋 (__consumer_offsets)
  end
  Note over C,GC: heartbeat 끊김(session.timeout.ms) 또는<br/>poll 간격 초과(max.poll.interval.ms) → 리밸런스
```

## 목차

1. [컨슈머 그룹과 파티션 소유](#컨슈머-그룹과-파티션-소유)
2. [리밸런스: eager vs cooperative](#리밸런스-eager-vs-cooperative)
3. [할당 전략 (partition.assignment.strategy)](#할당-전략-partitionassignmentstrategy)
4. [생존 신호 타임아웃 3형제](#생존-신호-타임아웃-3형제)
5. [정적 멤버십 (static membership)](#정적-멤버십-static-membership)
6. [KIP-848 새 컨슈머 그룹 프로토콜](#kip-848-새-컨슈머-그룹-프로토콜)
7. [subscribe vs assign](#subscribe-vs-assign)
8. [poll 루프와 안전한 종료](#poll-루프와-안전한-종료)
9. [오프셋 커밋 기초](#오프셋-커밋-기초)
10. [자동 커밋](#자동-커밋)
11. [수동 커밋: commitSync vs commitAsync, 특정 오프셋](#수동-커밋-commitsync-vs-commitasync-특정-오프셋)
12. [auto.offset.reset](#autooffsetreset)
13. [리밸런스 리스너와 seek](#리밸런스-리스너와-seek)
14. [standalone 컨슈머](#standalone-컨슈머)
15. [역직렬화와 fetch 설정](#역직렬화와-fetch-설정)

## 컨슈머 그룹과 파티션 소유

**한 줄 정의** — 같은 `group.id`를 가진 컨슈머들이 토픽의 파티션을 나눠 갖고, 파티션 하나는 그룹 안에서 컨슈머 하나만 읽는다.

**비유** — 피자 조각 나눠 먹기. 한 테이블(그룹)에서 한 조각(파티션)은 한 사람만 먹는다. 다른 테이블은 같은 피자를 처음부터 통째로 따로 먹는다.

**동작 원리**
- 컨슈머 수 > 파티션 수이면 남는 컨슈머는 논다. 병렬도의 상한 = 파티션 수.
- 오프셋은 그룹별로 따로 저장 → 서로 다른 `group.id`는 서로 영향이 없다(LAG도 따로).
- 그룹을 관리하는 브로커 = 그룹 코디네이터(group coordinator).
- `kafka-consumer-groups.sh --describe`는 파티션별 CURRENT-OFFSET / LOG-END-OFFSET / LAG, `--members`는 멤버별 배정, `--state`는 그룹 상태(Stable, PreparingRebalance 등)와 코디네이터를 보여 준다.

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group g-sink --members
```

**시험 함정**
- "그룹 B의 컨슈머 1개는 몇 개 파티션을 읽나?" → 그룹 A와 무관하게 전부.
- 한 그룹에 파티션보다 많은 컨슈머를 붙여도 처리량은 늘지 않는다.

**실무 연결**
- Iceberg sink와 모니터링 앱이 같은 Debezium CDC 토픽을 서로 다른 `group.id`로 따로 읽는 구조가 바로 이것.

## 리밸런스: eager vs cooperative

**한 줄 정의** — 리밸런스는 그룹 멤버가 바뀔 때 파티션 소유권을 다시 나누는 과정이며, eager는 전원이 모든 파티션을 내려놓고 cooperative(incremental)는 옮길 파티션만 내려놓는다.

**비유** — eager = "음악 끄고 전원 의자에서 일어나 다시 앉기"(stop-the-world). cooperative = 자리를 바꿀 사람만 일어나고 나머지는 계속 앉아 먹는다.

**동작 원리**
- eager: 바뀌지 않는 컨슈머까지 **전원** `onPartitionsRevoked(전부)` → 재배정 → `onPartitionsAssigned`. 그동안 그룹 전체가 소비 정지.
- cooperative(KIP-429): 1라운드에서 옮겨갈 파티션을 가진 컨슈머만 그 파티션을 revoke, 나머지는 계속 읽는다. 2라운드에서 새 주인이 받는다.
- classic 프로토콜에서는 그룹의 컨슈머 리더가 배정을 계산하고, 새 프로토콜(KIP-848)에서는 브로커가 계산한다(항상 incremental).

**시험 함정**
- eager는 "바뀌는 컨슈머만" 멈추는 게 아니라 **전원** 정지. 4번째 컨슈머가 합류하면 기존 3 + 신규 1 = 4명 모두 멈춘다.
- 기본 설정은 eager로 동작한다(다음 절 참고).

**실무 연결**
- Connect sink 워커가 롤링 배포될 때마다 전체 sink가 잠깐 멈추는 현상의 원인이 eager 리밸런스.

**내가 헷갈렸던 점**
- 오해: eager 리밸런스에서 파티션을 얻거나 잃지 않는 컨슈머는 영향이 없다. → 정정: 그들도 모든 파티션을 revoke했다가 다시 받는다(전원 정지).

## 할당 전략 (partition.assignment.strategy)

**한 줄 정의** — classic 프로토콜에서 "파티션을 어떻게 나눠 줄지"를 정하는 assignor 목록 설정이다.

**비유** — 회의 언어 고르기. 그룹은 모든 참석자가 할 줄 아는 언어 중 하나로 회의한다(assignor 선택). 각자는 자기가 아는 언어 목록 전부가 공통으로 지원하는 방식으로만 행동한다(리밸런스 동작).

**동작 원리**
- 이름 = "파티션 할당 전략" 직역. 컨슈머 설정이다(프로듀서 `partitioner.class`와 다름: 보낼 때 vs 나눠 가질 때).
- Range: 토픽별로 구간을 잘라 앞쪽 컨슈머에 몰림. RoundRobin: 돌아가며. Sticky: 결과를 최대한 유지. 이 셋은 모두 **eager**.
- CooperativeSticky: 결과도 유지하고 과정도 점진적(cooperative).
- 그룹은 목록의 **모든 멤버가 지원하는** assignor 중 우선순위가 높은 것을 고른다.
- 한 컨슈머의 리밸런스 방식은 목록의 assignor 전부가 지원하는 방식 → 목록에 eager assignor가 하나라도 있으면 그 컨슈머는 eager.

| 설정 | 기본값 | 메모 |
|---|---|---|
| partition.assignment.strategy | [RangeAssignor, CooperativeStickyAssignor] | Range가 앞이라 실제로는 Range(eager)로 동작 |

**eager → cooperative 무중단 전환** — 기본 목록에서 `RangeAssignor`를 빼고 `CooperativeStickyAssignor`만 남겨 **롤링 재시작 1회**.
- 첫 컨슈머가 바뀌는 순간 공통 지원 assignor는 CooperativeSticky뿐 → 그때부터 배정은 CooperativeSticky.
- Range가 남은 컨슈머는 여전히 eager로 행동, 마지막 컨슈머까지 바뀌면 아무도 멈추지 않는다. 중간 상태가 깨지지 않으니 무중단.

**시험 함정**
- StickyAssignor ≠ CooperativeStickyAssignor. Sticky는 결과만 유지하는 eager(전원 revoke).
- `[CooperativeSticky, RoundRobin]` 컨슈머 → eager로 동작.
- 기본 목록에 둘 다 들어 있는 이유 = 롤링 한 번으로 안전하게 전환하기 위해.

**실무 연결**
- MSK 위 자체 컨슈머 앱은 `partition.assignment.strategy=CooperativeStickyAssignor`로 바꾸고 롤링 배포 1회면 된다.

**내가 헷갈렸던 점**
- 오해: StickyAssignor면 1명만 멈춘다 / 리밸런스 중 계속 읽는 건 StickyAssignor. → 정정: Sticky는 eager(기존 전원 정지), 계속 읽는 건 CooperativeStickyAssignor.
- 오해: 무중단 전환 = Range 제거(또는 `group.protocol=consumer`)만 하면 된다. → 정정: 핵심은 **롤링 재시작** — 공통 지원 assignor 선택 덕분에 한 번씩 재시작해도 그룹이 깨지지 않는다.
- 오해: assignor를 고르는 설정 이름이 `group.protocol` / `group.assignor` / `assignor.classes`. → 정정: `partition.assignment.strategy`. `group.protocol`은 규칙서 종류(classic/consumer), strategy는 나눠 주는 방법. 둘 다 컨슈머 설정.

## 생존 신호 타임아웃 3형제

**한 줄 정의** — 컨슈머는 "살아 있나"(하트비트, `session.timeout.ms`)와 "일하고 있나"(poll 간격, `max.poll.interval.ms`) 두 가지로 따로 판정된다.

**비유** — 환자 비유. 맥박(하트비트, 백그라운드 스레드)이 45초 동안 안 잡히면 사망 판정 = `session.timeout.ms`. 맥박은 뛰는데 5분 동안 말(poll)이 없으면 "살아 있지만 일 안 함" = `max.poll.interval.ms`. (알바생 출근 체크 비유도 같은 구조.)

**동작 원리**
- 하트비트는 백그라운드 스레드가 그룹 코디네이터에 보낸다. `heartbeat.interval.ms`는 보통 session의 1/3 이하.
- `max.poll.interval.ms`는 poll 주기가 아니라 poll 사이 **최대 허용** 간격. 넘으면 컨슈머가 스스로 LeaveGroup → 리밸런스.
- 초과 후 `commitSync()` → `CommitFailedException`(이미 파티션이 다른 컨슈머에게 감) → 같은 레코드 중복 처리 가능.

| 설정 | 기본값 | 메모 |
|---|---|---|
| heartbeat.interval.ms | 3000 (3초) | 연락 간격 |
| session.timeout.ms | 45000 (45초) | 연락 끊김 판정. KIP-848이면 브로커 설정이 대신 |
| max.poll.interval.ms | 300000 (5분) | 일 안 함 판정 |
| max.poll.records | 500 | poll 한 번에 받는 최대 레코드 수 |

암기: **3·45·300** (0.5초는 `fetch.max.wait.ms` — 버스). "맥스 폴" 형제 = `max.poll.records` / `max.poll.interval.ms`.

```java
props.put("max.poll.interval.ms", "10000"); // 실험용 10초
for (var r : consumer.poll(Duration.ofMillis(100))) Thread.sleep(15000);
consumer.commitSync(); // → CommitFailedException
```

**시험 함정**
- "하트비트는 정상인데 처리 느림" → 항상 `max.poll.interval.ms`. 해결: 값 늘리기 또는 `max.poll.records` 줄이기(또는 처리 단축).
- 하트비트 정상 ≠ 그룹 유지.
- KRaft 브로커 생존(`broker.heartbeat.interval.ms` 2초 / `broker.session.timeout.ms` 9초)과 이름을 섞지 말 것 — 누가 누구를 감시하나로 구분.

**실무 연결**
- Iceberg sink처럼 배치 쓰기가 느린 컨슈머가 주기적으로 그룹에서 튕기면 `max.poll.records`부터 줄인다.

**내가 헷갈렸던 점**
- 오해: 처리 지연으로 쫓겨난 원인이 `session.timeout.ms`. → 정정: 하트비트는 별도 스레드라 정상, 원인은 `max.poll.interval.ms`.
- 오해: `max.poll.interval.ms` = "폴링하는 시간 간격", 기본 45초 / 이름을 `max.interval.ms`, `max.session.timeout`으로. → 정정: poll 사이 **최대 허용** 간격, 기본 5분(45초는 session).
- 오해: `heartbeat.interval.ms` 기본 0.5초 / 이름 `heartbeats.ms`. → 정정: 3000ms, `heartbeat`(단수) + `interval`.
- 오해: `max.poll.records`를 `poll.max.record`로. → 정정: max.poll. 로 시작, records 복수.

## 정적 멤버십 (static membership)

**한 줄 정의** — `group.instance.id`로 고정 ID를 준 컨슈머는 재시작해도 `session.timeout.ms` 안에 같은 ID로 돌아오면 리밸런스 없이 같은 파티션을 되찾는다(KIP-345).

**비유** — 고정 사원증. 잠깐 자리를 비워도 사원증이 같으면 자리를 맡아 둔다. `group.protocol`은 규칙서, `group.instance.id`는 내 이름표.

**동작 원리**
- 정적 멤버는 종료 시 LeaveGroup을 보내지 않는다 → 코디네이터는 session timeout까지 기다려 준다.
- 조건: **같은 `group.instance.id`로 + `session.timeout.ms` 안에** 재합류.
- 단점: 진짜 죽으면 session timeout 동안 그 파티션이 멈춘다. 90초 걸려 돌아오면 45초 시점에 리밸런스.

| 설정 | 기본값 | 메모 |
|---|---|---|
| group.instance.id | null | 설정하면 정적 멤버 |

```bash
kafka-console-consumer.sh ... --group g-static --consumer-property group.instance.id=pod-0
```

**시험 함정**
- 정적 멤버를 즉시 내보내려면 AdminClient `removeMembersFromConsumerGroup`(5장).

**실무 연결**
- K8s StatefulSet 파드 이름(`pod-0`, `pod-1`)을 `group.instance.id`로 쓰면 롤링 배포 때 리밸런스가 사라진다.

**내가 헷갈렸던 점**
- 오해: `group.instance.id`만 주면 재시작에 리밸런스가 없다. → 정정: 조건 "`session.timeout.ms` 안에 같은 ID로 복귀"가 빠지면 안 된다.
- 오해: 정적 멤버십 설정 = `group.protocol=consumer`. → 정정: `group.instance.id`.

## KIP-848 새 컨슈머 그룹 프로토콜

**한 줄 정의** — `group.protocol=consumer`로 켜는 새 프로토콜로, 브로커(코디네이터)가 배정을 계산하고 항상 incremental이며 세션·하트비트 설정이 브로커로 옮겨 간다.

**비유** — 세션 타임아웃이 "브로커로 이사". 이름은 `group.` + `consumer.` + 원래 이름.

**동작 원리**
- `group.protocol` = 그룹↔브로커 대화 규칙 버전 선택. classic = JoinGroup/SyncGroup/Heartbeat, 컨슈머 리더가 배정. consumer = ConsumerGroupHeartbeat, 브로커가 배정.
- 이 모드에서 컨슈머의 `session.timeout.ms`, `heartbeat.interval.ms`는 **지원되지 않음**(공식 문서 표현. 에러인지 무시인지는 문서에 없음) → 브로커 설정이 결정.
- 배정: 컨슈머 `group.remote.assignor`(기본 null → 브로커 `group.consumer.assignors`의 첫 번째).
- 조건: 브로커·클라이언트 4.0+. 대체로 더 낫다(전원 정지 없음).

| 설정 | 위치 | 기본값 | 메모 |
|---|---|---|---|
| group.protocol | 컨슈머 | classic | 새 프로토콜은 `consumer` |
| group.remote.assignor | 컨슈머 | null | null이면 브로커 assignors 첫 번째 |
| group.consumer.session.timeout.ms | 브로커 | 45초 | 사망 판정은 옛·새 모두 45초 |
| group.consumer.heartbeat.interval.ms | 브로커 | 5초 | 새 방식은 하트비트만 5초 |

**시험 함정**
- `group.protocol=consumer`에서 클라이언트가 `session.timeout.ms=30000`을 줘도 결정권은 브로커 `group.consumer.session.timeout.ms`.
- 시험은 KIP 번호보다 동작 설명형으로 묻는다.

**실무 연결**
- MSK를 4.x로 올린 뒤에도 클라이언트가 `classic`이면 기존 동작 그대로 — 바꾸려면 컨슈머 쪽 `group.protocol`도 바꿔야 한다.

**내가 헷갈렸던 점**
- 오해: `group.consumer.session.timeout.ms` 기본 5분. → 정정: 45초(5분은 `max.poll.interval.ms`).
- 오해: 이름을 `session.timeout.ms` / `group.session.timeout.ms` / `broker.session.timeout.ms`로. → 정정: `group.consumer.session.timeout.ms`. `broker.session.timeout.ms`는 KRaft 브로커→컨트롤러 9초.
- 질문: 이 설정들은 컨슈머에서 주나? → `group.protocol`·`group.remote.assignor`는 컨슈머, `group.consumer.*`는 브로커.

## subscribe vs assign

**한 줄 정의** — `subscribe()`는 그룹 관리·리밸런스를 받는 구독이고, `assign()`은 파티션을 직접 지정해 리밸런스 없이 읽는 방식이며, 한 인스턴스에서 섞으면 `IllegalStateException`이다.

**비유** — 책장 vs 쪽. `assign` = 책장에 책을 꽂기(파티션 배정, 오프셋 없음). `seek` = 그 책의 몇 쪽을 펴기.

**동작 원리**
- 필수 설정: `bootstrap.servers`, `key.deserializer`, `value.deserializer`, 그룹을 쓰면 `group.id`.
- `subscribe(List)` / `subscribe(Pattern)`(정규식, 새로 생긴 토픽 자동 포함) → 그룹 관리 O.
- `assign(Collection<TopicPartition>)` → 그룹 조정·리밸런스 없음.
- 바꾸려면 `unsubscribe()` 먼저. 메시지: "Subscription to topics, partitions and pattern are mutually exclusive".

**시험 함정**
- `subscribe()` 후 `assign()` → `IllegalStateException`.
- assign 컨슈머는 같은 `group.id`의 다른 멤버가 죽어도 **아무 영향 없음**(group.id는 커밋 저장용일 뿐).

**실무 연결**
- 특정 파티션만 재처리하는 일회성 도구는 `assign` + `seek` 조합이 편하다.

**내가 헷갈렸던 점**
- 오해: subscribe+assign 혼용 결과 모름 / assign 컨슈머도 같은 그룹 멤버 다운에 영향을 받는다(예외). → 정정: 혼용은 `IllegalStateException`, assign 컨슈머는 리밸런스와 무관.
- 오해: 특정 오프셋에서 읽으려면 `assign(new Partition("orders",2))`. → 정정: assign은 파티션만 정함, 위치 이동은 `seek(TopicPartition, long)`.

## poll 루프와 안전한 종료

**한 줄 정의** — 컨슈머는 `poll()`을 반복 호출하는 루프로 동작하고, 다른 스레드에서 멈출 때는 `wakeup()` → `WakeupException` → `finally close()` 순서를 쓴다.

**비유** — 손님(컨슈머)이 계속 "다음 거 주세요"(poll)를 외치는 구조. 끝낼 때는 다른 사람이 어깨를 톡 친다(wakeup).

**동작 원리**
- `poll()`이 fetch, (classic에서) 리밸런스 참여, 자동 커밋, 리스너 콜백을 모두 처리한다.
- KafkaConsumer는 **스레드 안전하지 않음** → 스레드 하나당 컨슈머 하나. 다른 스레드에서 호출해도 안전한 유일한 메서드 = `wakeup()`.
- poll 중이 아닐 때 `wakeup()`을 부르면 **다음** `poll()`에서 `WakeupException`.
- `close()` = (자동 커밋 시) 마지막 커밋 + LeaveGroup → 빠른 리밸런스.

```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
  consumer.wakeup();
  try { mainThread.join(); } catch (InterruptedException e) {}
}));
try {
  consumer.subscribe(List.of("d6-orders"));
  while (true) { var recs = consumer.poll(Duration.ofMillis(100)); /* 처리 */ }
} catch (WakeupException e) {
  // 정상 종료 신호
} finally {
  consumer.close();
}
```

**시험 함정**
- 철자: `WakeupException`(Wakeup 한 단어).
- `close()` 없이 죽으면 코디네이터는 session timeout까지 기다린다.

**실무 연결**
- K8s 파드 종료(SIGTERM)의 shutdown hook에서 `wakeup()`을 불러야 커밋·LeaveGroup이 제대로 나간다.

**내가 헷갈렸던 점**
- 오해: 종료 방법 모름 → 이후 `WakeUp / ? / close`로 예외 이름 누락. → 정정: `wakeup()` → `WakeupException` → `finally close()` 세 요소.

## 오프셋 커밋 기초

**한 줄 정의** — 커밋은 그룹이 파티션별로 "다음에 읽을 오프셋"(마지막 처리 + 1)을 내부 토픽 `__consumer_offsets`에 저장하는 것이다.

**비유** — 책갈피. 리밸런스·재시작 후 새 주인은 책갈피부터 읽는다.

**동작 원리**
- 0~9를 처리했다면 커밋 값은 **10**.
- 커밋 < 실제 처리 → 중복(at-least-once). 커밋 > 실제 처리 → 유실(at-most-once).
- 쓰기 후 커밋 전 크래시 = 중복 / 커밋 후 쓰기 전 크래시 = 유실.
- LAG = LOG-END-OFFSET − CURRENT-OFFSET. 커밋은 그룹 것, LEO는 파티션 끝.

| 설정 | 기본값 | 메모 |
|---|---|---|
| offsets.topic.replication.factor (브로커) | 3 | `__consumer_offsets` 복제 계수 |

**시험 함정**
- 커밋 값 = 마지막 처리 오프셋 **+1**.
- poll → commit → process 순서로 크래시 = at-most-once(유실).

**실무 연결**
- Iceberg sink 재시작 때 일부 레코드가 두 번 들어오는 이유 = 커밋 전에 쓴 분량. 완전히 막으려면 멱등 sink 또는 오프셋을 같은 트랜잭션에 저장.

**내가 헷갈렸던 점**
- 질문: 책갈피 100 = LEO인가? → 아니다. 커밋은 그룹의 위치, LEO는 파티션 끝, 차이가 LAG.
- 오해: poll→commit→process 크래시는 "아무 시멘틱 아님". → 정정: at-most-once(0~1번, 유실). 처리 후 커밋하면 at-least-once.

## 자동 커밋

**한 줄 정의** — `enable.auto.commit=true`면 `poll()` 안에서 `auto.commit.interval.ms`마다 "직전 poll이 돌려준 것"까지 자동으로 커밋한다.

**비유** — "책갈피는 5초, 버스는 반 초" (auto.commit.interval.ms 5000 / fetch.max.wait.ms 500).

**동작 원리**
- poll을 부르는 건 내 루프 코드다. 그 poll 안에서 5초가 지났으면 직전 poll 반환분(마지막 + 1)을 커밋.
- 마지막 자동 커밋 이후 처리분은 크래시 시 다시 읽힌다 → 중복(at-least-once), 유실은 없음.
- 정상 종료(`close()`)는 마지막 커밋을 해 주므로 중복이 거의 없다. `kill -9`는 중복.
- 레코드를 다른 스레드로 넘기고 바로 다시 poll하면, 워커가 처리하기 전에 커밋될 수 있다 → 워커 크래시 시 **유실**.

| 설정 | 기본값 | 메모 |
|---|---|---|
| enable.auto.commit | true | on/off 스위치 (enable.로 시작) |
| auto.commit.interval.ms | 5000 (5초) | 스위치가 켜졌을 때의 커밋 주기 |

**시험 함정**
- 자동 커밋 + 동기 처리 = 중복 위험. 자동 커밋 + 비동기 워커 = 유실 위험.

**실무 연결**
- 일부러 at-most-once를 쓰는 곳: 중복이 유실보다 나쁜 푸시·SMS, 금방 상하는 위치·시세 데이터.

**내가 헷갈렸던 점**
- 이해 어려움: 자동 커밋 타이밍(누가 poll을 부르나, 첫 poll은 커밋할 게 없음, 다른 스레드로 넘기면 왜 유실인가) → A/B 타임라인으로 정리: 커밋은 "받은 것" 기준이지 "처리한 것" 기준이 아니다.
- 오해: `auto.commit.interval.ms` 기본 1분 / 500ms, 의미를 "자동 커밋 옵션". → 정정: 5000ms, 의미는 **주기**(옵션은 `enable.auto.commit`).

## 수동 커밋: commitSync vs commitAsync, 특정 오프셋

**한 줄 정의** — `commitSync()`는 성공할 때까지 재시도하며 블록하고, `commitAsync()`는 기다리지 않고 실패해도 재시도하지 않는다.

**비유** — 루프 중엔 영수증만 받고(async) 넘어가도 다음 영수증이 덮어 준다. 문 닫기 직전엔 다음 영수증이 없으니 확실히 도장 받기(sync).

**동작 원리**
- commitAsync가 재시도하지 않는 이유: 옛 커밋(2000)의 재시도가 새 커밋(3000) 뒤에 도착하면 책갈피가 뒤로 간다 → 중복.
- 재시도하고 싶으면 콜백에서 **단조 증가 시퀀스 번호**를 비교해 최신일 때만.
- 정석: 루프 안 `commitAsync` + 종료 시 `commitSync` 후 `close()`.
- 배치 중간 커밋: `commitSync/commitAsync(Map<TopicPartition, OffsetAndMetadata>)`에 `new OffsetAndMetadata(r.offset() + 1)`.

```java
props.put("enable.auto.commit", "false");
try {
  while (running) {
    var recs = consumer.poll(Duration.ofMillis(100));
    for (var r : recs) save(r);
    consumer.commitAsync((offsets, ex) -> { if (ex != null) log.warn("commit failed", ex); });
  }
} finally {
  try { consumer.commitSync(); } finally { consumer.close(); }
}
```

**시험 함정**
- commitSync는 재시도 불가 오류 전까지 재시도, commitAsync는 재시도 X.
- 이 패턴도 커밋 전 크래시 중복은 줄일 뿐 없애지 못한다.

**실무 연결**
- 정확히 한 번이 필요하면 오프셋을 sink 저장소와 같은 트랜잭션에 저장하거나(→ 리스너 seek) Kafka 트랜잭션(`sendOffsetsToTransaction`, 08장)을 쓴다.

**내가 헷갈렸던 점**
- 오해: 루프 async + 종료 sync 이유 = "처리 후 커밋해야 누락 없음 / 종료 땐 무조건 완료". → 정정: 핵심은 async = **블록 없음 + 실패해도 다음 커밋이 덮음**, 종료 직전엔 덮어 줄 다음 커밋이 없으니 sync로 확실히.

## auto.offset.reset

**한 줄 정의** — 커밋된 오프셋이 **없거나 범위 밖**(리텐션으로 삭제됨)일 때만 어디서 시작할지 정하는 설정이다.

**비유** — 책갈피가 없거나 그 쪽이 찢겨 나갔을 때만 펴는 규칙.

**동작 원리**
- `latest`(기본): 끝(새 메시지)부터. `earliest`: 남아 있는 처음부터. `none`: 예외(`NoOffsetForPartitionException`). 4.0+ `by_duration:<ISO8601>`(예: `by_duration:PT1H` = 지금−1시간).
- 커밋이 있으면 무시된다. CLI `--from-beginning`(= earliest로 바꿔 줌)도 커밋 있는 그룹엔 효과 없음.
- 범위 밖 예: 커밋 500, log start 800, LEO 1200 → latest면 1200(800~1199 건너뜀 = 조용한 유실), earliest면 800, none이면 예외.

| 설정 | 기본값 | 메모 |
|---|---|---|
| auto.offset.reset | latest | earliest / none / by_duration:PT1H(4.0+) |

**시험 함정**
- 새 그룹 + 기본값 → 옛 메시지 100만 건은 안 읽고 새 메시지만.
- 커밋 있는 그룹에서 earliest로 바꿔도 처음부터 안 읽는다.
- 범위 밖 + latest = 끝으로 점프(예외 아님). 조용한 유실 대신 실패를 원하면 `none`.

**실무 연결**
- auto.offset.reset은 sink 컨슈머 얘기다. Debezium 소스는 binlog가 사라지면 에러가 나고 `snapshot.mode`로 다룬다.

**내가 헷갈렸던 점**
- 오해: 커밋 500이 리텐션으로 삭제됨 + latest → 예외. → 정정: 로그 끝(LEO)으로 점프. 예외는 `none`일 때.
- 정리: 의미는 "오프셋이 없거나 손상됐을 때"로 답했음 → "범위 밖"도 포함.

## 리밸런스 리스너와 seek

**한 줄 정의** — `ConsumerRebalanceListener`는 파티션을 뺏기기 직전(`onPartitionsRevoked`), 받은 직후(`onPartitionsAssigned`), 이미 잃은 뒤(`onPartitionsLost`)에 코드를 끼워 넣는 콜백이고, `seek(TopicPartition, long)`은 읽을 위치를 옮긴다.

**비유** — 이사. Revoked = 열쇠를 건네며 정리(커밋 OK). Lost = 자물쇠가 이미 바뀜(커밋 불가). seek = 어느 책·몇 권(TopicPartition) + 몇 쪽(long).

**동작 원리**
- 이름 공식: **on + Partitions + Revoked/Assigned/Lost** (Partitions 복수).
- Revoked: 정상 리밸런스 반납 → 처리한 데까지 `commitSync(current)`.
- Assigned: 외부 저장소(DB)에 둔 오프셋으로 `seek`. 오프셋을 DB와 한 트랜잭션에 저장하면 정확히 한 번에 가깝다.
- Lost: 세션 타임아웃·쫓겨남 → 이미 남의 것, 커밋 금지·정리만.
- 콜백은 `poll()` 안에서, poll을 부른 스레드에서 실행.
- 리스너 생략 시 `NoOpConsumerRebalanceListener`. `onPartitionsLost`는 default로 `onPartitionsRevoked`를 호출.
- 위치 이동: `seek(tp, offset)`, `seekToBeginning(Collection<TopicPartition>)`, `seekToEnd(Collection<TopicPartition>)`.

```java
consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
  public void onPartitionsRevoked(Collection<TopicPartition> parts) { consumer.commitSync(current); }
  public void onPartitionsAssigned(Collection<TopicPartition> parts) {
    for (var tp : parts) consumer.seek(tp, db.loadOffset(tp));
  }
  public void onPartitionsLost(Collection<TopicPartition> parts) { current.keySet().removeAll(parts); }
});
consumer.seek(new TopicPartition("orders", 0), 42L);
```

**시험 함정**
- 세션 타임아웃으로 뺏김 → `onPartitionsLost`, 커밋하지 않는다.
- seek 인자는 **2개**: `TopicPartition` 봉투 + `long` 오프셋. `seek("orders", 2, 1000)`은 틀림.

**실무 연결**
- Iceberg처럼 sink 쪽에 커밋 상태를 따로 두는 경우, Assigned에서 그 상태로 seek하는 것이 같은 패턴이다.

**내가 헷갈렸던 점**
- 오해: 메서드 이름 `onProcessesRevoke`. → 정정: `onPartitionsRevoked`.
- 오해: 세션 타임아웃으로 뺏겨도 Revoked에서 커밋. → 정정: Lost, 커밋 금지.
- 오해: seek 인자를 모름 → `seek(orders, 2, 1000)`처럼 3개로 씀(여러 번 반복). → 정정: `seek(new TopicPartition("orders", 2), 1000L)`.
- 질문: 리스너를 안 주면? → NoOp 리스너, Lost는 default로 Revoked 호출, 자동 커밋은 리밸런스 전에 동기 커밋.
- (D21 저녁 복습) 리밸런스 전 커밋 위치를 `onPartitionsLost`로 고름 + 문제 이해 못함 → 이사 비유: **Revoked**=나가기 전 검침 기록(여기서 커밋), **Lost**=이미 쫓겨남(커밋 금지), **Assigned**=새 집에서 시작 위치(`seek`).

## standalone 컨슈머

**한 줄 정의** — `assign()`으로 파티션을 직접 고른 컨슈머로, 그룹 조정·리밸런스가 없다.

**비유** — 피자 테이블에 앉지 않고 조각을 직접 집어 가는 사람.

**동작 원리**
- 그룹 조정 없음 → 토픽에 파티션이 늘어도 모른다(직접 다시 assign).
- `group.id`가 있으면 오프셋 커밋은 가능(저장용).
- 다른 컨슈머가 죽어도 넘겨받지 않는다.

**시험 함정**
- "assign 컨슈머는 파티션 추가를 자동 감지한다" → 거짓.

**실무 연결**
- 특정 파티션의 특정 구간만 덤프하는 디버깅 도구에 적합.

## 역직렬화와 fetch 설정

**한 줄 정의** — 디시리얼라이저는 프로듀서 시리얼라이저와 짝을 맞추고, fetch 설정은 브로커가 Fetch 응답을 언제·얼마나 크게 보낼지 정한다.

**비유** — fetch = 버스 출발 규칙: "1명(1바이트) 타면 출발, 아무리 안 차도 0.5초 뒤 출발" — 먼저 오는 쪽. 크기는 트럭(요청 전체 `fetch.max.bytes` 50MB) vs 상자(파티션 하나 `max.partition.fetch.bytes` 1MB).

**동작 원리**
- 디시리얼라이저: `key.deserializer` / `value.deserializer`. Avro는 `KafkaAvroDeserializer` + Schema Registry.
- `fetch.min.bytes`만큼 모이면 응답, 못 모여도 `fetch.max.wait.ms` 지나면 응답 = 프로듀서 `batch.size` + `linger.ms`의 거울.
- 예: `fetch.min.bytes=1048576`, `fetch.max.wait.ms=2000`, 1초에 1건 → 약 2초마다 몰려서 나옴.
- 크기 설정은 **절대 상한이 아님**: 첫 레코드 배치가 더 크면 진행을 위해 그대로 돌려준다. 진짜 상한은 브로커 `message.max.bytes` / 토픽 `max.message.bytes`.

| 설정 | 기본값 | 메모 |
|---|---|---|
| fetch.min.bytes | 1 | 이만큼 모이면 응답 |
| fetch.max.wait.ms | 500 | 못 모여도 이 시간 지나면 응답 |
| max.partition.fetch.bytes | 1048576 (1MB) | 파티션당. 절대 상한 아님 |
| fetch.max.bytes | 52428800 (50MB) | 요청 전체. 절대 상한 아님 |
| isolation.level | read_uncommitted | read_committed는 LSO까지 |
| client.rack | "" | 같은 AZ 팔로워 읽기용 위치 |

암기: "바이트는 min, 시간은 max(wait)". "per partition이면 이름에도 partition". 1MB 3형제 = `max.request.size`(프로듀서) / `message.max.bytes`(브로커) / `max.partition.fetch.bytes`(컨슈머) — 키울 땐 같이.

**시험 함정**
- `max.partition.fetch.bytes=1MB`인데 다음 배치가 2MB → 그래도 2MB 배치를 돌려준다.
- `fetch.max.wait.ms`(브로커가 0.5초 기다림) ≠ `max.poll.interval.ms`(컨슈머가 5분 안에 poll).

**실무 연결**
- 크로스 AZ 비용을 줄이려면 `client.rack` + 브로커 `broker.rack` + `RackAwareReplicaSelector`(06장). assignor와는 무관.
- 대용량 CDC 레코드를 키우면 프로듀서·브로커·컨슈머 1MB 3형제를 함께 조정.

**내가 헷갈렸던 점**
- 오해: fetch 대기 두 설정 = `fetch.max.bytes`, `fetch.max.interval.ms` (3회 반복). → 정정: `fetch.min.bytes=1` + `fetch.max.wait.ms=500`.
- 오해: `fetch.max.wait.ms` = "다음 fetch까지 최대 시간, 5분". → 정정: `fetch.min.bytes` 미달 시 **브로커**가 기다리는 시간, 500ms.
- 오해: `max.partition.fetch.bytes`를 `max.fetch.bytes` / `max.fetch.partition.bytes`, 4MB로. → 정정: max.**partition**.fetch.bytes, 1MB. `fetch.max.bytes`는 50MB.
- 질문: "1MB·50MB가 절대 상한이 아니다"의 뜻 → 첫 배치가 더 크면 막히지 않도록 그대로 준다.

## 복습에서 새로 헷갈린 점 (D31 아침)

- **자동 커밋 + 스레드 풀(poll 결과를 넘기고 바로 다시 poll)을 '중복만'으로 고름** → 다음 `poll()`이 "받은 것까지" 커밋하므로 처리 중인 레코드까지 커밋 → **유실** 가능. 처리를 poll 루프 안에서 끝내면 커밋되는 건 항상 처리 끝난 묶음이라 크래시 시 **중복**만(질문: 두 번째 poll 처리 중 죽으면? → 그 묶음은 아직 미커밋이라 다시 읽음).
- **`auto.offset.reset=none`을 latest로 고름** → 커밋 오프셋이 없으면 `NoOffsetForPartitionException`("알아서 하지 마").
- **이미 재할당된 뒤(세션 타임아웃)를 `onPartitionsRevoked`·커밋으로 고름** → `onPartitionsLost`, 커밋 금지(새 주인 진도를 덮음). Revoked는 정상 반납이라 커밋 OK.

## 관련 노트

- [01-kafka-basics.md](01-kafka-basics.md) — 파티션·오프셋 기본
- [02-broker-topic-kraft.md](02-broker-topic-kraft.md) — 브로커·토픽 설정 이름 규칙
- [03-producer.md](03-producer.md) — 시리얼라이저, batch.size/linger.ms(fetch의 거울)
- [05-admin-client.md](05-admin-client.md) — 그룹 조회·오프셋 수정 API
- [06-internals.md](06-internals.md) — HW/LSO, rack-aware 팔로워 읽기
- [07-reliability.md](07-reliability.md) — at-least-once 컨슈머 패턴
- [08-exactly-once.md](08-exactly-once.md) — sendOffsetsToTransaction, read_committed
- [09-connect.md](09-connect.md) — sink 커넥터 그룹 `connect-<name>`, 오프셋 리셋
- [11-security.md](11-security.md) — 컨슈머 ACL(Topic READ + Group READ)

## 출처

- Apache Kafka 4.0 Consumer Configs: https://kafka.apache.org/40/configuration/consumer-configs/
- Apache Kafka 4.1 Consumer Configs: https://kafka.apache.org/41/configuration/consumer-configs/
- Apache Kafka 4.4 Consumer Configs: https://kafka.apache.org/44/configuration/consumer-configs/
- KafkaConsumer Javadoc (4.0): https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html
- KIP-345 (static membership): https://cwiki.apache.org/confluence/display/KAFKA/KIP-345%3A+Introduce+static+membership+protocol+to+reduce+consumer+rebalances
- KIP-429 (incremental cooperative rebalancing): https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol
- KIP-848: https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol
- Confluent, manage consumer groups: https://docs.confluent.io/kafka/operations-tools/manage-consumer-groups.html

## 복습에서 새로 헷갈린 점 (D32 아침)

- **처리가 느려 그룹에서 쫓겨날 때 `session.timeout.ms`를 늘리면 된다고 고름** → 하트비트는 백그라운드 스레드가 보내서 처리 중에도 살아 있음. 걸리는 타이머는 poll 사이 간격 **`max.poll.interval.ms`(5분)** → `max.poll.records`(500)를 줄이거나 interval을 늘린다. 요령: "죽었나? = session, 멍때리나? = poll".

## 내가 헷갈렸던 점 (모의고사·복습)

- (D33 저녁 모의 Q11) stop-the-world GC 60초 → 하트비트 스레드도 멈춤 → session.timeout.ms(45s)가 먼저 만료. max.poll.interval.ms는 '처리만 느리고 하트비트는 정상'일 때.
- (D38 저녁 모의 Q21) at-least-once '유실 방지'는 처리 후 커밋만으로 충분. onPartitionsRevoked commitSync는 중복 줄이기용(사용자 지적으로 정정). auto.offset.reset=latest는 커밋 없을 때 쌓인 걸 건너뛰는 유실 쪽.
- (D38 저녁 모의 Q12) 최대 lag 지표 = records-lag-max(짝 records-lead-min).
