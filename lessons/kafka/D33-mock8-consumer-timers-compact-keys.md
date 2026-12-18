# D33 · 모의고사 8회 — 컨슈머 타이머와 압축 토픽의 키 규칙

!!! abstract "오늘 목표"
    1. 컨슈머가 그룹에서 쫓겨나는 **두 갈래 길**(하트비트 끊김 / poll 간격 초과)을 그림 하나로 가를 수 있다.
    2. 새 그룹 프로토콜(`group.protocol=consumer`)에서 타이머 설정이 **브로커로 옮겨 간** 것을 말할 수 있다.
    3. 압축 토픽에서 **키 없음(null 키) = 거부**, **값 없음(null 값) = 톰스톤**을 바로 가를 수 있다.

**지난 진도와의 연결**: 어제(D32) 모의고사 7회는 18/20이었고, 틀린 2문제가 `max.poll.interval.ms` vs `session.timeout.ms`, 압축 토픽에 null 키 보내기였어요. 밀린 복습이 많아서 오늘 자료는 이 두 개념만 짧게 정리해요. 8분이면 읽어요.

## 큰 그림 — 오늘의 두 갈래

```mermaid
flowchart LR
  subgraph A["① 컨슈머가 쫓겨나는 길"]
    H["하트비트 스레드<br/>(백그라운드)"] -->|"45초 조용"| S["session.timeout.ms<br/>= 죽었나?"]
    P["poll() 루프<br/>(내 코드)"] -->|"5분 poll 없음"| M["max.poll.interval.ms<br/>= 멍때리나?"]
    S --> R["리밸런스"]
    M --> R
  end
  subgraph B["② 압축 토픽에 쓰기"]
    K1["key=u1, value=..."] --> OK["저장 ✅<br/>키별 최신만 남음"]
    K2["key=u1, value=null"] --> T["톰스톤 ✅<br/>나중에 키 삭제"]
    K3["key=null"] --> X["브로커 거부 ❌<br/>InvalidRecordException"]
  end
```

---

## 1. 컨슈머 타이머 — "죽었나?" vs "멍때리나?"

**한 줄 정의**: 그룹 코디네이터는 컨슈머를 두 가지로 따로 판정해요. **하트비트가 끊기면** `session.timeout.ms`, **`poll()`을 너무 오래 안 부르면** `max.poll.interval.ms`.

**비유**: 병원 환자. 맥박 측정기(하트비트 스레드)는 환자가 무슨 일을 하든 혼자 돌아가요. 맥박이 45초 동안 안 잡히면 **사망 판정**. 맥박은 정상인데 5분 동안 한마디도 안 하면 **"살아는 있는데 일을 안 한다"** 판정.

```
시간 →  0s        3s        6s   ...                     5분
하트비트 ♥         ♥         ♥    ♥ ♥ ♥ ♥ ♥ ♥ ♥ ♥ ♥ ♥ ♥   (백그라운드 스레드, 계속 뜀)
poll()  ●────────────── 처리 중 (500건 × 1초) ──────────────✖ 5분 넘음
                                                     → max.poll.interval.ms 초과
                                                     → 컨슈머가 스스로 그룹 이탈 → 리밸런스
```

| 증상 | 걸린 타이머 | 고치는 법 |
|---|---|---|
| 처리가 느려서 쫓겨남, 로그에 *"time between subsequent calls to poll()"* | `max.poll.interval.ms` (5분) | `max.poll.records`(500) **줄이기** 또는 interval **늘리기** |
| 프로세스가 멈춤·네트워크 단절·**JVM 전체가 멈추는 긴 GC** | `session.timeout.ms` (45초) | 원인 해결, 필요하면 session 늘리기 |
| 하트비트 간격 | `heartbeat.interval.ms` (3초) | 보통 session의 1/3 이하 |

!!! warning "시험 함정"
    - "처리가 느리다 + 하트비트는 정상" → **항상 `max.poll.interval.ms`**. `session.timeout.ms`나 `heartbeat.interval.ms`를 바꾸는 보기는 오답.
    - 반대로 **프로세스 전체가 멈추면**(긴 stop-the-world GC, 컨테이너 일시정지) 하트비트 스레드도 같이 멈춰요 → 이때는 **`session.timeout.ms`** 쪽이에요. "백그라운드 스레드니까 무조건 무관"도 함정이에요.
    - 쫓겨난 뒤 `commitSync()` → **`CommitFailedException`** (파티션이 이미 남에게 감).

### 새 그룹 프로토콜에서는 타이머가 "브로커로 이사"

Kafka 4.0부터 정식인 새 프로토콜(KIP-848, 컨슈머 `group.protocol=consumer`)에서는 **브로커(그룹 코디네이터)가 배정을 계산**하고, 생존 판정 타이머도 **브로커 설정**이 정해요.

| 판정 | classic (기본) | consumer (KIP-848) |
|---|---|---|
| 하트비트 끊김 | 컨슈머 `session.timeout.ms` 45 s | 브로커 `group.consumer.session.timeout.ms` 45 s |
| 하트비트 간격 | 컨슈머 `heartbeat.interval.ms` 3 s | 브로커 `group.consumer.heartbeat.interval.ms` **5 s** |
| poll 간격 | 컨슈머 `max.poll.interval.ms` 5 min | **그대로 컨슈머** `max.poll.interval.ms` 5 min |
| 배정 전략 | 컨슈머 `partition.assignment.strategy` | 컨슈머 `group.remote.assignor`(null → 브로커 `group.consumer.assignors` 첫 번째) |

암기: **이름 = `group.consumer.` + 원래 이름**. `max.poll.interval.ms`는 "내 코드가 poll을 부르나"라서 이사 안 가요.

!!! tip "실무 연결"
    Iceberg 싱크처럼 한 번에 큰 파일을 쓰는 컨슈머가 주기적으로 튕기면 `max.poll.records`부터 줄여요. MSK를 4.x로 올려도 클라이언트가 `classic`이면 예전 설정 그대로 동작하고, `consumer`로 바꾸면 세션 관련 클라이언트 설정은 더 이상 쓰이지 않아요.

---

## 2. 압축 토픽의 키 규칙 — 키 없음 vs 값 없음

**한 줄 정의**: `cleanup.policy=compact` 토픽은 **키별 최신 값**만 남기는 토픽이라, **키가 없는 레코드는 받지 않아요**. 키를 지우고 싶으면 **값을 null로**(톰스톤) 보내요.

**비유**: 주소록. 이름(키)으로 칸을 찾아 최신 전화번호로 덮어써요. 이름 없는 전화번호는 **꽂을 칸이 없어서 반송**, "이 사람 지워 주세요" 쪽지(값=null)는 **받아서** 나중에 그 칸을 비워요.

| 보낸 레코드 | 결과 | 기억법 |
|---|---|---|
| `key=u1, value={...}` | 저장 → 압축 후 u1의 최신 값만 남음 | 덮어쓰기 |
| `key=u1, value=null` | **톰스톤**으로 저장 → `delete.retention.ms`(1일) 동안 보인 뒤 제거 | 지우기 쪽지 |
| `key=null, value={...}` | 브로커가 **거부** → 프로듀서 콜백/Future에 `InvalidRecordException`, 기록 안 됨 | 이름 없는 편지 = 반송 |

```mermaid
sequenceDiagram
  participant P as 프로듀서
  participant B as 리더 브로커 (compact 토픽)
  P->>B: key=null, value="c42"
  B-->>P: ❌ InvalidRecordException (재시도 안 함)
  P->>B: key="c42", value=null
  B-->>P: ✅ 오프셋 반환 (톰스톤)
  Note over B: 압축 후 delete.retention.ms 지나면 c42 키 자체가 사라짐
```

압축이 실제로 언제 도는지도 같이 기억해요.

| 설정 | 기본값 | 의미 |
|---|---|---|
| `min.cleanable.dirty.ratio` | 0.5 | 정리 안 된 부분이 이 비율을 넘으면 압축 대상 |
| `min.compaction.lag.ms` | 0 | 최소 이 시간은 원본 유지 |
| `max.compaction.lag.ms` | 무제한 | 최대 이 시간 안에는 압축 |
| `delete.retention.ms` | 1일 | 톰스톤이 보이는 시간 |
| (활성 세그먼트) | — | **압축되지 않음** → 같은 키의 옛 값이 잠시 함께 보일 수 있음 |

!!! warning "시험 함정"
    - "null 키는 저장되지만 압축되지 않는다"는 **오답** — 아예 **거부**돼요(KIP-135 이후 재시도 불가 오류).
    - "압축 토픽을 처음부터 읽으면 키마다 값이 **딱 하나**만 보인다"도 조심 — 압축은 비동기이고 활성 세그먼트는 그대로라, **최신 값은 반드시 보이지만 옛 값이 섞일 수 있어요**.
    - 톰스톤은 키가 **있어야** 해요. "header로 삭제 표시"는 없는 기능이에요.

!!! tip "실무 연결"
    Debezium은 행 삭제 시 delete 이벤트 뒤에 **톰스톤**(같은 키, 값 null)을 한 번 더 보내요(`tombstones.on.delete=true` 기본). 그래서 Debezium 토픽을 compact로 두면 지워진 행이 결국 토픽에서도 사라져요. 키 없는 테이블(PK 없음)을 compact 토픽으로 보내면 거부되니, `message.key.columns`로 키를 지정해요.

---

## 한눈에 요약

1. **멍때리나?** = `max.poll.interval.ms` 5분 → `max.poll.records` 줄이기. **죽었나?** = `session.timeout.ms` 45초.
2. JVM 전체가 멈추는 긴 GC는 하트비트도 멈춤 → session 쪽.
3. `group.protocol=consumer`면 세션·하트비트는 **브로커** `group.consumer.*`가 결정(하트비트 5초), poll 간격은 그대로 컨슈머.
4. 압축 토픽: **null 키 = 거부**(`InvalidRecordException`), **null 값 = 톰스톤**.
5. 압축 토픽을 처음부터 읽으면 키별 최신 값은 꼭 보이지만 옛 값이 섞일 수 있음.

## 출처

- [Apache Kafka 4.4 — Consumer configs (`session.timeout.ms`, `max.poll.interval.ms`, `group.protocol`)](https://kafka.apache.org/44/configuration/consumer-configs/)
- [KIP-848 — 새 컨슈머 리밸런스 프로토콜](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)
- [KIP-135 — 압축 토픽에 null 키를 보내면 재시도 불가 오류](https://cwiki.apache.org/confluence/display/KAFKA/KIP-135+%3A+Send+of+null+key+to+a+compacted+topic+should+throw+non-retriable+error+back+to+user)
- [KAFKA-13694 — 거부 이유를 오류 메시지에 담도록 개선(3.2)](https://issues.apache.org/jira/browse/KAFKA-13694)
- [Apache Kafka — Log Compaction](https://kafka.apache.org/documentation/#compaction)

문제는 대화에서 풀어요.
