# D34 · 모의고사 9회 — 기다림의 주인 찾기 (max.block · GC · 호핑 · 파티션 늘리기)

!!! abstract "오늘 목표"
    1. 프로듀서가 **`send()`에서 멈춰 있는** 상황 두 가지(메타데이터 없음 / 버퍼 꽉 참)의 주인이 `max.block.ms`라는 걸 그림으로 말할 수 있다.
    2. **JVM 전체 정지(GC)** 와 **처리 느림**을 다른 타이머로 가를 수 있다.
    3. 호핑 윈도우 개수(`size ÷ advance`)와 **파티션 늘리기 API**(`createPartitions`)를 헷갈리지 않는다.
    4. (복습 오답) mTLS principal은 **인증서 DN 전체**, 헤더는 **같은 키를 여러 번** 넣을 수 있다.

**지난 진도와의 연결**: 어제(D33) 모의고사 8회는 16/20이었어요. 틀린 4문제가 모두 "**누가 기다리나 / 누가 정하나**"를 헷갈린 문제라서 오늘은 그걸 한 장씩 정리해요. 8분이면 읽어요.

## 큰 그림 — "이건 누구 담당?"

```mermaid
flowchart TB
  Q["시험 문제의 상황"] --> A{"어디서 멈췄나?"}
  A -->|"send() 호출 자체가 안 돌아옴"| MB["max.block.ms (60초)<br/>→ TimeoutException"]
  A -->|"send()는 돌아왔는데 전송 결과가 안 옴"| DT["delivery.timeout.ms (120초)<br/>→ 콜백에 TimeoutException"]
  A -->|"컨슈머가 그룹에서 쫓겨남"| C{"프로세스 전체가 멈췄나?"}
  C -->|"예 (긴 GC·컨테이너 정지)"| ST["session.timeout.ms (45초)"]
  C -->|"아니오 (내 처리 코드가 느림)"| MP["max.poll.interval.ms (5분)"]
  Q --> W["윈도우 몇 개?"] --> WH["호핑 = size ÷ advance"]
  Q --> P["파티션을 늘리려면?"] --> CP["Admin.createPartitions()<br/>(num.partitions는 '새 토픽 기본값')"]
```

---

## 1. `send()`가 돌아오지 않는다 → `max.block.ms`

**한 줄 정의**: `send()`는 원래 바로 돌아오는 비동기 호출인데, **보낼 준비 자체가 안 되면** 호출한 스레드를 최대 `max.block.ms`(기본 60초)까지 붙잡아 둬요.

**비유**: 택배 접수 창구. 보통은 접수증(Future)만 주고 바로 보내 줘요. 그런데 ① **주소(메타데이터)를 모르거나** ② **창고(버퍼)가 꽉 차면** 창구 앞에서 기다리게 해요. 60초 넘게 기다리면 "접수 불가"(TimeoutException).

```
send() 호출 ──▶ [① 메타데이터 있나?] ──없음──▶ 기다림 ─┐
                       │있음                          │ 합쳐서 max.block.ms(60s)
                       ▼                              │ 넘으면 send()가 바로
               [② 버퍼(buffer.memory 32MB)에 자리?] ─없음─▶ 기다림 ─┘ TimeoutException
                       │있음
                       ▼
               배치에 넣고 즉시 Future 반환  ──▶ 이후 전송 실패는 delivery.timeout.ms(120s) 담당
```

| 상황 | 누가 담당? | 예외가 나오는 곳 |
|---|---|---|
| 없는 토픽에 보냄 + `auto.create.topics.enable=false` | `max.block.ms` | `send()` 호출(또는 Future)에 `TimeoutException: Topic ... not present in metadata after 60000 ms` |
| 브로커가 느려서 버퍼 32MB가 꽉 참 | `max.block.ms` | `send()` 호출 |
| 배치가 만들어졌는데 재시도하다 시간 다 씀 | `delivery.timeout.ms` | 콜백/Future (`Expiring N record(s)`) |
| 요청 하나의 응답 대기 | `request.timeout.ms`(30초) | 재시도로 이어짐 |

!!! warning "시험 함정"
    - "없는 토픽에 보내면 `send()`가 **즉시** `UnknownTopicOrPartitionException`" → **오답**. 메타데이터를 기다리다 `max.block.ms` 후 TimeoutException.
    - `delivery.timeout.ms`는 **send()가 돌아온 뒤**의 시간이에요. "send()가 블록된다"는 말이 나오면 `max.block.ms`.
    - `delivery.timeout.ms ≥ linger.ms + request.timeout.ms`가 아니면 프로듀서가 시작부터 설정 오류를 내요.

!!! tip "실무 연결"
    MSK에서 토픽 자동 생성을 꺼 둔 상태로 새 Debezium 커넥터를 띄우면 정확히 이 증상(60초 후 "not present in metadata")이 나와요. 토픽을 미리 만들거나 Connect의 `topic.creation.enable`을 써요.

## 2. 그룹에서 쫓겨났다 → 프로세스가 통째로 멈췄나?

**한 줄 정의**: 하트비트는 백그라운드 스레드가 보내지만, **JVM 전체가 멈추면 그 스레드도 같이 멈춰요**. 그래서 긴 GC는 `session.timeout.ms`, 느린 처리 코드는 `max.poll.interval.ms`.

```
                    하트비트 스레드     poll() 루프 스레드     먼저 터지는 타이머
처리 코드가 느림        ♥ 계속 뜀          ✖ 5분 넘게 안 돌아옴    max.poll.interval.ms
JVM stop-the-world GC  ✖ 같이 멈춤        ✖ 같이 멈춤             session.timeout.ms (45s가 5분보다 먼저)
네트워크 단절           ♥ 보내도 안 닿음     (상관없음)              session.timeout.ms
```

| 타이머 | 기본값 | 판정 | 고치는 법 |
|---|---|---|---|
| `session.timeout.ms` | 45 s | "죽었나?" | GC 튜닝, 필요하면 늘리기 |
| `heartbeat.interval.ms` | 3 s | 보내는 간격 | session의 1/3 이하 |
| `max.poll.interval.ms` | 5 min | "멍때리나?" | `max.poll.records` 줄이기 / interval 늘리기 |

!!! warning "시험 함정"
    "하트비트는 별도 스레드라 GC와 상관없다" → **오답**. stop-the-world는 **모든** 스레드를 멈춰요. 60초 GC면 45초 session이 먼저 만료.

## 3. 호핑 윈도우는 몇 개에 들어가나 → `size ÷ advance`

**한 줄 정의**: 호핑 윈도우는 `size` 길이의 창을 `advance`마다 하나씩 새로 열어요. 그래서 레코드 하나는 **`size ÷ advance`개** 창에 동시에 들어가요.

**비유**: 5분짜리 TV 프로그램이 1분마다 새로 시작하는 채널. 지금 이 순간을 방송 중인 프로그램은 5개.

```
size=5분, advance=1분, 레코드 시각 10:04:30
[10:00,10:05) █████
[10:01,10:06)  █████
[10:02,10:07)   █████
[10:03,10:08)    █████
[10:04,10:09)     █████        → 10:04:30은 5개 창 모두에 포함 (5 ÷ 1 = 5)
[10:05,10:10)      ✖ 아직 시작 전
```

| 윈도우 | 겹침 | 레코드당 창 수 |
|---|---|---|
| 텀블링 (`advance = size`) | 없음 | 1 |
| 호핑 (`advance < size`) | 있음 | `size ÷ advance` |
| 슬라이딩 | 레코드 시각 기준 | 상황마다 다름 |
| 세션 | 비활동 간격으로 나뉨 | 1 |

!!! warning "시험 함정"
    "advance 1분이니 1개", "5−1=4개"는 함정이에요. **나누기**예요. 10분/2분 → 5개, 1시간/15분 → 4개.

## 4. 파티션 늘리기 → `createPartitions`, `num.partitions`는 "새 토픽 기본값"

**한 줄 정의**: 이미 있는 토픽의 파티션 수는 **`Admin.createPartitions()`**(CLI `kafka-topics --alter --partitions`)로만 늘려요. 브로커 설정 `num.partitions`는 **자동 생성되는 새 토픽**의 기본 파티션 수일 뿐이에요.

| 하고 싶은 일 | 맞는 도구 | 오답 보기 |
|---|---|---|
| 기존 토픽 3 → 6 | `admin.createPartitions(Map.of("orders", NewPartitions.increaseTo(6)))` | `num.partitions=6`으로 바꾸기 |
| 기존 토픽 6 → 3 | **불가** (`InvalidPartitionsException`) — 새 토픽으로 옮김 | `createPartitions(3)` |
| 앞으로 자동 생성될 토픽 기본값 | 브로커 `num.partitions` (기본 1) | — |

```java
try (Admin admin = Admin.create(props)) {
  admin.createPartitions(Map.of("orders", NewPartitions.increaseTo(6))).all().get();
}
```

!!! warning "시험 함정"
    `num.partitions`를 바꿔도 **기존 토픽은 그대로**예요. 그리고 파티션을 늘리면 `hash(key) % 파티션 수`가 바뀌어 **같은 키가 다른 파티션으로** 갈 수 있어요 → 키 순서가 깨질 수 있음.

## 5. (복습 오답) mTLS principal과 헤더 중복 키

**mTLS principal**: 클라이언트 인증서로 인증하면 principal은 기본적으로 **인증서 Subject DN 전체**예요. CN만 쓰려면 `ssl.principal.mapping.rules`를 설정해요.

| 설정 | principal 예 |
|---|---|
| 기본(`DEFAULT`) | `User:CN=app1,OU=data,O=acme` |
| `RULE:^CN=(.*?),.*$/$1/,DEFAULT` | `User:app1` |

**헤더**: `Headers`는 **목록**이라 같은 키를 여러 번 넣을 수 있어요. `lastHeader("k")` = 마지막 것, `headers("k")` = 전부.

```
add("db","db1"); add("db","db2")
→ headers: [db=db1, db=db2]   lastHeader("db") = db2
```

---

## 한눈에 요약

1. `send()` 자체가 멈춤(메타데이터 없음·버퍼 꽉 참) = **`max.block.ms` 60초**, 보낸 뒤 결과 대기 = `delivery.timeout.ms` 120초.
2. JVM 전체 정지(긴 GC) = 하트비트도 멈춤 → **`session.timeout.ms` 45초**. 처리 느림 = `max.poll.interval.ms`.
3. 호핑 윈도우 레코드당 창 수 = **size ÷ advance**.
4. 기존 토픽 파티션 늘리기 = **`createPartitions`**(줄이기 불가), `num.partitions` = 자동 생성 토픽 기본값.
5. mTLS principal = **DN 전체**(매핑 규칙으로 줄임), 헤더 = 같은 키 여러 개 OK.

## 출처

- [Apache Kafka 4.4 — Producer configs (`max.block.ms`, `delivery.timeout.ms`, `linger.ms`)](https://kafka.apache.org/44/configuration/producer-configs/)
- [Apache Kafka 4.4 — Consumer configs (`session.timeout.ms`, `max.poll.interval.ms`)](https://kafka.apache.org/44/configuration/consumer-configs/)
- [Kafka Streams — Windowing (hopping windows)](https://kafka.apache.org/documentation/streams/developer-guide/dsl-api.html#hopping-time-windows)
- [Admin API — createPartitions](https://kafka.apache.org/documentation/#adminapi)
- [Apache Kafka — Security: SSL principal mapping](https://kafka.apache.org/documentation/#security_authz_ssl)

문제는 대화에서 풀어요.
