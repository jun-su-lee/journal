# D32 · 모의고사 7회 — 오프셋 함정 5종 세트

!!! abstract "오늘 목표"
    1. **"오프셋은 누가, 어디에, 언제 적나"** 를 한 장의 그림으로 설명할 수 있다.
    2. 어제 틀린 5개(자동 커밋 + 비동기 처리, `auto.offset.reset=none`, `onPartitionsLost`, Connect 싱크 오프셋, `--reset-offsets` dry run)를 각각 한 줄 규칙으로 말할 수 있다.
    3. 비슷하게 생긴 보기(소스 vs 싱크, Revoked vs Lost, dry run vs execute)를 바로 가를 수 있다.

**지난 진도와의 연결**: 어제(D31) 모의고사 6회는 18/20이었고, 복습까지 합쳐 틀린 5문제가 **전부 "오프셋"** 이야기였어요. 오늘은 그 다섯 개를 한 번에 묶어 정리하고, 대화에서 **모의고사 7회 20문항**을 풀어요. 10분이면 읽어요.

## 큰 그림 — 오프셋이 적히는 5개의 장면

```mermaid
flowchart LR
  subgraph C["① 컨슈머 앱"]
    P["poll()"] --> W["처리"]
    W --> K["커밋"]
  end
  K -->|"그룹 오프셋"| CO[("__consumer_offsets")]
  N["② 커밋 없음<br/>auto.offset.reset"] -.->|"어디서 시작?"| P
  R["③ 리밸런스 콜백<br/>Revoked / Lost"] -.->|"커밋해도 되나?"| K
  subgraph X["④ Connect"]
    SK["싱크 커넥터"] -->|"컨슈머 그룹 connect-이름"| CO
    SR["소스 커넥터"] -->|"외부 위치(binlog 등)"| OS[("offset.storage.topic")]
  end
  T["⑤ CLI<br/>--reset-offsets"] -->|"--execute 일 때만"| CO
```

| 장면 | 한 줄 규칙 |
|---|---|
| ① 자동 커밋 + 다른 스레드 처리 | 다음 `poll()`이 **처리 안 끝난 것까지** 커밋 → 죽으면 **유실** |
| ② 커밋이 없을 때 | `none` = **예외**, earliest = 처음부터, latest = 지금부터 |
| ③ 리밸런스 | Revoked = 아직 내 것 → **커밋 OK** / Lost = 이미 남의 것 → **커밋 금지** |
| ④ Connect | **싱크 = `__consumer_offsets`** / 소스 = `offset.storage.topic` |
| ⑤ CLI 리셋 | `--execute` 없으면 **dry run**(계획만 출력) |

---

## 1. 자동 커밋 + 비동기 처리 = 유실

**한 줄 정의**: `enable.auto.commit=true`면 **`poll()`을 부를 때** "지난번에 받은 것까지" 커밋해요. 처리가 끝났는지는 확인하지 않아요.

**비유**: 택배 기사가 다음 물건을 받으러 올 때마다 "지난번 물건 배달 완료" 도장을 찍어요. 물건을 창고(스레드 풀)에 던져 두고 바로 다음 물건을 받으러 가면, **배달 안 된 물건에도 완료 도장**이 찍혀요.

```
루프 안에서 처리 (안전한 쪽)            스레드 풀에 넘김 (위험)
poll() → 1~100 받음                    poll() → 1~100 받음 → 풀에 넘김
처리 1~100 (끝날 때까지 루프 대기)      poll() → "1~100 커밋" ← 아직 처리 중!
poll() → "1~100 커밋" → 101~200 받음    💥 크래시
💥 101~200 처리 중 크래시               재시작 → 101부터 읽음
재시작 → 101부터 다시 → 중복(유실 X)     → 처리 못 한 1~100 은 영영 안 옴 = 유실
```

| 처리 방식 | 크래시 시 | 결과 |
|---|---|---|
| `poll()` 루프 안에서 처리 + 자동 커밋 | 미커밋 묶음을 다시 읽음 | **중복**(at-least-once) |
| 스레드 풀에 넘기고 바로 `poll()` + 자동 커밋 | 처리 안 된 것이 이미 커밋됨 | **유실** 가능 |
| 스레드 풀 + 수동 커밋(처리 끝난 오프셋만) | 끝난 것만 커밋 | 중복은 있어도 유실 없음 |

!!! warning "시험 함정"
    "자동 커밋 = 중복만 생긴다"는 **루프 안에서 처리할 때만** 맞아요. 문제에 *thread pool*, *asynchronously*, *hand off* 가 보이면 **유실(loss)** 을 고르세요.

!!! tip "실무 연결"
    Iceberg 같은 외부 저장소에 비동기로 쓰는 컨슈머라면 `enable.auto.commit=false`로 두고, 쓰기가 **확정된 뒤** `commitSync(오프셋 맵)`으로 끝난 위치만 커밋해요.

---

## 2. `auto.offset.reset` — 커밋이 없을 때의 출발점

**한 줄 정의**: 그룹에 커밋된 오프셋이 **없거나**(새 그룹), 있던 오프셋이 **리텐션으로 사라졌을 때** 어디서 시작할지.

| 값 | 동작 | 기억법 |
|---|---|---|
| `latest` (기본) | 지금 이후 들어오는 것부터 | "지금부터" |
| `earliest` | 남아 있는 가장 오래된 것부터 | "처음부터" |
| `none` | **`NoOffsetForPartitionException`** 던짐 | "알아서 하지 마, 사람이 정할게" |
| `by_duration:<기간>` | 지금 − 기간 시점부터 (**4.0, KIP-1106**) | "2시간 전부터" |

```mermaid
flowchart TD
  S["poll() 시작"] --> Q{"커밋된 오프셋이<br/>있고 유효한가?"}
  Q -- 예 --> U["그 위치부터 읽기<br/>(auto.offset.reset 무시)"]
  Q -- 아니오 --> R{"auto.offset.reset"}
  R -- latest --> L["끝에서부터"]
  R -- earliest --> E["처음부터"]
  R -- none --> X["💥 예외"]
```

!!! warning "시험 함정"
    `auto.offset.reset`은 **커밋이 있으면 아무 효과가 없어요**. "earliest로 바꾸고 재시작했더니 처음부터 다시 읽는다"는 오답 — 커밋이 남아 있으면 커밋 위치부터예요. 처음부터 다시 읽으려면 새 `group.id` 또는 `--reset-offsets`.

---

## 3. 리밸런스 콜백 — Revoked vs Lost

**비유**: 이사.

- **Revoked**: 이사 가기 전, 아직 열쇠가 내 손에 있음 → **계량기 검침(커밋)하고 나가기 OK**
- **Lost**: 이미 집이 다른 사람에게 넘어감(세션 타임아웃으로 쫓겨남) → **검침 기록 남기지 마**(남의 진도를 덮어씀)
- **Assigned**: 새 집 들어옴 → 필요하면 `seek()`으로 시작 위치 지정

```mermaid
sequenceDiagram
  participant C as 컨슈머 A
  participant G as 그룹 코디네이터
  Note over C,G: 정상 리밸런스 (cooperative/eager 모두)
  G->>C: 파티션 2 반납해 주세요
  C->>C: onPartitionsRevoked([p2]) → commitSync ✅
  Note over C,G: 세션 타임아웃으로 이미 쫓겨난 경우
  G-->>C: (p2 는 이미 B 에게 배정됨)
  C->>C: onPartitionsLost([p2]) → 커밋 ❌, 정리만
```

| 콜백 | 언제 | 커밋? |
|---|---|---|
| `onPartitionsRevoked` | 정상적으로 반납하기 **전** | ✅ 하세요 |
| `onPartitionsLost` | 이미 다른 멤버에게 넘어간 **뒤** | ❌ 하지 마세요(실패하거나 남의 진도를 덮음) |
| `onPartitionsAssigned` | 새로 받은 뒤 | 커밋 대신 `seek()` |

!!! warning "시험 함정"
    *session timeout*, *already reassigned*, *fenced* → **Lost**. *before rebalance*, *gracefully* → **Revoked**. `onPartitionsLost`를 따로 구현하지 않으면 기본 구현이 `onPartitionsRevoked`를 불러요(그래서 Revoked 안 커밋 코드가 실패할 수 있다는 점도 함께 기억).

---

## 4. Connect 오프셋 — 싱크와 소스는 저장 위치가 다르다

**한 줄 정의**: **싱크 커넥터는 그냥 컨슈머**라서 Kafka 오프셋을 `__consumer_offsets`(그룹 `connect-<커넥터 이름>`)에 적어요. **소스 커넥터는 Kafka 밖의 위치**(DB binlog 위치, 파일 줄 번호)를 적어야 하니 `offset.storage.topic`에 적어요.

| | 싱크 (Kafka → S3/Iceberg) | 소스 (MySQL → Kafka, Debezium) |
|---|---|---|
| 읽는 곳 | Kafka 토픽 | 외부 시스템 |
| 진도 단위 | 토픽-파티션 오프셋 | binlog 파일·위치, LSN 등 |
| 저장 위치 | **`__consumer_offsets`**, 그룹 `connect-이름` | **`offset.storage.topic`** (예: `connect-offsets`) |
| 확인 방법 | `kafka-consumer-groups --describe --group connect-이름` | REST `GET /connectors/이름/offsets` (3.6+) |

Distributed 모드 내부 토픽 3형제도 같이:

| 설정 | 담는 것 |
|---|---|
| `config.storage.topic` | 커넥터·태스크 설정 |
| `offset.storage.topic` | **소스** 커넥터 진도 |
| `status.storage.topic` | 커넥터·태스크 상태(RUNNING/FAILED) |

!!! warning "시험 함정"
    "offset.storage.topic = Connect 오프셋 전부" 가 아니에요. 문제에 **sink** 가 보이면 `__consumer_offsets`.

!!! tip "실무 연결"
    Debezium(소스) 위치를 되돌리려면 `connect-offsets` 토픽(또는 오프셋 REST API)을, Iceberg/S3 싱크 위치를 되돌리려면 `connect-<이름>` 컨슈머 그룹을 `--reset-offsets`로 손봐요. MSK Connect도 같은 구조예요.

---

## 5. `kafka-consumer-groups --reset-offsets` — 기본은 연습(dry run)

**한 줄 정의**: `--reset-offsets`는 기본이 **dry run**이라 "이렇게 바꿀게요" 표만 출력하고 아무것도 안 바꿔요. 실제로 바꾸려면 **`--execute`**, 그리고 그룹이 **비활성**(멤버 0명)이어야 해요.

```bash
# 1) 계획만 보기 (기본 = --dry-run 과 같음)
kafka-consumer-groups.sh --bootstrap-server b:9092 --group g1 --topic orders \
  --reset-offsets --to-earliest
# 2) 실제 적용 — 컨슈머 다 멈춘 뒤
kafka-consumer-groups.sh --bootstrap-server b:9092 --group g1 --topic orders \
  --reset-offsets --by-duration PT2H --execute
```

| 대상 지정 | 시점 지정 | 모드 |
|---|---|---|
| `--topic t` / `--topic t:0,1` / `--all-topics` | `--to-earliest` `--to-latest` `--to-offset` `--shift-by -N` `--to-datetime` `--by-duration` `--from-file` | (없음)=dry run · `--execute` · `--export` |

!!! warning "시험 함정"
    "명령이 바로 오프셋을 바꾼다"는 오답. 그룹이 **활성** 상태면 `--execute`도 거부돼요("consumer group is not inactive").

---

## 한눈에 요약

1. 자동 커밋은 **다음 `poll()`** 때 커밋 → 스레드 풀에 넘기면 **유실**, 루프 안 처리면 **중복**.
2. `auto.offset.reset`은 커밋이 **없을 때만**: latest(기본) / earliest / **none=예외** / by_duration(4.0).
3. **Revoked = 커밋 OK**, **Lost = 커밋 금지**, Assigned = `seek()`.
4. Connect **싱크 = `__consumer_offsets`(connect-이름)**, 소스 = `offset.storage.topic`.
5. `--reset-offsets`는 **`--execute` + 그룹 비활성**일 때만 실제로 바뀐다.

## 출처

- [Apache Kafka — Consumer configs (`enable.auto.commit`, `auto.offset.reset`)](https://kafka.apache.org/documentation/#consumerconfigs)
- [KIP-1106 — duration 기반 오프셋 리셋 옵션 (Kafka 4.0)](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/327978036/KIP-1106+Add+duration+based+offset+reset+option+for+consumer+clients)
- [Apache Kafka — ConsumerRebalanceListener Javadoc](https://kafka.apache.org/documentation/#consumerapi)
- [Apache Kafka — Kafka Connect (distributed 모드 내부 토픽)](https://kafka.apache.org/documentation/#connect)
- [Apache Kafka — Managing consumer groups (`--reset-offsets`)](https://kafka.apache.org/documentation/#basic_ops_consumer_group)

문제는 대화에서 풀어요.
