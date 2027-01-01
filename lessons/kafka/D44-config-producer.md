# D44 · 프로듀서 기본 설정

🃏 [그림카드](https://claude.ai/artifact/J5A3BHFxcBx4uZZLFkWanJ) — claude.ai에서 열려요 (영상은 이번 회차에 못 만들었어요)

**진행 현황**: 마스터 0/15 · 주관식 단계 9(그중 마지막 단계 7) · 객관식 단계 6 (2027-01-01 D46 기준)

오늘부터 모의고사 대신 **기본 설정값을 하나씩 마스터**해요. 설정마다 객관식(하는 일 → 기본값)으로 시작해서, 익히면 주관식(기본값 쓰기 → 상황 보고 이름+기본값 쓰기)으로 올라가요. 이 페이지는 프로듀서 묶음 15개의 표예요. 폰에서 5~10분.

## 큰 그림 — 설정이 쓰이는 자리

```mermaid
flowchart LR
  A["send() 호출"] -->|"max.block.ms<br/>(버퍼 가득·메타데이터 대기)"| B["직렬화 → 파티셔너<br/>partitioner.class"]
  B --> C["레코드 버퍼(accumulator)<br/>buffer.memory"]
  C -->|"batch.size · linger.ms<br/>compression.type"| D["sender 스레드<br/>max.request.size<br/>max.in.flight.requests.per.connection"]
  D -->|"request.timeout.ms<br/>retries"| E["리더 브로커<br/>acks · enable.idempotence"]
  A -.->|"전체 시한 delivery.timeout.ms"| E
  F["transactional.id<br/>transaction.timeout.ms"] -.-> E
```

- **send() 앞단**: 호출한 스레드가 막히는 시간 = `max.block.ms`
- **버퍼·배치**: 전체 메모리 `buffer.memory`, 파티션별 배치 `batch.size`, 배치를 기다리는 시간 `linger.ms`, 압축 `compression.type`
- **보내기**: 요청 하나 크기 `max.request.size`, 응답 안 온 요청 수 `max.in.flight.requests.per.connection`
- **응답 기다리기·재시도**: 요청 하나 `request.timeout.ms`, 횟수 `retries`, 전체 시한 `delivery.timeout.ms`
- **안전장치**: `acks`, `enable.idempotence`, 트랜잭션 `transactional.id` + `transaction.timeout.ms`

## 표 (Kafka 4.x 기본값)

| 설정 | 하는 일 | 기본값 | 왜 이 값이고 언제 바꾸나 | 외우는 법 |
|---|---|---|---|---|
| `acks` | 리더가 "성공"이라고 답하기 전에 몇 개 복제본이 받아야 하나 | **all** (3.0+) | 유실 방지가 기본. 지연을 줄이려면 1, 버려도 되는 로그는 0 | 3.0부터 "모두(all)" |
| `retries` | 일시 오류 때 다시 보내는 횟수 | **2147483647** (int 최대) | 횟수로 막지 말고 시간(`delivery.timeout.ms`)으로 막으라는 뜻. 거의 안 바꿈 | "사실상 무한" |
| `request.timeout.ms` | 요청 **하나**의 응답을 기다리는 시간. 지나면 실패 처리 후 재시도 | **30000** (30초) | 브로커가 느린 환경이면 늘림 | 요청 하나 = 30초 · 타임아웃 **30·60·120**(요청·막힘·전체, 두 배씩) |
| `delivery.timeout.ms` | `send()` 뒤 성공/실패를 알려 줄 때까지 **전체** 시한(재시도 포함) | **120000** (2분) | `linger.ms + request.timeout.ms` 이상이어야 함(명시 위반 시 ConfigException) | 전체 = 2분 = 요청 30초 × 4 |
| `max.in.flight.requests.per.connection` | 한 연결에서 응답을 안 받은 요청을 몇 개까지 보내 두나 | **5** | 멱등성이 켜져 있으면 ≤5에서 순서 보장. 6 이상이면 멱등성과 충돌 | "다섯 손가락" |
| `linger.ms` | 배치를 더 채우려고 기다리는 시간 | **5** (4.0+, 이전 0) | 처리량↑이면 10~100, 지연 최소화면 0 | 4.0부터 "5ms 숨 고르기" |
| `batch.size` | 파티션별 배치 하나의 최대 바이트 | **16384** (16KB) | 처리량↑이면 64KB~1MB. 가득 차거나 linger가 지나면 보냄 | 16KB 배치 · 크기 **16 KB → 1 MB → 32 MB**(바구니·트럭·창고), 1 KB짜리는 없음 |
| `enable.idempotence` | 재시도해도 중복·순서 뒤바뀜이 없게(PID+시퀀스) | **true** (3.0+) | 충돌 설정(acks≠all, retries=0, in-flight>5)만 넣으면 조용히 꺼짐, 명시 true+충돌이면 ConfigException | 멱등성은 **기본 장착**, 트랜잭션은 이름표(transactional.id) 달면 추가 장착 — 화살표는 트랜잭션 → 멱등성 한 방향 |
| `buffer.memory` | 아직 못 보낸 레코드를 쌓아 두는 **전체** 메모리 | **33554432** (32MB) | 파티션이 많거나 브로커가 느리면 늘림. 가득 차면 send()가 블록 | 32MB = 16KB 배치 2048개 |
| `max.block.ms` | 버퍼가 가득 차거나 메타데이터가 없을 때 `send()`·`partitionsFor()`가 호출 스레드를 막는 최대 시간 | **60000** (60초) | 지나면 TimeoutException. 이벤트 루프에서 쓰면 줄임 | "막히는(block) 건 1분" · 5분(300000)은 컨슈머 max.poll.interval.ms |
| `compression.type` | 배치를 압축하는 코덱 | **none** | gzip / snappy / lz4 / zstd. 처리량·저장 비용을 줄일 때 lz4·zstd | 프로듀서 none, **토픽** 쪽 기본은 producer |
| `max.request.size` | 요청 하나(=레코드 하나의 상한이기도 함)의 최대 바이트 | **1048576** (1MB) | 큰 메시지면 브로커 `message.max.bytes`와 함께 늘림. 넘으면 RecordTooLargeException | 프로듀서 1MB = 브로커 ~1MB와 짝 |
| `partitioner.class` | 파티션을 고르는 클래스 | **null** (내장 로직) | 키 있으면 murmur2 해시, 키 없으면 sticky(배치 하나 채우고 다음 파티션). 직접 정할 때만 지정 | "비워 두면 알아서" |
| `transactional.id` | 트랜잭션을 쓰려고 주는 **고정 ID**. 재시작한 옛 인스턴스를 막음(fencing) | **null** (없음) | 넣으면 트랜잭션 가능 + 멱등성 필수. 인스턴스마다 달라야 함 | 이름표가 있어야 트랜잭션 |
| `transaction.timeout.ms` | 열린 트랜잭션을 트랜잭션 코디네이터가 강제 중단하기까지의 시간 | **60000** (1분) | 브로커 `transaction.max.timeout.ms`(15분)보다 크면 initTransactions 실패 | 프로듀서가 1분을 부탁, 브로커는 15분까지 허락 |

## 헷갈리는 짝

| 짝 | 차이 | 한 줄 |
|---|---|---|
| `request.timeout.ms` vs `delivery.timeout.ms` | 요청 하나 30초 / 재시도 포함 전체 2분 | 하나 vs 전체 |
| `max.block.ms` vs `request.timeout.ms` | send() 부르는 **내 스레드**가 막히는 시간 / 브로커 **응답**을 기다리는 시간 | 내 쪽 vs 브로커 쪽 |
| `batch.size` vs `buffer.memory` | 파티션별 배치 하나 16KB / 전체 버퍼 32MB | 바구니 하나 vs 창고 |
| `batch.size` vs `max.request.size` | 배치 하나 16KB / 요청 하나 1MB(여러 배치를 담음) | 바구니 vs 트럭 |
| `linger.ms` vs `batch.size` | 시간 조건 5ms / 크기 조건 16KB — 먼저 닿는 쪽에서 보냄 | 시간 vs 크기 |
| `retries` vs `delivery.timeout.ms` | 횟수는 사실상 무한 / 진짜 상한은 시간 | 횟수 대신 시간 |
| `compression.type` (프로듀서 vs 토픽) | 프로듀서 none / 토픽·브로커 producer(받은 그대로) | 보내는 쪽 none, 받는 쪽 그대로 |
| `transaction.timeout.ms` vs `transaction.max.timeout.ms` | 프로듀서 1분 / 브로커 상한 15분 | max 붙으면 브로커 상한 |

!!! tip "실무 연결"
    - **MSK**: 브로커 쪽 `message.max.bytes`를 늘렸다면 프로듀서 `max.request.size`도 같이 올려야 큰 레코드가 나가요. MSK 기본 구성은 `auto.create.topics.enable=false`라 토픽은 미리 만들어요.
    - **Debezium CDC**: Kafka Connect 워커의 프로듀서 설정은 `producer.` 접두사(커넥터별이면 `producer.override.`)로 바꿔요. 큰 트랜잭션을 빨리 밀어내려면 `producer.override.linger.ms`·`batch.size`·`compression.type=lz4`를 많이 써요. 멱등성·acks=all은 기본이라 그대로 둬요.
    - **Iceberg sink**: 소비 쪽이라 프로듀서 설정은 덜 중요하지만, 업스트림이 `compression.type`을 zstd로 보내면 브로커가 그대로 저장(토픽 기본 producer)하고 sink 컨슈머가 풀어요.

## 출처

- Kafka 4.4 공식 문서 — [Producer Configs](https://kafka.apache.org/44/configuration/producer-configs/)
- 『카프카 핵심 가이드』 2판 3장(프로듀서) — 4.x에서 바뀐 기본값(linger.ms 5, 파티셔너 null)은 공식 문서 기준

문제는 대화에서 풀어요.
