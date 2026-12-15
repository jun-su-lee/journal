---
title: StarRocks Routine Load 개념 노트
unit: S8
learned: 2026-11-29
updated: 2026-12-05
---

# S8 Routine Load (Kafka 연동)

## 개요

Routine Load는 StarRocks 안에 상주하는 **Kafka 컨슈머 잡**이다. `CREATE ROUTINE LOAD`로 잡을 등록하면 FE가 잡을 태스크로 쪼개 BE/CN에 배정하고, 각 태스크가 담당 파티션을 일정 양·시간만큼 읽어 **한 트랜잭션(= 버전 1개)으로 커밋**한 뒤 다음 태스크가 이어받는다. 별도 Connect 클러스터가 필요 없고, 문서상 exactly-once("neither lost nor duplicated")다. 이 단원의 뼈대는 ① 병렬도 상한 ② 커밋 조건(정정 있음) ③ exactly-once와 진행 확인 ④ 오류 처리·자동 PAUSED ⑤ PAUSE vs STOP이다. 문서 기준: Latest-4.1(11-29 점심 조회).

## 그림으로 보기

```mermaid
flowchart LR
  K["Kafka 토픽<br/>파티션 0..N"] --> T1["태스크 1 (BE/CN)"]
  K --> T2["태스크 2 (BE/CN)"]
  FE["FE: 잡 → 태스크 분할·배정<br/>진행(offset) 관리"] --> T1
  FE --> T2
  T1 -- "양 또는 시간 도달 → 커밋" --> TX["트랜잭션 1개 = 버전 1개"]
  T2 -- "양 또는 시간 도달 → 커밋" --> TX
  TX --> TBL["StarRocks 테이블"]
  TX -. "max_batch_interval 후<br/>다음 태스크" .-> FE
```

## 1. 큰 그림: DB 안의 컨슈머 잡

**한 줄 정의**: Kafka 메시지를 미니배치로 계속 가져오는 비동기 적재 잡.

**비유**: Snowflake Kafka Connector(sink)를 DB 안에 내장한 것.

**동작 원리**
- 잡(job) → FE가 태스크(task)로 분할 → BE/CN이 실행 → 태스크마다 트랜잭션 커밋 → 반복.
- 실패 태스크는 FE가 재시도.
- 형식: CSV(기본), JSON, Avro(v3.0.1+, 스키마 진화 미지원, 메시지당 Avro 레코드 1개).
- 변환은 `COLUMNS`(매핑·파생 식)·`WHERE` 수준(S10).

**함정**
- 조인·여러 토픽 결합·Protobuf·Debezium 봉투 해체는 못 한다 → Kafka connector나 Flink(S11).

**실무 연결**
- MSK 토픽 1개 → PK 테이블 1개, 변환 거의 없음 → Routine Load가 운영 부담 최소.

**내가 헷갈렸던 점**
- (없음)

## 2. 병렬도

**한 줄 정의**: 동시 태스크 수는 네 값 중 최솟값이고, 사실상 토픽 파티션 수가 상한이다.

**비유**: CCDAK — 컨슈머 그룹에서 컨슈머가 파티션보다 많으면 남는 컨슈머는 논다.

**동작 원리**
- 동시 태스크 수 = min(alive_be_number, partition_number, desired_concurrent_number, max_routine_load_task_concurrent_num).
- 대상 테이블 버킷 수는 상한에 들어가지 않는다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| desired_concurrent_number | 3 | 잡 속성 |
| max_routine_load_task_concurrent_num | 5 | FE 동적 파라미터 |

**함정**
- 파티션 3개 토픽에 desired_concurrent_number를 3→12로 올려도 그대로 3.
- 해결: 토픽 파티션 증설(키 순서 영향 주의) 또는 배치 크기/주기 조정.

**실무 연결**
- MSK 토픽 파티션 수를 정할 때 StarRocks 쪽 적재 병렬도도 같이 고려.

**내가 헷갈렸던 점**
- (없음)

## 3. 커밋 조건과 주기 (정정 있음)

**한 줄 정의**: 태스크는 "정한 양을 소비"하거나 "시간 제한에 도달"하면 끝나고 커밋한다.

**비유**: Iceberg Flink sink의 checkpoint 간격 — 신선도 vs 작은 파일·스냅샷.

**동작 원리**
- 커밋(태스크 종료) 조건 = FE 설정 **`max_routine_load_batch_size`**(양) / **`routine_load_task_consume_second`**(시간) 중 먼저 오는 것.
- 잡 단위 조정: `task_consume_second` / `task_timeout_second`(v3.1.0+).
- `max_batch_interval` = 태스크 **사이 스케줄 간격**(커밋 조건 아님).
- `max_batch_rows` = **오류 검출 윈도우**(10 × max_batch_rows) 크기(커밋 조건 아님).
- 짧게 = 지연↓ 버전↑(too many versions) / 길게 = 지연↑ 버전↓.

**핵심 설정·기본값**

| 설정 | 기본값 | 역할 |
|---|---|---|
| max_routine_load_batch_size | 문서 재확인 필요 | 커밋 조건(양), FE |
| routine_load_task_consume_second | 문서 재확인 필요 | 커밋 조건(시간), FE |
| max_batch_interval | 10초(5~60, 10 이상 권장) | 태스크 간 간격 |
| max_batch_rows | 오류 윈도우 기본 2,000,000행 | 오류 검출 윈도우 |

**함정**
- "max_batch_rows만큼 읽으면 커밋" → 틀림(11-29 정정).
- 지연 줄이려 소비 시간을 1초로 → 트랜잭션·버전 급증.

**실무 연결**
- 대시보드 신선도 요구(예: 1분)에 맞춰 시간 조건을 정하고, num_rowset을 같이 본다(S7).

**내가 헷갈렸던 점**
- 처음 설명에서 커밋 조건을 "소비 시간·max_batch_rows·max_batch_interval 중 먼저"로 틀리게 배웠다 → 정정: max_routine_load_batch_size / routine_load_task_consume_second(watch).
- (12-13 복습 Q9 모름, 변형 ❌) 커밋 시점 설정을 못 떠올렸고, 변형에서 "max_batch_rows를 늘리면 더 오래 소비 후 커밋"을 고름 → max_batch_rows는 오류 검출 윈도우(10 × max_batch_rows 행) 크기만 바꿈. 커밋 = consume_second·batch_size 중 먼저.
- (12-15 복습 Q12 ❌) max_batch_rows 역할을 "커밋 시점"으로 고름(같은 회차 Q11 커밋 조건은 ✅) → 이름의 rows가 커밋을 떠올리게 함. 외우기: rows = 오류 세는 자, 커밋은 초·바이트. 변형 V3 ✅(max_error_number + max_batch_rows).

## 4. Exactly-once와 진행 확인

**한 줄 정의**: 각 태스크가 개별 트랜잭션이고, 진행 위치가 데이터와 함께 반영돼 유실·중복이 없다.

**비유**: Kafka EOS의 `sendOffsetsToTransaction` — offset을 같은 트랜잭션에 묶는다.

**동작 원리**
- 문서 명시: exactly-once. 진행은 `SHOW ROUTINE LOAD`의 Progress로 본다.
- "offset을 Kafka 컨슈머 그룹이 아니라 FE 메타데이터에 트랜잭션과 함께 저장"은 **구현 지식**(문서에 저장 위치 명시 없음).
- 따로 저장하면: 데이터 커밋 후 offset 전 장애 → 중복 / offset 먼저 후 데이터 실패 → 유실.
- 시작 위치: `kafka_offsets` 미지정 시 **최신(OFFSET_END)부터**. `kafka_default_offsets`는 기본값 명시 없음, 나중에 발견된 파티션은 미지정 시 OFFSET_BEGINNING.

**함정**
- Kafka consumer group lag 대시보드에 안 보이거나 이상함 → 고장 아님. SHOW ROUTINE LOAD로.
- 기존 메시지 1억 건 토픽에 시작 위치 없이 잡 생성 → 과거 데이터는 안 들어온다.

**실무 연결**
- MSK 쪽 lag 알람(Burrow·CloudWatch)만으로 감시하면 놓친다 → StarRocks 쪽 Progress·State 모니터링 추가.
- Kafka connector(at-least-once)와 비교는 S11.

**내가 헷갈렸던 점**
- 11-29 Q2: "커밋 후 장애 → 중복"만 답함 → 반대 방향(유실) 보충.

## 5. 상태·오류·PAUSE vs STOP

**한 줄 정의**: 오류 행이 허용치를 넘으면 자동 PAUSED, 설정 변경은 PAUSE → ALTER → RESUME, STOP은 되돌릴 수 없다.

**비유**: PAUSE는 책갈피 꽂고 덮기, STOP은 책 반납.

**동작 원리**
- 상태: NEED_SCHEDULE → RUNNING ↔ PAUSED, STOPPED, CANCELLED. RESUME → NEED_SCHEDULE → RUNNING.
- 오류 행 > `max_error_number` → 자동 PAUSED. 원인: `ReasonOfStateChanged`, `ErrorLogUrls`.
- STOPPED·CANCELLED는 재개 불가, **STOPPED 잡은 SHOW ROUTINE LOAD로 조회도 안 됨**.
- STOP 후 이어 받기: 새 잡 + 파티션별 `kafka_offsets` 직접 지정(멈춘 지점, 미리 기록해 둔 Progress). 미지정 → 최신부터 → 그 사이 **유실**.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| max_error_number | 0 | 오류 행 1개면 PAUSED |
| max_filter_ratio | 1 | 사실상 비활성, 0 권장 |
| pause_on_fatal_parse_error | false | v3.3.12 / v3.4.2+ |

**함정**
- JSON 필드 매핑이 틀리면 첫 행에서 바로 PAUSED(기본 0).
- 잡 DROP·재생성으로 해결하려 함 → offset 놓침.

**실무 연결**
- 운영 런북: 변경 전 `SHOW ROUTINE LOAD`의 Progress를 기록 → PAUSE → ALTER → RESUME. Debezium 커넥터 재설정 때 offset 토픽을 챙기는 것과 같은 습관.

**내가 헷갈렸던 점**
- 12-05 아침: STOP한 잡을 RESUME으로 이어 갈 수 있다고 착각 → RESUME은 PAUSE한 잡만. STOP은 비가역이라 offset을 미리 기록하고 새 잡에 kafka_offsets 지정.
- 11-29 점심 Q5 🔺: PAUSE→ALTER→RESUME은 맞췄지만 STOP 비가역·새 잡 offset 직접 지정·미지정 시 유실을 빠뜨림(weak). 12-05 보충 Q8 정답(연속 1회).
- 12-05 저녁 Q6 ❌(두 번째): STOP한 잡을 RESUME으로 고름. 변형(점검 중 잠시 멈춤 → PAUSE→RESUME) ✅. 비유: PAUSE=consumer.pause(), STOP=group 삭제 후 auto.offset.reset=latest로 새 group.

## 6. CDC 미리보기 (S10으로)

**한 줄 정의**: Debezium JSON을 PK 테이블에 넣을 때 `COLUMNS`에서 `__op`를 매핑한다.

**동작 원리**
- `__op` 0 = upsert(c/u/r), 1 = delete(d). 미지정이면 전부 upsert.

**내가 헷갈렸던 점**
- `__op` 값: 연속 정답으로 12-05 weak 해제.

## 관련 노트

- [S7 적재 개요](s07-loading.md)
- [S10 PK 테이블 CDC](s10-pk-cdc-transform.md)
- [S11 CDC 생태계·트랜잭션](s11-cdc-ecosystem-transaction.md)
- [S1 아키텍처](s01-architecture.md)

## 출처

- https://docs.starrocks.io/docs/loading/RoutineLoad/
- https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/routine_load/CREATE_ROUTINE_LOAD/
- https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/routine_load/STOP_ROUTINE_LOAD/
