---
unit: review
slot: evening (예약 19:47 KST, 11-30)
topics: [S9-compressed, S8-review(+1), S7-review(+3), S4-review(+7), S3-review(+7 지연), S1-review(+7 지연), S2-review(+7 지연), weak_points, watch]
---

# 11-30 저녁 복습

상태: 11-30 아침·점심(S9) 모두 "## 결과" 비어 있음 → graded=false, next_unit S9 유지(내일 아침 S9 재시도). 11-29 저녁 복습도 미참여.
그래서 이번 회차 시작에 S9 핵심을 한 줄로 압축해 먼저 보여 주고, 복습 문제 1개만 S9에서 낸다(S9는 아직 topics에 넣지 않음).
오늘 복습일: S8(+1, +0 놓침), S7(+3), S4(+7). 놓친 복습 합류: S3·S1·S2(+7, 11-28/29 미참여).
문서: 새로 조회하지 않음(사용자가 승인 창 부담을 말함). 11-26/27·11-29 점심·11-30 아침에 조회 성공한 4.1 문서 내용만 사용. [추론] 표시는 문서에 직접 없는 해석.

## 기억나요? (핵심 3줄 + S9 압축)
- S8: Routine Load = DB 안의 Kafka 컨슈머 잡. 동시 태스크 = min(살아 있는 BE 수, 파티션 수, desired_concurrent_number, FE max_routine_load_task_concurrent_num). 변경은 PAUSE → ALTER → RESUME, STOP은 되돌릴 수 없음.
- S7: 적재 1번 = 트랜잭션 1개 = 버전 1개. label로 멱등 재시도. 재실행 안전한 배치는 INSERT OVERWRITE + PARTITION.
- S3·S4: CDC는 Primary Key 테이블(쓰기 때 병합). 정렬 키 앞쪽 컬럼으로 거르는 쿼리만 ZoneMap·prefix index 효과가 크다. S1: CN = 계산만(stateless), Observer = 투표 없는 읽기 확장.
- (S9 압축) Broker Load = 파일 대량 1회, 잡 하나 = 트랜잭션 하나 / Pipe = 계속 쌓이는 파일, 파일명+digest로 중복 skip, 여러 트랜잭션이라 중간 결과 보임(v3.2+) / Flink 커넥터 = 기본 at-least-once, exactly-once는 checkpoint 때만 flush.

## 문제 (12문항, 주관식 4)
- Q1 (주관식·weak STOP) 새벽에 Routine Load 잡 설정을 바꾸려다 PAUSE 대신 STOP을 실행했다. 데이터 끊김 없이 이어 받으려면 어떻게 하나? 그 단계를 빠뜨리면? → 모범: STOP은 재개 불가(STOPPED 잡은 SHOW로 Progress도 못 봄) → 새 잡 생성 + 파티션별 시작 offset을 kafka_offsets로 직접 지정(멈춘 지점). 미지정 시 기본 OFFSET_END(최신)부터 → 그 사이 메시지 유실. 핵심 요소: 새 잡 / 파티션별 offset 지정 / 미지정 시 유실. 2개 = 🔺.
- Q2 (객관식·watch 정정) Routine Load 태스크가 "이제 그만 읽고 커밋"을 정하는 FE 설정 쌍? A max_routine_load_batch_size / routine_load_task_consume_second B max_batch_rows / max_error_number C desired_concurrent_number / max_batch_interval → **A** (max_batch_rows = 오류 검출 윈도우, max_batch_interval = 태스크 스케줄 간격)
- Q3 (객관식·S8) 기본 설정 잡에서 형식이 틀린 행 1개가 들어왔다. A 잡이 PAUSED B 그 행만 건너뜀 C 잡 CANCELLED → **A** (max_error_number 기본 0)
- Q4 (주관식·S7 판단) Airflow로 매일 dt 파티션 일 집계를 만들고, 실패하면 같은 날짜를 다시 돌린다. INSERT INTO vs INSERT OVERWRITE 중 무엇을 어떻게 쓰고 왜? 주의점 하나. → 모범: INSERT OVERWRITE ... PARTITION(그 날짜)(또는 dynamic_overwrite=true) → 그 파티션만 원자 교체 = 재실행해도 결과 동일(멱등). INSERT INTO는 재실행마다 중복. 주의: 파티션 미지정 기본 모드면 결과에 없는 다른 파티션이 비워짐. 핵심 요소: OVERWRITE + 파티션 지정 + 멱등 이유.
- Q5 (객관식·S7 label) Stream Load 재전송에 "Label Already Exists". A 같은 label 작업이 이미 성공/진행 중 → 상태만 확인 B 앞 작업 실패 → 새 label로 재전송 C 데이터 손상 → **A**
- Q6 (객관식·S4) events 테이블 정렬 키 (event_time, user_id). `WHERE user_id = 123` 쿼리가 거의 전체를 읽는다. 이유? A user_id 값이 데이터 블록마다 흩어져 ZoneMap(min/max)·prefix index로 블록을 못 거름 — 정렬 키 앞쪽 컬럼이 아니라서 B 버킷 수 부족 C 파티션이 너무 많아서 → **A**
- Q7 (주관식·S3 판단) Unique Key와 Primary Key 둘 다 "같은 키는 최신 값"인데 왜 PK 테이블 조회가 더 빠른가? 대가는? → 모범: Unique = merge-on-read(읽을 때 버전 병합, 필터 pushdown 제한). PK = merge-on-write(쓸 때 PK index로 옛 행 delete 표시 → 읽을 때 병합 없음). 대가: 쓰기 때 index 조회·메모리. 핵심 요소: 병합 시점 + 결과. 대가 누락은 보충.
- Q8 (객관식·S3/S6) PK 테이블을 dt로 파티셔닝하고 PRIMARY KEY(order_id)만 두면 생성 실패. 이유? A 파티션·버킷 컬럼은 PK에 포함돼야 함(키 유일성을 파티션 안에서만 보장하기 때문) B PK는 한 컬럼이면 안 됨 C dt가 DATE라서 → **A**
- Q9 (주관식·S1/S2 watch CN) shared-data에서 CN이 stateless라는 뜻? CN이 전부 재시작되면 데이터는? 직후 첫 쿼리가 느린 이유? → 모범: 원본은 오브젝트 스토리지, CN 로컬 디스크는 캐시뿐 → 재시작해도 무손실. 캐시가 비어(cold) 첫 쿼리는 오브젝트 스토리지에서 읽어 느림. 핵심 요소: 원본 위치 + 무손실 + cold cache.
- Q10 (객관식·S1 watch Observer) FE Observer? A 메타데이터 복제본으로 쿼리 처리 확장, 리더 선출 투표 X B tablet 저장 C 리더 장애 시 승격 → **A**
- Q11 (객관식·weak __op) Debezium op='d' → PK 테이블 __op? A 0 B 1 → **B** (0 = upsert)
- Q12 (객관식·S9 압축) Flink 커넥터 sink.semantic=exactly-once, checkpoint 5분. buffer-flush.interval-ms를 10초로 줄였는데 지연이 그대로. 왜? A exactly-once는 checkpoint 때만 flush — interval은 at-least-once에만 적용 B Kafka 파티션 부족 C compaction → **A**

## 출처 (이전 조회분)
- https://docs.starrocks.io/docs/loading/RoutineLoad/
- https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/routine_load/STOP_ROUTINE_LOAD/
- https://docs.starrocks.io/docs/loading/StreamLoad/
- https://docs.starrocks.io/docs/loading/InsertInto/
- https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- https://docs.starrocks.io/docs/table_design/indexes/Prefix_index_sort_key/
- https://docs.starrocks.io/docs/introduction/Architecture/
- https://docs.starrocks.io/docs/loading/Flink-connector-starrocks/

## 결과
