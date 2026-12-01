---
unit: review
slot: evening (예약 19:47 KST, 12-01)
topics: [S9-lunch-compressed, S9-review(+0), S8-review(+1 지연), S7-review(+3 지연), S5-review(+7), S4-review(+7 지연), S1-review(+7 지연), weak_points, watch]
---

# 12-01 저녁 복습

상태: 12-01 점심(S9 실습) "## 결과" 비어 있음 → graded=false. 시작에 점심 핵심(함정 4개)을 압축해 먼저 보여 준다.
오늘 복습일: S9(+0), S5(+7). 놓친 복습 합류: S8(+0/+1), S7(+3), S4(+7), S1(+7) — 11-28~11-30 저녁 미참여분. S2·S3·S6은 다음 회차로 미룸(12-02 S6 +7).
문서: 새로 조회하지 않음(승인 창 부담). 11-29 점심·11-30 아침 등 이전 조회 성공분(4.1)만 사용. **[추론]** = 문서에 직접 없는 해석.

## 기억나요? (핵심 3줄 + 점심 압축)
- S9: Broker Load = 파일 대량 1회, 잡 하나 = 트랜잭션 하나(전부 성공/전부 실패) / Pipe = 계속 쌓이는 파일, 파일명+digest로 넣은 파일 추적, 여러 트랜잭션으로 쪼개 적재(중간 결과 보임), 실패 파일만 RETRY FILE / Flink = 기본 at-least-once, exactly-once는 checkpoint 때만 flush.
- S8: Routine Load = DB 안의 Kafka 컨슈머 잡. 동시 태스크 = min(BE 수, 파티션 수, desired_concurrent_number, FE max). 설정 변경은 PAUSE → ALTER → RESUME, STOP은 되돌릴 수 없음.
- S7·S5: 적재 1번 = 트랜잭션 1개 = 버전 1개, 재실행 안전한 배치는 INSERT OVERWRITE + PARTITION. Bitmap index는 =/IN/범위 가속, LIKE/!=는 못 함.
- (점심 압축 — 함정 4개) ① 같은 이름으로 내용만 바꿔 재업로드 → digest가 달라 새 파일로 재적재(append 테이블이면 중복)[추론] ② Flink 잡 여러 개가 같은 sink.label-prefix(문서: 유일해야 함) ③ Broker Load 병렬도 = min(데이터량/64MB, load_parallel_instance_num(기본 1) × BE 수) ④ exactly-once 지연 줄이려 checkpoint를 너무 짧게 → 트랜잭션·버전 증가[추론].

## 문제 (11문항, 주관식 4)
- Q1 (주관식·weak Pipe) S3에 5분마다 Parquet. cron + INSERT INTO ... FILES() 대신 Pipe를 쓰면 좋은 점 두 가지? 그리고 "Pipe는 파일을 모아 한 번에 커밋해서 버전이 적다"는 맞나? → 모범: ① 파일명+digest(ETag)로 넣은 파일 추적 → 중복 skip·새 파일 자동 감지(AUTO_INGEST) ② 실패 파일만 RETRY FILE(부분 실패에 강함). "버전 적다"는 틀림 — 큰 적재를 여러 트랜잭션으로 쪼개므로 오히려 중간 결과가 보이고 순서 보장 X. 요소 3개(추적 / 실패 파일 재시도 / 오해 정정). 2개 = 🔺.
- Q2 (객관식·S9) Pipe가 RUNNING인데 일부 데이터가 없다. 다음 행동? A information_schema.pipe_files에서 LOAD_STATE·ERROR_MSG 확인 → 원인 고치고 그 파일만 RETRY FILE B Pipe DROP 후 처음부터 재적재 C SHOW ROUTINE LOAD 확인 → **A** (B는 이미 넣은 파일까지 다시 → 중복 위험, C는 다른 기능)
- Q3 (주관식·weak 트레이드오프) Debezium → Kafka → StarRocks PK 테이블. Routine Load를 고를 때와 Flink를 고를 때, 각각 치르는 대가 하나씩? → 모범: Routine Load 대가 = 변환 제한(COLUMNS·WHERE 수준, 조인·여러 토픽 결합 불가), 토픽→테이블 1:1. Flink 대가 = 별도 클러스터 운영(상태·checkpoint·버전 관리), exactly-once면 지연 ≈ checkpoint 간격. 요소 2개. 하나 = 🔺.
- Q4 (객관식·S9 점심) BE 4대, Broker Load 1TB가 너무 느리다. 병렬도와 직접 관련된 설정? A load_parallel_instance_num B desired_concurrent_number C sink.buffer-flush.max-bytes → **A** (B = Routine Load, C = Flink 커넥터)
- Q5 (주관식·weak STOP) 새벽에 Routine Load 설정을 바꾸려다 PAUSE 대신 STOP을 실행했다. 끊김 없이 이어 받으려면? 그 단계를 빠뜨리면? → 모범: STOP은 재개 불가(STOPPED 잡은 SHOW로 Progress도 못 봄) → 새 잡 생성 + 파티션별 시작 offset을 kafka_offsets로 직접 지정(멈춘 지점, 미리 기록해 둔 값). 미지정 시 최신 offset(OFFSET_END)부터 → 그 사이 메시지 유실. 요소 3개(새 잡 / 파티션별 offset 지정 / 미지정 시 유실). 2개 = 🔺.
- Q6 (객관식·watch 정정) Routine Load 태스크가 "그만 읽고 커밋"을 정하는 FE 설정 쌍? A max_routine_load_batch_size / routine_load_task_consume_second B max_batch_rows / max_error_number C desired_concurrent_number / max_batch_interval → **A** (max_batch_rows = 오류 검출 윈도우, max_batch_interval = 태스크 스케줄 간격)
- Q7 (객관식·weak __op) Debezium op='u'(update) 메시지를 PK 테이블에 넣을 때 __op 값? A 0 B 1 → **A** (0 = upsert, 1 = delete)
- Q8 (객관식·S7) Airflow 일 배치가 실패하면 같은 날짜를 다시 돌린다. 재실행해도 결과가 같게 하려면? A INSERT OVERWRITE ... PARTITION(그 날짜) B INSERT INTO 반복 C Stream Load에 매번 새 label → **A** (그 파티션만 원자 교체 = 멱등. B·C는 재실행마다 중복)
- Q9 (객관식·S5 watch Bitmap) Bitmap index로 가속되지 않는 조건? A city LIKE '%seoul%' B city = 'seoul' C city IN ('seoul','busan') → **A** (=/IN/범위/IS NULL 가속, LIKE·!=는 불가)
- Q10 (주관식·S1 watch CN) shared-data에서 CN(Compute Node)이 stateless라는 게 무슨 뜻? CN이 전부 재시작되면 데이터는? 직후 첫 쿼리가 느린 이유? → 모범: 원본은 오브젝트 스토리지, CN 로컬 디스크는 캐시뿐 → 재시작해도 무손실. 캐시가 비어(cold) 첫 쿼리는 오브젝트 스토리지에서 읽어 느림. 요소 3개.
- Q11 (객관식·S4) 정렬 키 (event_time, user_id). `WHERE user_id = 123`이 거의 전체를 읽는다. 이유? A user_id 값이 블록마다 흩어져 ZoneMap(min/max)·prefix index로 블록을 못 거름 — 정렬 키 앞쪽 컬럼이 아님 B 버킷 수 부족 C 파티션이 너무 많음 → **A**

## 내일 예고
S10 Primary Key 테이블로 CDC — upsert·delete(__op), partial update, 조건부 업데이트(merge_condition).

## 출처 (이전 조회분, 4.1)
- https://docs.starrocks.io/docs/loading/BrokerLoad/
- https://docs.starrocks.io/docs/loading/objectstorage/s3/
- https://docs.starrocks.io/docs/loading/Flink-connector-starrocks/
- https://docs.starrocks.io/docs/loading/RoutineLoad/
- https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/routine_load/STOP_ROUTINE_LOAD/
- https://docs.starrocks.io/docs/loading/InsertInto/
- https://docs.starrocks.io/docs/table_design/indexes/Bitmap_index/
- https://docs.starrocks.io/docs/table_design/indexes/Prefix_index_sort_key/
- https://docs.starrocks.io/docs/introduction/Architecture/

## 결과
