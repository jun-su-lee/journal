---
unit: review
slot: evening (예약 19:47 KST, 11-29)
topics: [S8-review(+0), S7-review(+1 지연), S6-review(+3 지연), S3-review(+7), S1-review(+7 지연), S2-review(+7 지연), weak_points, watch]
---

# 11-29 저녁 복습

S8 점심(6.5/7) 완료 → next_unit S9. 오늘 복습일: S8(+0), S3(+7). 놓친 복습 합류: S7(+1, 11-28 미참여), S6(+3, 11-28 미참여), S1·S2(+7, 11-28 미참여).
문서: 이번 회차는 새로 조회하지 않음. 11-29 점심(4.1, 사용자 승인 조회)과 11-26/27 조회로 검증된 사실만 사용. S8의 "offset을 FE에 저장"은 문서 근거 아님(구현 지식) → 문항에서 단정하지 않음.

## 기억나요? (핵심 3줄)
- S8: Routine Load = DB 안의 Kafka 컨슈머 잡. 동시 태스크 = min(살아 있는 BE 수, 파티션 수, desired_concurrent_number(기본 3), FE max_routine_load_task_concurrent_num(기본 5)). 변경은 PAUSE → ALTER → RESUME, STOP은 비가역.
- S7: 적재 1번 = 트랜잭션 1개 = 버전 1개. label로 멱등 재시도. INSERT OVERWRITE는 PARTITION을 지정(또는 dynamic_overwrite=true).
- S3·S6: CDC(upsert+delete)는 Primary Key 테이블(쓰기 시 병합), PK에 파티션·버킷 컬럼 포함 필수. S1: CN = 계산만(stateless), FE Observer = 투표 없는 읽기 확장.

## 문제 (12문항, 주관식 4)
- Q1 (주관식·weak STOP) 운영 중 Routine Load 잡을 PAUSE하려다 실수로 STOP했다. 끊김 없이 이어 받으려면 어떻게 해야 하고, 그걸 빠뜨리면 무슨 일이 생기나? → 모범: STOP은 재개 불가(STOPPED 상태는 SHOW로 조회도 안 됨) → 새 잡을 만들고 파티션별 시작 offset을 kafka_offsets로 직접 지정(멈춘 지점 = 이전에 확인한 Progress 기준). 미지정 시 최신 offset(OFFSET_END)부터 → 멈춘 사이 메시지 유실. 핵심 요소: 새 잡 + 파티션별 offset 지정 + 미지정 시 유실. 둘 = 🔺.
- Q2 (객관식·watch 정정) 태스크가 언제 끝나 커밋할지 정하는 FE 설정 쌍? A max_routine_load_batch_size / routine_load_task_consume_second B max_batch_rows / max_error_number C desired_concurrent_number / max_batch_interval → **A** (max_batch_rows는 오류 검출 윈도우, max_batch_interval은 태스크 사이 간격)
- Q3 (객관식·S8) 기본 설정 잡에서 JSON 필드 매핑이 틀린 행이 1개 나왔다. A 잡이 PAUSED B 그 행만 건너뛰고 계속 C 잡 CANCELLED → **A** (max_error_number 기본 0)
- Q4 (객관식·S8) 동시 태스크 수 상한에 들어가지 않는 것? A 토픽 파티션 수 B 살아 있는 BE 수 C desired_concurrent_number D 대상 테이블 버킷 수 → **D**
- Q5 (객관식·S7 label) Stream Load 재전송에 "Label Already Exists"가 왔다. 뜻? A 같은 label 작업이 이미 성공했거나 진행 중 → 상태 확인, 재적재 불필요 B 앞 작업 실패, 새 label로 다시 C 데이터 깨짐 → **A**
- Q6 (주관식·S7 판단) Airflow가 매일 일 파티션 집계 테이블을 만들고, 장애 시 같은 날짜를 다시 돌린다. INSERT INTO와 INSERT OVERWRITE 중 무엇을 어떻게 쓰고, 왜? 주의점 하나. → 모범: INSERT OVERWRITE ... PARTITION(그 날짜)(또는 dynamic_overwrite=true) → 재실행해도 그 파티션만 원자적 교체 = 멱등. INSERT INTO는 재실행 시 중복. 주의: 파티션 미지정 기본 모드면 결과에 없는 나머지 파티션이 비워짐. 핵심 요소: OVERWRITE + 파티션 지정 + 멱등/중복 이유. 주의점 누락 = 🔺 아님(보충).
- Q7 (객관식·S3/S6) MySQL orders를 Debezium으로 받는다. 주문 상태가 자주 바뀌고 취소 주문은 삭제된다. 테이블 타입? A Primary Key B Duplicate Key C Aggregate → **A**
- Q8 (주관식·S3 판단) Unique Key와 Primary Key 둘 다 "같은 키는 최신 값으로 대체"인데, 왜 PK 테이블이 조회에 더 빠른가? → 모범: Unique = merge-on-read(읽을 때 여러 버전을 병합해 최신 값 선택 → 병합 비용, 필터 pushdown 제한). PK = merge-on-write(쓸 때 PK index로 옛 행을 delete 표시 → 읽을 때 병합 없음, 필터·인덱스 그대로). 대가: 쓰기 시 index 조회 비용·메모리. 핵심 요소: 병합 시점(읽기 vs 쓰기) + 그 결과.
- Q9 (객관식·S3) Aggregate 테이블(pv SUM)에 같은 키로 pv=3, pv=5를 두 번 적재하고 바로 조회. A 8 B 두 행(3, 5) C 5 → **A** (compaction 전이라도 읽을 때 집계)
- Q10 (주관식·S1 watch CN, S2) shared-data(run_mode = shared_data)에서 CN이 stateless라는 게 무슨 뜻인가? CN이 전부 재시작되면 데이터는? 재시작 직후 첫 쿼리가 느린 이유는? → 모범: CN 로컬엔 원본이 없고 오브젝트 스토리지가 원본, 로컬 디스크는 캐시 → 재시작해도 데이터 손실 없음. 캐시가 비어(cold) 첫 쿼리는 오브젝트 스토리지에서 읽어 느림. 핵심 요소: 원본 위치 + 무손실 + cold cache.
- Q11 (객관식·S1 watch Observer) FE Observer? A 메타 복제본으로 읽기(쿼리) 확장, 리더 선출 투표 안 함 B tablet 데이터 저장 C 리더 장애 시 리더 승격 → **A**
- Q12 (객관식·weak __op) Debezium 'd'(delete) 이벤트 → PK 테이블 __op 값? A 0 B 1 → **B**

## 출처 (이전 조회분)
- https://docs.starrocks.io/docs/loading/RoutineLoad/
- https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/routine_load/CREATE_ROUTINE_LOAD/
- https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/routine_load/STOP_ROUTINE_LOAD/
- https://docs.starrocks.io/docs/loading/StreamLoad/
- https://docs.starrocks.io/docs/loading/InsertInto/
- https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- https://docs.starrocks.io/docs/introduction/Architecture/

## 결과
