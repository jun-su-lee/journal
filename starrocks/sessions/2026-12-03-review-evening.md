---
unit: review
slot: evening (예약 19:47 KST, 12-03)
topics: [S11-review(+0), S10-review(+1), 지연: S9(+1), S8(+3), S7(+3), S6(+7), S1(watch CN), weak_points, 12-02 저녁 미출제분]
---

# 12-03 저녁 복습

상태: 12-02 저녁 미참여 → 그 문제 중 핵심을 오늘로 합침. 12-03 아침 S11 3.5/5 채점 완료.
문서: llms.txt 조회 시도 → 승인 창 미응답으로 실패(PROVENANCE_REQUIRED). 새 내용 없이 이전 조회분만 사용 → 오늘은 '저녁 보충'(데이터 압축 등) 새 개념은 넣지 않음(문서 확인 없이 단정 금지). Flink 깊은 내용 제외(사용자 요청).

## 기억나요? (핵심 3줄)
- S11: Kafka connector = Connect sink, 내부는 Stream Load, at-least-once → PK upsert가 중복 흡수. SQL Transaction은 read-your-writes 없음(앞서 쓴 테이블 읽으면 에러)·쓰기 충돌 검사 없음.
- S10: PK 적재 = MERGE. __op 0=UPSERT·1=DELETE, partial_update(row 기본, column은 대량 행의 몇 컬럼, Routine Load는 row만), merge_condition(비-PK 컬럼, ≥일 때만, DELETE엔 미적용).
- S8·S9: Routine Load PAUSE→ALTER→RESUME, STOP 비가역 / Pipe = 파일명+digest 추적·RETRY FILE·여러 트랜잭션.

## 문제 (11문항, 주관식 4)
- Q1 (주관식·weak S11) Kafka connector가 at-least-once인 이유(어느 순간 장애가 나면 중복?)와 Routine Load는 어떤가? → 모범: Stream Load 커밋 후 Kafka offset 커밋 전 장애 → 재시작 시 같은 메시지 재전송 → 중복. Routine Load는 offset 진행을 적재 트랜잭션과 함께 StarRocks(FE)가 관리 → exactly-once. 요소 2개.
- Q2 (객관식·weak partial mode) Routine Load로 users의 last_login만 계속 갱신. partial_update_mode? A row B column C 둘 다, column이 빠름 → **A**
- Q3 (주관식·weak merge_condition) merge_condition=updated_at. 오래된 DELETE 이벤트가 늦게 도착하면? 조건 컬럼으로 PK id를 쓰면? → 모범: DELETE엔 조건 미적용 → 그대로 삭제(최신 행 소실 가능). 조건 컬럼은 비-PK(배치당 하나). 요소 2개.
- Q4 (객관식·weak __op) Debezium op='r'(스냅샷 read) → __op? A 0 B 1 → **A**
- Q5 (주관식·weak SQL Transaction) 트랜잭션 안에서 ① orders에 INSERT 후 같은 트랜잭션에서 SELECT COUNT(*) FROM orders 하면? ② 두 세션이 같은 행을 각각 UPDATE하고 둘 다 COMMIT하면? → 모범: ① 에러(read-your-writes 없음) ② 쓰기 충돌 검사 없음 → 둘 다 커밋, COMMIT 순서대로 반영(나중 커밋이 이김). 요소 2개.
- Q6 (주관식·weak Pipe) cron + INSERT INTO ... FILES() 대신 Pipe 좋은 점 두 가지? "Pipe는 모아서 한 번에 커밋해 버전이 적다" 맞나? → 모범: ① 파일명+digest 추적 → 중복 skip·새 파일 자동 감지 ② 실패 파일만 RETRY FILE. 오해: 여러 트랜잭션으로 쪼갬. 요소 3개.
- Q7 (객관식·weak STOP) STOP 후 새 Routine Load 잡을 kafka_offsets 없이 만들면? A 최신(OFFSET_END)부터 → 그 사이 유실 B 처음부터 → 중복 C 멈춘 지점 자동 이어받기 → **A**
- Q8 (객관식·watch 정정) Routine Load 태스크가 "그만 읽고 커밋"을 정하는 FE 설정 쌍? A max_routine_load_batch_size / routine_load_task_consume_second B max_batch_rows / max_error_number C desired_concurrent_number / max_batch_interval → **A**
- Q9 (객관식·S11) Flink CDC로 MySQL 동기화할 때 원본 DELETE가 반영되는 테이블? A PK 테이블만 B 모든 테이블 타입 C Duplicate Key에 삭제 플래그 행으로 → **A**
- Q10 (객관식·S6) 주문 로그(일 1억, 대부분 최근 7일, WHERE shop_id=?). A 일 파티션(order_date)+정렬 키 앞 shop_id B 파티션 없이 정렬 키 order_id C 월 파티션+정렬 키 앞 created_at(초) → **A**
- Q11 (객관식·S1 watch CN) shared-data에서 CN 전부 재시작 직후 첫 쿼리가 느린 이유? A 로컬 캐시가 비어 오브젝트 스토리지에서 읽음(데이터 무손실) B 데이터 복구 중 C FE 메타 재로딩 → **A**

## 내일 예고
S12 (curriculum.md 기준 다음 단원) 아침.

## 출처 (이전 조회분)
- https://docs.starrocks.io/docs/loading/kafka/Kafka-connector-starrocks.md
- https://docs.starrocks.io/docs/loading/SQL_transaction.md
- https://docs.starrocks.io/docs/loading/Flink_cdc_load.md
- https://docs.starrocks.io/docs/loading/Load_to_Primary_Key_tables.md
- https://docs.starrocks.io/docs/loading/RoutineLoad/
- https://docs.starrocks.io/docs/loading/objectstorage/s3/
- https://docs.starrocks.io/docs/introduction/Architecture/

## 결과

