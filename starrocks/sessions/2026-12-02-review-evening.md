---
unit: review
slot: evening (예약 19:47 KST, 12-02)
topics: [S10-review(+0), S9-review(+1), S8-review(+3), S6-review(+7), S5-review(+7 지연), weak_points, watch, 12-01 저녁 미출제분]
---

# 12-02 저녁 복습

상태: 12-01 저녁 문제는 미참여로 안 풀림 → 그중 핵심을 오늘로 합침. 12-02 아침 S10은 4/6 채점 완료.
오늘 복습일: S10(+0), S9(+1), S8(+3), S6(+7). 지연 합류: S5(+7, 12-01).
문서: llms.txt 조회 시도 → 승인 창 미응답으로 실패(PROVENANCE_REQUIRED). 새 내용 없이 이전 조회분(4.1·최신)만 사용. pending_audit 유지. **[추론]** = 문서에 직접 없는 해석.

## 기억나요? (핵심 3줄)
- S10: PK 테이블은 적재 자체가 MERGE — __op 0=UPSERT·1=DELETE(미지정=전부 UPSERT), partial_update(row 기본/column은 대량 행의 몇 컬럼, Routine Load는 row만), merge_condition(비-PK 단조 컬럼, 들어온 값 ≥ 기존일 때만, DELETE엔 미적용).
- S9·S8: Pipe = 파일명+digest 추적·실패 파일만 RETRY FILE, 여러 트랜잭션으로 쪼갬 / Routine Load = DB 안 Kafka 컨슈머, PAUSE→ALTER→RESUME, STOP은 비가역.
- S6·S5: 테이블 설계 = 테이블 타입 → 파티션(시간) → 버킷 → 정렬 키(자주 거르는 컬럼 앞) / Bitmap은 =/IN/범위/IS NULL, LIKE·!= 불가.

## 문제 (11문항, 주관식 4)
- Q1 (객관식·weak partial mode) Kafka에서 실시간으로 users의 last_login만 계속 갱신(Routine Load). partial_update_mode는? A row(기본·Routine Load는 row만) B column C 둘 다 가능, column이 빠름 → **A**
- Q2 (주관식·weak merge_condition) merge_condition=updated_at을 켰다. 오래된 DELETE 이벤트(updated_at이 옛날)가 늦게 도착하면? 그리고 조건 컬럼으로 PK인 id를 쓰면? → 모범: DELETE엔 조건이 적용 안 됨 → 그대로 삭제(최신 행이 사라질 수 있음). 조건 컬럼은 PK가 아닌 컬럼이어야 함(배치당 하나). 요소 2개.
- Q3 (객관식·weak __op) Debezium op='r'(스냅샷 read) 메시지의 __op? A 0 B 1 → **A**
- Q4 (주관식·weak Pipe) cron + INSERT INTO ... FILES() 대신 Pipe를 쓰면 좋은 점 두 가지? "Pipe는 모아서 한 번에 커밋해 버전이 적다"는 맞나? → 모범: ① 파일명+digest 추적 → 중복 skip·새 파일 자동 감지 ② 실패 파일만 RETRY FILE. 오해 정정: 여러 트랜잭션으로 쪼갬(중간 결과 보임). 요소 3개, 2개 = 🔺.
- Q5 (객관식·S9) Pipe RUNNING인데 일부 데이터가 없다. A information_schema.pipe_files에서 LOAD_STATE·ERROR_MSG 확인 → 원인 수정 후 그 파일만 RETRY FILE B Pipe DROP 후 처음부터 C SHOW ROUTINE LOAD → **A**
- Q6 (주관식·weak STOP) PAUSE 대신 STOP을 실행했다. 끊김 없이 이어 받으려면? 빠뜨리면? → 모범: STOP 재개 불가 → 새 잡 + 파티션별 kafka_offsets 직접 지정(멈춘 지점). 미지정이면 최신부터 → 유실. 요소 3개.
- Q7 (객관식·watch 정정) Routine Load 태스크가 "그만 읽고 커밋"을 정하는 FE 설정 쌍? A max_routine_load_batch_size / routine_load_task_consume_second B max_batch_rows / max_error_number C desired_concurrent_number / max_batch_interval → **A**
- Q8 (주관식·weak 트레이드오프) Debezium → Kafka → StarRocks PK 테이블. Routine Load를 고를 때와 Flink를 고를 때 각각 치르는 대가 하나씩? → 모범: Routine Load = 변환 제한(COLUMNS·WHERE 수준, 조인·토픽 결합 불가). Flink = 별도 클러스터 운영(상태·checkpoint), exactly-once면 지연 ≈ checkpoint 간격. 요소 2개.
- Q9 (객관식·S6) 주문 로그(일 1억 행, 대부분 최근 7일 조회, WHERE shop_id = ?). 설계로 가장 맞는 것? A 일 단위 파티션(order_date) + 정렬 키 앞에 shop_id B 파티션 없이 정렬 키 order_id C 월 파티션 + 정렬 키 앞에 created_at 초 단위 → **A**
- Q10 (객관식·S5 watch Bitmap) Bitmap index로 가속 안 되는 조건? A city LIKE '%seoul%' B city = 'seoul' C city IN (...) → **A**
- Q11 (객관식·S1 watch CN) shared-data에서 CN 전부 재시작 직후 첫 쿼리가 느린 이유? A 로컬 캐시가 비어 오브젝트 스토리지에서 읽음(데이터는 무손실) B 데이터 복구 중 C FE 메타 재로딩 → **A**

## 내일 예고
S11 CDC·Kafka 생태계 연결 — Kafka Connect 커넥터 vs Routine Load vs Flink CDC, 그리고 SQL Transaction.

## 출처 (이전 조회분)
- https://docs.starrocks.io/docs/loading/Load_to_Primary_Key_tables.md
- https://docs.starrocks.io/docs/loading/Etl_in_loading.md
- https://docs.starrocks.io/docs/loading/RoutineLoad/
- https://docs.starrocks.io/docs/loading/objectstorage/s3/
- https://docs.starrocks.io/docs/loading/Flink-connector-starrocks/
- https://docs.starrocks.io/docs/table_design/indexes/Bitmap_index/
- https://docs.starrocks.io/docs/introduction/Architecture/

## 결과

- 미참여(12-03 아침 확인). 문제는 12-03 저녁 복습에 합침.
