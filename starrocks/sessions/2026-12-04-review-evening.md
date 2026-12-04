---
unit: review
slot: evening (예약 19:47 KST, 12-04)
topics: [S12 압축(아침 미참여), S11(+1), S9(+3), S7(+7), weak_points, 12-03 저녁 미출제분]
---

# 12-04 저녁 복습

상태: 12-03 저녁·12-04 아침(S12) 미참여 → 시작에 S12 핵심 압축(next_unit은 S12 유지, 내일 아침 다시). 12-03 저녁 문제 중 weak 위주를 오늘로 합침.
문서: llms.txt → unloading/loading 섹션 llms.txt → 개별 .md 조회 **성공**(strict_mode, Export, arrow_flight, unload_using_insert_into_files, loading_considerations, troubleshooting_loading).

## 문서로 확인·정정한 S12 사항 (아침 노트의 '확인 필요' 해소)
- EXPORT: 테이블/파티션 → **CSV**, 백그라운드 잡, `SHOW EXPORT WHERE queryid=...`, 몇십 GB 단위 권장, FE 재시작/리더 변경 시 잡 실패(재제출). 기본 타임아웃 2시간.
- INSERT INTO FILES: **v3.2+**, Parquet/ORC/CSV, S3·HDFS·MinIO, `partition_by`, `single`, 기본 파일당 최대 1GB(`target_max_file_size`).
- Arrow Flight SQL: **v3.5.1+**, 실행 엔진→클라이언트까지 컬럼형 유지(행 직렬화·역직렬화 없음), ADBC(Python/Java)·`jdbc:arrow-flight-sql`, fe.conf/be.conf `arrow_flight_port`(FE·BE 다른 포트). FE 프록시 모드 기본 on(8–10% 처리량 손해). 클라이언트에서 행으로 바꾸면 이득 사라짐.
- strict mode: 일반 기본 **false**(변환 실패·범위 초과 → NULL, NOT NULL 컬럼이면 오류). true → 그 행 필터, max_filter_ratio에 계산. **INSERT는 v3.4.0+부터 기본 true**(`enable_insert_strict`=true; v3.4 전엔 불량 행 하나에 INSERT 실패, v3.4+는 필터+상세 반환). Stream Load는 HTTP 헤더 `strict_mode`.
- 트러블슈팅: 작은 적재 잦음 → `information_schema.be_tablets`의 num_rowset > 100 → 적재 빈도 줄이기/compaction 스레드. 불량 행은 `information_schema.loads`의 `REJECTED_RECORD_PATH`·`TRACKING_SQL`·`ERROR_MSG`. (아침 노트의 "ErrorURL"은 Stream Load 응답 필드 — 이 페이지엔 없음)
- 고려사항: 노드 단위 적재 메모리 `load_process_max_memory_limit_bytes`(100GB)/`_percent`(30%) 중 작은 값, `insert_timeout` 기본 14400초, `max_running_txn_num_per_db` 기본 100, `label_keep_max_second` 3일.
- 목차 대조 메모: Unloading 섹션에 Flink/Spark connector로 **읽기**, Arrow Flight best practices 페이지 있음 → curriculum.md S12 확인 필요(내일 아침).

## 기억나요? (핵심 3줄)
- S12: 내보내기 = EXPORT(테이블 통째, CSV) vs INSERT INTO FILES(쿼리 결과, Parquet/ORC). strict mode off = 변환 실패 → NULL, on = 행 필터(+max_filter_ratio). INSERT는 v3.4+ 기본 on.
- S11: Kafka connector = Stream Load 기반, at-least-once. SQL Transaction은 read-your-writes 없음.
- S9·S10: Pipe = 파일 추적·RETRY FILE / __op 0 upsert, 1 delete / merge_condition은 DELETE에 미적용.

## 문제 (12문항, 주관식 4)
- Q1 (객관식·S12) Stream Load, strict_mode 지정 안 함, nullable INT 컬럼에 'abc' → A NULL로 적재 B 그 행 필터 C 잡 전체 실패 → **A** (기본 false)
- Q2 (주관식·S12) 동료: "strict mode 끄면 실패 안 나니 끄자." 위험과 대안? → 모범: 끄면 변환 실패 값이 조용히 NULL로 들어가 품질 문제가 숨는다. 대안: 불량 행 원인 확인(REJECTED_RECORD_PATH/ErrorURL) 후 원본·매핑 수정, 허용 가능한 소량이면 max_filter_ratio로. 요소 2개.
- Q3 (주관식·weak S11) Kafka connector가 at-least-once인 이유(어느 순간 장애?)와 Routine Load는? → 모범: Stream Load 커밋 후 offset 커밋 전 장애 → 재전송 → 중복(PK upsert가 흡수). Routine Load는 offset을 적재 트랜잭션과 함께 FE가 관리 → exactly-once. 요소 2개.
- Q4 (객관식·weak SQL Transaction) 한 트랜잭션에서 orders INSERT 후 같은 트랜잭션에서 SELECT COUNT(*) FROM orders → A 에러 B 옛값으로 계산 C 새 값 포함 → **A**
- Q5 (주관식·weak Pipe) cron + INSERT INTO ... FILES() 대신 Pipe의 장점 두 가지? "Pipe는 모아서 한 번에 커밋해 버전이 적다"는 맞나? → 모범: ① 파일명+digest 추적 → 중복 skip·새 파일 자동 감지 ② 실패 파일만 RETRY FILE. 오해: 큰 적재를 여러 트랜잭션으로 쪼갬. 요소 3개.
- Q6 (객관식·weak 도구 선택) Debezium 토픽 1개를 PK 테이블에 그대로 upsert, 컬럼 매핑·간단한 함수만, 운영 부담 최소 → A Routine Load B Flink 잡 C Spark 배치 → **A** (Flink는 클러스터 운영 부담, 변환이 복잡할 때)
- Q7 (객관식·weak __op) Debezium op='d' → __op? A 0 B 1 → **B**
- Q8 (주관식·weak merge_condition) merge_condition=updated_at. 오래된 DELETE 이벤트가 늦게 오면? 조건 컬럼으로 PK id를 쓰면? → 모범: DELETE엔 조건 미적용 → 그대로 삭제(최신 행 소실 가능). 조건 컬럼은 비-PK·배치당 하나. 요소 2개.
- Q9 (객관식·weak partial mode) Routine Load로 last_login만 계속 갱신, partial_update_mode → A row B column C 둘 다 가능 → **A**
- Q10 (객관식·S7 +7) 성공한 Stream Load와 같은 label로 다시 보내면 → A Label Already Exists로 거부(멱등) B 덮어씀 C 새 버전으로 추가 → **A**
- Q11 (객관식·weak STOP) STOP 후 새 Routine Load 잡을 kafka_offsets 없이 → A 최신(OFFSET_END)부터 → 그 사이 유실 B 처음부터 → 중복 C 자동 이어받기 → **A**
- Q12 (객관식·S12 트러블슈팅) 초당 수백 번 작은 INSERT, tablet의 num_rowset이 수백 → A 모아서 적재 빈도 줄이기 B 버킷 수 늘리기 C strict mode 끄기 → **A**

## 내일 예고
S12 아침 재시도(내보내기·Arrow Flight·strict mode·JSON·적재 고려사항) — 오늘 문서 확인분 사용.

## 출처
- https://docs.starrocks.io/docs/loading/strict_mode.md
- https://docs.starrocks.io/docs/unloading/Export.md
- https://docs.starrocks.io/docs/unloading/unload_using_insert_into_files.md
- https://docs.starrocks.io/docs/unloading/arrow_flight.md
- https://docs.starrocks.io/docs/loading/loading_introduction/loading_considerations.md
- https://docs.starrocks.io/docs/loading/loading_introduction/troubleshooting_loading.md
- (이전 조회분) Kafka-connector-starrocks.md, SQL_transaction.md, Load_to_Primary_Key_tables.md, RoutineLoad, Pipe

## 결과
