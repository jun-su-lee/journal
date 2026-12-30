# 2026-12-31 아침 · 밀린 복습 16 + 오늘 예정 2 + S18 자료 5(미완료)

- 학습자료(12-17 생성, pending 0/5): https://jun-su-lee.github.io/journal/starrocks/lessons/S18-storage-hierarchy/
- 밀린 복습 단원 14개 → 0-1 규칙대로 새 자료 없음(next_unit S18 그대로). pending S18은 0-2 게이트라 같은 링크로 이어 감
- 문서 조회: 없음(새 자료 없음)
- 12-17 저녁부터 미응답(12-30 회차 기록 없음) → 12-29 아침 문항 이월 + 오늘 예정 S9 +30 문항(Q17) 추가
- 순서: 복습 17(Q1~Q17) → 자료 5(Q18~Q22). 팝업 4·4·4·4·4·2

## 복습 대상 (0-1, schedule() 기준, TODAY=12-31)
- 밀린: S1 +30(12-21), S2 +30(12-21), S3 +30(12-22), S4 +30(12-23), S5 +30(12-24), S6 +30(12-25), S7 +30(12-27), S8 +30(12-29), S11 +14(12-17), S12 +14(12-19), S13 +14(12-20), S14 +14(12-23), S15 +14(12-25), S16a +14(12-27), S16b +14(12-29), S17 +7(12-24)
- 오늘 예정: S9 +30, S17 +14
- (참고) S9·S10 +1(12-02·12-03)은 이전 회차와 같이 집계에서 뺌 — 이후 단계 복습 이력 있음
- weak: S16b 신선도(checked), S16b Rollup, S17 partition_refresh_number

## 문제
| # | 구분 | 난이도 근거 | 문제 요지 | 보기 | 정답 |
|---|---|---|---|---|---|
| Q1 | 복습 S1·S2 | 밀린 +30, 복습 4회 → 시나리오 | shared-data CN 2→6대 확장 시 일어나는 일 | A Tablet 데이터를 새 CN으로 복사·재분배 / B 데이터는 오브젝트 스토리지에 그대로, Tablet 담당만 바뀌어 빠르게 확장(새 CN 캐시가 비어 첫 쿼리 느릴 수 있음) / C FE Follower도 같은 수로 늘려야 CN이 붙음 / 모름 | B |
| Q2 | 복습 S3 | 밀린 +30, 복습 5회 → 면접형 | 최신 값 유지에 Unique Key/Aggregate(REPLACE) 대신 PK 테이블을 고르는 이유 | A 쓸 때 옛 행 delete 표시+새 행(merge-on-write) → 읽을 때 병합 없음, 푸시다운 잘 됨 / B PK 테이블은 읽을 때만 버전 병합해 적재가 빠름 / C Unique Key는 정렬 키를 못 가져서 / 모름 | A |
| Q3 | 복습 S4 | 밀린 +30, 복습 5회 → 설계 판단 | Duplicate Key 로그 테이블, user_id 해시 버킷인데 헤비 유저로 일부 Tablet만 비대, 버킷 키를 조인·필터에 안 씀 | A 버킷 수만 늘림 / B 파티션을 시간 단위로 더 잘게 / C 고르게 분포하는 키(복합 키)로 바꾸거나 Random bucketing으로 전환 / 모름 | C |
| Q4 | 복습 S5 | 밀린 +30, 복습 5회 → 설계 판단 | 정렬 키 (dt, user_id, event_type), WHERE user_id = 42만 → prefix index? | A 예, 위치 무관 / B user_id가 36바이트 넘어 항상 무시 / C 아니오, 정렬 키 앞쪽부터 맞아야 효과 / 모름 | C |
| Q5 | 복습 S6 | 밀린 +30, 복습 4회, 정정 이력 → 설계 판단 | 운영 중 PK 테이블(PK=order_id): 정렬 키를 (store_id, dt)로, PK를 (order_id, dt)로 바꾸고 싶다 | A 정렬 키는 ALTER TABLE … ORDER BY로 가능, PK는 못 바꿔 새 테이블+INSERT SELECT / B 둘 다 ALTER로 가능 / C 둘 다 재생성 필요 / 모름 | A |
| Q6 | 복습 S7 | 밀린 +30, 복습 4회 → 시나리오 | Airflow가 Stream Load 응답을 못 받고 타임아웃 → 재시도. 중복 없이 하려면 | A 새 label로 재전송(StarRocks가 내용 해시로 중복 제거) / B 같은 결정적 label로 재전송(이미 성공했으면 Label Already Exists로 거부, 실패했으면 정상 적재) / C 같은 label로 재전송하면 이전 적재를 덮어씀 / 모름 | B |
| Q7 | 복습 S11 | 밀린 +14, 복습 3회 → 구분형 | Debezium→MSK, Protobuf, unwrap, 토픽 30개 → PK 테이블 | A Kafka Connect 싱크 / B Spark Load / C Routine Load / 모름 | A |
| Q8 | 복습 S12 | 밀린 +14, 복습 5회 → 설계 판단 | 조인 결과를 dt별 디렉터리 Parquet로 S3에 | A EXPORT / B INSERT INTO FILES(format=parquet, partition_by=dt) / C Arrow Flight SQL로 받아 클라이언트 저장 / 모름 | B |
| Q9 | 복습 S13 | 밀린 +14, 복습 4회 → 시나리오 | Flink 커넥터 bounded 읽기 중 BE 장애로 실패 | A 마지막 checkpoint부터 재개 / B 트랜잭션 exactly-once로 이어 읽음 / C checkpoint 미지원 → 처음부터 다시 / 모름 | C |
| Q10 | 복습 S14 | 밀린 +14, 복습 5회 → 시나리오 | EXPLAIN cardinality 추정이 크게 틀리고 큰 테이블이 Build 쪽. 첫 조치 | A ANALYZE TABLE로 통계(필요하면 FULL·히스토그램) 수집 후 다시 EXPLAIN / B 조인 힌트로 순서 고정 / C enable_profile만 켜고 다시 실행 / 모름 | A |
| Q11 | 복습 S15 | 밀린 +14, 복습 3회 → 구분형 | JoinRuntimeFilterEvaluate≈0, 큰 쪽 전체 스캔 원인 | A Build 쪽이 너무 작음 / B enable_global_runtime_filter 기본 false / C 조인 양쪽 컬럼 타입 다름(INT vs VARCHAR) / 모름 | C |
| Q12 | 복습 S16a | 밀린 +14, 복습 2회 → 구분형 | Iceberg 기반 비동기 MV를 1시간마다 | A ON_CHANGE / B REFRESH ASYNC … EVERY(SCHEDULE) / C 동기 MV / 모름 | B |
| Q13 | 복습 S16b | 오늘 +14·weak → 객관식 | checked·staleness 없음, 새로고침 뒤 원본 적재, 쿼리 | A MV 탈락→원본 실행 / B MV 그대로 / C 쿼리가 새로고침 먼저 / 모름 | A |
| Q14 | 복습 S16b | weak Rollup → 객관식 | (dt,store)별 MV로 dt별 평균·고유 사용자 수 | A AVG, MAX / B AVG, COUNT(DISTINCT) / C SUM+COUNT, bitmap_union(to_bitmap) / 모름 | C |
| Q15 | 복습 S17 | 밀린 +7·weak → 객관식 | 365 파티션 변경, partition_refresh_number=10 | A 10개만, 나머지 버림 / B 10개씩 배치로 차례로 전부 / C 10개 태스크 동시 / 모름 | B |
| Q16 | 복습 S8 | 밀린 +30, 복습 6회, 커밋 조건 정정 이력 → 구분형 | Routine Load 태스크가 커밋되는 조건 | A max_batch_rows 행 수 도달 / B max_error_number 도달 / C max_routine_load_batch_size(크기) 또는 routine_load_task_consume_second(시간) 중 먼저 도달 / 모름 | C |
| Q17 | 복습 S9 | 오늘 +30, 복습 4회 → 시나리오 | S3 prefix에 매시간 Parquet 파일이 추가됨. 새 파일만 자동 적재, 이미 적재한 파일은 다시 적재 안 하려면 | A Pipe(AUTO_INGEST) — 파일 이름+digest로 적재 이력 추적 / B Broker Load를 cron으로 같은 경로에 반복 실행 / C Routine Load로 S3 경로 구독 / 모름 | A |
| Q18 | 자료 S18 §1 | 신규 | 행이 담기는 계층 순서 | A Table→Tablet→Partition→Segment→Rowset / B Table→Partition→Tablet→Replica→Rowset→Segment / C Table→Partition→Rowset→Tablet→Segment / 모름 | B |
| Q19 | 자료 S18 §2 | 신규 | FE 메타데이터에 없는 것 | A Segment 파일 목록 / B Tablet의 visible version / C Replica가 어느 BE에 있는지 / 모름 | A |
| Q20 | 자료 S18 §3 | 신규 | 적재 1회가 Tablet마다 만드는 것 | A 새 Tablet 1개 / B 크기 무관 Segment 정확히 1개 / C Rowset 1개(Segment 1개 이상) / 모름 | C |
| Q21 | 자료 S18 §3(소스 기준) | 신규 | shared-nothing BE의 Tablet 메타 저장 위치 | A 같은 디스크 storage_root_path/meta의 RocksDB / B Tablet 폴더 안 JSON 파일 / C FE에만 / 모름 | A |
| Q22 | 자료 S18 §4 | 신규 | WHERE _tablet_id_ = 123 | A 그 Tablet만 읽어 스캔량 감소 / B 스캔하면서 평가, 읽는 Tablet 수 그대로 / C virtual column은 WHERE에 못 씀 / 모름 | B |

## 해설
- (12-29 원문) Q16: 태스크는 크기(max_routine_load_batch_size) 또는 소비 시간(routine_load_task_consume_second) 중 먼저 닿는 쪽에서 커밋. max_batch_rows는 오류 검출 윈도우(그 행 수 안에서 max_error_number를 넘으면 잡이 PAUSED), 커밋 조건이 아님(11-29 정정 사항).
- Q1~Q15: 2026-12-28 아침 노트 해설과 같음(보기 순서만 바뀜).
- Q17: Pipe는 대상 경로의 파일을 이름+digest(내용 식별값)로 기록해 새 파일·바뀐 파일만 적재, 같은 파일은 건너뜀. Broker Load 반복은 이미 적재한 파일도 다시 읽어 중복(라벨만 다르면 막지 못함). Routine Load는 Kafka·Pulsar 같은 스트림 전용, S3 경로 구독 불가.
- Q18~Q22: 학습자료 1~4절(2026-12-17-S18-morning.md 해설과 같음).

## 출처
- [Pipe](https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/pipe/CREATE_PIPE/) · [Pipe 개요](https://docs.starrocks.io/docs/loading/pipe/)
- [Routine Load](https://docs.starrocks.io/docs/loading/RoutineLoad/)
- [Loading overview (label·원자성)](https://docs.starrocks.io/docs/loading/Loading_intro/)
- 나머지는 12-17~12-28 아침 노트와 같음

## 결과
