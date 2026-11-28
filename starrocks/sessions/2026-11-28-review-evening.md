---
unit: review
slot: evening (예약 19:47 KST)
topics: [S8-compressed, S1-review(+7), S2-review(+7), S6-review(+3), S7-review(+1), weak_points, watch]
---

# 11-28 저녁 복습

S8 아침·점심 모두 미참여 → 시작에 S8(Routine Load) 핵심을 압축해 먼저 가르친다. next_unit은 S8 그대로(내일 아침 S8 재시도).
복습일: S1(+7), S2(+7), S6(+3), S7(+1). S3(+7)은 11-29.
문서: 이번 회차 조회 실패(llms.txt PROVENANCE_REQUIRED — 승인 창 미응답). Routine Load 기본값·버전 숫자는 **미검증**, 문항은 원리 수준만.

## 압축 강의 (S8)
1. **Routine Load = DB 안에 상주하는 Kafka 컨슈머 잡** — 잡 → FE가 태스크로 쪼개 BE/CN에 배정 → 태스크가 일정 시간·행 수만큼 읽고 한 트랜잭션으로 커밋(버전 1개) → 반복. Owl 비교: Snowflake Kafka Connector를 DB에 내장(Connect 클러스터 불필요).
2. **병렬도 상한 = 토픽 파티션 수** — 동시 태스크 ≈ min(살아 있는 BE/CN, 파티션 수, desired_concurrent_number, FE max_routine_load_task_concurrent_num). CCDAK: 컨슈머 > 파티션이면 남는 컨슈머 놀음.
3. **offset은 FE에 데이터 트랜잭션과 함께** — 원자적 → exactly-once. Kafka consumer group lag 도구로는 안 보일 수 있음 → SHOW ROUTINE LOAD. Kafka EOS의 sendOffsetsToTransaction과 같은 아이디어.
4. **운영** — 커밋 주기 짧게 = 지연↓ 버전↑(too many versions). 오류 행 초과 → 자동 PAUSED(ReasonOfStateChanged·ErrorLogUrls). 변경은 PAUSE → ALTER → RESUME, STOP은 비가역.

## 기억나요? (핵심 3줄)
- S1·S2: FE = 메타·플래닝(Leader/Follower 투표, Observer는 투표 없이 읽기 확장), BE = 저장+계산, CN = 계산만(stateless). shared-data(run_mode=shared_data)는 데이터가 오브젝트 스토리지에, CN 로컬은 캐시. 접속은 MySQL 프로토콜로 FE(9030).
- S6: 타입 → 파티션 → 버킷 → 정렬 키 → 인덱스. PK에 파티션·버킷 컬럼 포함 필수.
- S7: Stream Load = HTTP 동기(응답에 결과), INSERT 기본 엄격(enable_insert_strict), 재처리는 INSERT OVERWRITE + 파티션.

## 문제 (10문항, 주관식 3)
- Q1 (객관식·S8) 파티션 3, BE 5대, desired_concurrent_number=5 → 동시 태스크? A 3 B 5 C 15 → **A**
- Q2 (주관식·S8 판단) offset을 Kafka 컨슈머 그룹이 아니라 FE에 데이터 트랜잭션과 함께 저장하는 이유? 따로 저장하면? → 모범: 원자적 → exactly-once. 따로면 데이터 커밋 후 offset 전 장애 → 중복 / offset 먼저 후 데이터 실패 → 유실. 핵심: 원자성 + 중복/유실 시나리오 하나.
- Q3 (객관식·S8) 운영 중 잡의 컬럼 매핑 변경 순서? A PAUSE → ALTER → RESUME B STOP → ALTER → RESUME C 잡 DROP 후 재생성 → **A** (STOP 비가역)
- Q4 (주관식·S1 watch CN) shared-data에서 CN이 stateless라는 게 무슨 뜻? CN 전부 재시작되면 데이터는? 첫 쿼리가 느린 이유? → 모범: CN 로컬엔 원본 데이터 없음(오브젝트 스토리지가 원본, 로컬은 캐시) → 데이터 손실 없음. 캐시가 비어(cold) 첫 쿼리는 오브젝트 스토리지에서 읽어 느림. 핵심: 원본 위치 + 무손실 + 캐시 cold.
- Q5 (객관식·S1 watch Observer) FE Observer? A 메타 복제본으로 읽기 확장, 리더 선출 투표 안 함 B 데이터 tablet 저장 C 리더 장애 시 리더가 됨 → **A**
- Q6 (객관식·S2) 사용자 MySQL 클라이언트가 붙는 곳? A FE query_port(9030) B BE 8040 C CN 9050 → **A**
- Q7 (객관식·S7) Stream Load 성공 여부 확인? A HTTP 응답 JSON(동기) B SHOW LOAD로 나중에 C Kafka offset → **A**
- Q8 (객관식·weak __op) Debezium 'd' 이벤트 → __op? A 0 B 1 → **B**
- Q9 (주관식·S6 watch ZoneMap) 정렬 키 (dt, store_id), 일 파티션. `WHERE dt=? AND user_id=?`가 느림. 원인과 처방? → 모범: user_id가 블록마다 흩어져 min/max 범위가 넓어 ZoneMap skip 불가(정렬 키 prefix도 아님) → user_id bloom filter 인덱스, 또는 패턴에 맞게 정렬 키 조정. 핵심: 흩어짐/skip 불가 + 처방 하나.
- Q10 (객관식·S6) PK 테이블 PK에 반드시 포함? A 파티션·버킷 컬럼 B 정렬 키 컬럼 C 모든 NOT NULL 컬럼 → **A**

## 출처 (이전 조회분, 이번 회차 조회 실패)
- https://docs.starrocks.io/docs/loading/RoutineLoad/
- https://docs.starrocks.io/docs/introduction/Architecture/
- https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- https://docs.starrocks.io/docs/loading/StreamLoad/

## 결과
