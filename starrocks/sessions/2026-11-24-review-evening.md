---
unit: review
slot: evening (예약 19:47 KST)
topics: [S5-compressed, S1-architecture(+3), S2-deployment(+3), S4-partition-bucket-sortkey(+1), weak_points, watch]
---

# 11-24 저녁 복습

S5 점심 미참여(결과 비어 있음, graded=false) → 규칙대로 S5 인덱스 핵심을 압축해 먼저 가르친다. next_unit은 S5 유지.
복습일: S1(+3), S2(+3), S4(+1). S3는 +3이 11-25라 오늘 제외(weak/watch로만).
S1 첫 주관식 복습: Observer·CN 개념(작업 지시사항).

## 문서 확인 (이번엔 Bitmap 페이지 조회 성공, Bloom filter 페이지는 다시 실패)
Bitmap index 문서(Latest) 내용 → **아침·점심 설명 정정 필요**:
- 적합: 고카디널리티 컬럼, 또는 저카디널리티 컬럼 여러 개를 조합한 필터. 데이터의 999/1000 이상을 걸러낼 때 효과. 저카디널리티 단일 컬럼은 부적합.
- 가속 연산자: `=`, `[NOT] IN`, `>`, `>=`, `<`, `<=`, `IS NULL`. 가속 안 됨: `!=`, `[NOT] LIKE`. (아침·점심엔 "등치/IN 위주"라고만 함 → 범위도 가속됨으로 정정)
- 적응형 사용: (필터 값 개수 / 컬럼 카디널리티) < `bitmap_max_filter_ratio`/1000 일 때만 사용(be.conf, 기본 1, 1~1000).
- PK·Duplicate Key 테이블은 모든 컬럼, Aggregate·Unique Key 테이블은 key 컬럼만.
- 생성은 비동기(SHOW ALTER TABLE COLUMN), Profile `BitmapIndexFilterRows`.
- shared-data 지원·버전은 페이지에 없음 → 단정 안 함.

## 0. S5 압축 (먼저)
1. ZoneMap(자동): 블록별 min/max → 데이터가 그 컬럼 기준으로 모여 있어야 skip 가능(Parquet/Iceberg 통계, Snowflake micro-partition pruning과 같은 원리).
2. Bloom filter(`bloom_filter_columns`): "없다"는 확실, "있다"는 아마도 → 오탐이어도 결과는 정확, 읽기 비용만. 고카디널리티 `=`/`IN`.
3. Bitmap(`USING BITMAP`): 위 문서 정정 포함. N-gram BF(v3.2+): `LIKE '%kw%'`.
4. 인덱스는 적재 비용·저장 공간 → 쿼리 패턴 기준으로만.

## 기억나요? (핵심 3줄)
- S1: FE(메타·계획: Leader/Follower 투표, Observer 읽기 확장) / BE(데이터+연산) / CN(연산만, stateless). shared-data = 원본은 오브젝트 스토리지, CN 로컬은 캐시.
- S2: `run_mode = shared_data`(fe.conf, 기본 shared_nothing), Storage Volume(DROP 불가: 기본·참조 중·builtin, ALTER로 TYPE·LOCATIONS 불가). Stream Load는 FE 307 → BE/CN:8040 직접.
- S4: expression 파티션(행 값 → 없으면 생성), 보관 = 파티션 통째 삭제(`partition_live_number`), 정렬 키는 등치 필터 먼저, random bucketing은 Duplicate Key 전용.

## 문제 (12문항, 주관식 4)
- Q1 (주관식·S1 Observer) Observer FE가 무엇을 하고, Follower와 달리 무엇을 안 하는지, 언제 늘리는지.
  - 모범: Leader의 메타데이터를 복제받아 쿼리(계획·읽기) 요청을 처리해 읽기 동시성을 확장. 리더 선출 투표·메타데이터 쓰기 quorum에 참여하지 않음 → 늘려도 쓰기 지연·선출에 영향 없음. 쿼리 동시성이 높을 때 추가. 핵심 요소: 읽기 확장 + 투표/quorum 미참여 + 용도.
- Q2 (주관식·S1 CN) shared-data에서 CN이 stateless라는 뜻, CN이 전부 재시작되면 데이터는? 재시작 직후 첫 쿼리가 느린 이유.
  - 모범: 데이터 원본은 오브젝트 스토리지에 있고 CN 로컬 디스크는 캐시뿐 → 재시작해도 데이터 유실 없음. 캐시가 비어(cold) 첫 쿼리는 오브젝트 스토리지에서 원격으로 읽어 느림. 핵심 요소: 원본=오브젝트 스토리지 + 데이터 안전 + cold cache.
- Q3 (객관식·weak run_mode) shared-data로 띄우려면? A be.conf `storage_root_path` B fe.conf `run_mode = shared_data` C CREATE DATABASE 옵션 → **B**
- Q4 (주관식·weak Stream Load) FE:8030에 Stream Load를 보냈을 때 FE가 돌려주는 HTTP 상태 코드, 그 다음 클라이언트가 하는 일, curl에 인증을 유지하려고 붙이는 옵션.
  - 모범: 307 Temporary Redirect → 클라이언트가 리다이렉트된 BE/CN(:8040)에 데이터를 직접 다시 전송 → `--location-trusted`. 핵심 요소: 307 + 직접 전송 + 옵션.
- Q5 (객관식·weak DROP STORAGE VOLUME) DROP 가능한 것? A 기본 볼륨 B 어떤 DB·테이블도 참조하지 않는 사용자 볼륨 C builtin_storage_volume → **B**
- Q6 (주관식·weak 보관) 오래된 날짜 파티션을 자동으로 지우는 테이블 속성 키 이름(그리고 v3.5+의 새 방식 키).
  - 모범: `partition_live_number`, v3.5+ `partition_retention_condition`.
- Q7 (객관식·weak PK index) shared-data PK 테이블의 `persistent_index_type` 값? A LOCAL B CLOUD_NATIVE C MEMORY → **B** (LOCAL은 shared-nothing 로컬 디스크)
- Q8 (객관식·weak random bucketing) `DISTRIBUTED BY RANDOM`을 쓸 수 있는 테이블 타입? A Primary Key B Unique Key C Duplicate Key → **C**
- Q9 (객관식·weak expression) `date_trunc('day', dt)` expression 파티션 테이블에 처음 보는 날짜 행이 오면? A 적재 에러 B 그 날짜 파티션을 자동 생성하고 적재 C 기본 파티션에 들어감 → **B**
- Q10 (객관식·weak 정렬 키) 일 파티션 이벤트 테이블, 쿼리는 거의 `WHERE dt = ? AND user_id = ?`. 정렬 키? A (dt, user_id) B (user_id, ts) C (ts, user_id) → **B**
- Q11 (객관식·watch Storage Volume ALTER) ALTER STORAGE VOLUME으로 바꿀 수 **없는** 것? A 자격 증명 속성 B COMMENT C LOCATIONS(버킷 경로) → **C** (TYPE도 불가)
- Q12 (객관식·S5 bitmap 정정) 문서상 Bitmap index가 가속하지 **않는** 조건? A `IN` B `>=` C `LIKE` → **C**

## 출처
- https://docs.starrocks.io/docs/table_design/indexes/Bitmap_index.md (조회 성공)
- https://docs.starrocks.io/docs/table_design/indexes/Bloomfilter_index/ (조회 실패, 다음 회차 재확인)
- 이전 회차 출처: architecture, deploy_shared_data_manually, StreamLoad, expression_partitioning, bucketing, Prefix_index_sort_key, primary_key_table

## 결과
- 점수: **12/12** (graded=true). 사용자 요청("오늘 좀 귀찮아서 객관식으로")으로 Q1부터 전부 객관식으로 전환(주관식 0, 오늘만인지 지속인지는 언급 없음 → 다음 회차는 원래 규칙대로 주관식 섞음)
- S5 압축 → "다시 쉽게"(창고 비유로 재설명) → 질문: "1/1000 이하일 때만 이득? 아니라매" → 999/1000 걸러냄 = 1/1000 이하와 같은 말, 카디널리티 비율 규칙, 예전 '저카디널리티용' 설명과의 차이 설명 → 이해
- Q1 Observer(객관식) ✅ / Q2 CN cold cache ✅ / Q3 run_mode ✅ / Q4 Stream Load 307·직접 전송 ✅ / Q5 DROP STORAGE VOLUME ✅ / Q6 partition_live_number ✅ / Q7 CLOUD_NATIVE ✅ / Q8 random=Duplicate ✅ / Q9 expression 자동 생성 ✅ / Q10 정렬 키 (user_id, ts) ✅ / Q11 ALTER 불가 LOCATIONS ✅ / Q12 Bitmap LIKE 불가 ✅
- weak 제거(연속 2회): run_mode, DROP STORAGE VOLUME, expression 동작, 정렬 키 순서, random bucketing. watch 제거: Storage Volume ALTER
- 남은 weak: Stream Load·PK index·보관 키(오늘 객관식 정답 = 연속 1회, 키워드 회상은 주관식으로 재확인)
- 못 끝낸 개념: 없음. (정정: S5 아침 회차가 별도 세션에서 5.5/6으로 완료돼 next_unit=S6. S5 +0 복습으로 오늘 저녁 압축·Q12 반영.) 다음 회차에서 Bloom filter 문서 재확인
