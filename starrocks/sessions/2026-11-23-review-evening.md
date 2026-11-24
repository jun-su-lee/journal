---
unit: review (S3 +1일, S4 +0일) + S4 점심 미진행분 압축
slot: evening (예약 19:47 KST)
topics: [S4-lunch-compressed, S3-table-types, S4-partition-bucket-sortkey]
review_of: [S3-table-types, S4-partition-bucket-sortkey]
weak_points: [expression partitioning, 보관=파티션 삭제, 정렬 키 순서, run_mode 기본값, DROP STORAGE VOLUME, Stream Load 307, PK index 설정]
---

# 저녁 복습 — S4 점심 압축 + S3(+1일)·S4(+0일) + 약점

S4 점심(14:47)은 사용자 미참여(graded=false) → 규칙대로 그 핵심을 압축해 먼저 가르친다.
새 개념 없음. 문서는 11-22~23 회차에서 읽은 본문 노트 기준(Latest-4.1).
S1·S2 다음 복습일은 11-24(+3일).

## 0. 점심 압축 (먼저 설명)
1. **보관 기간 = 파티션 통째로 지우기** — 날짜 expression 파티션 + `partition_live_number = N`(최근 N개 파티션만 유지), v3.5+ `partition_retention_condition`. `DELETE WHERE dt < ...`는 행 단위 삭제 표시 → compaction이 치워야 함. 파티션 DROP은 메타데이터 수준이라 빠르고 깔끔. (Iceberg: 파티션 경계에 맞는 delete = metadata-only delete와 같은 원리)
2. **small tablet 함정** — 시간 파티션 × 버킷 32 = 하루 768 tablet, 하루 500MB면 tablet당 1MB 미만 → 메타데이터·스케줄·compaction 부담. 가이드: tablet 1~10GB(shared-data v4.1+ 10~50GB), 버킷 수 ≈ 파티션 원본 ÷ 약 10GB.
3. **버킷 skew** — 몇 tablet만 거대 → 그 스캔이 long tail. 대응: 고르게 분포하는 고카디널리티 키(BE 수의 1000배 이상)/복합 키(최대 3)/Duplicate면 random(+`bucket_size`). 같은 키로 버킷 수만 늘리면 hot key는 여전히 한 버킷.
4. **정렬 키 순서** — 일 파티션이면 파티션 pruning이 dt를 해결 → 파티션 안 dt는 거의 상수 → 첫 정렬 컬럼으로 두면 prefix index가 블록을 못 좁힘. 등치 필터 컬럼(store_id)을 앞에. 확인: Query Profile `ShortKeyFilterRows`.

## 기억나요? (핵심 3줄)
1. 테이블 타입: Duplicate(그대로) / Aggregate(쿼리 때 남은 버전 집계) / Unique(읽을 때 최신 선택, merge-on-read) / PK(쓸 때 index로 delete+insert — 읽기 빠름, 쓰기·index 비용).
2. 파티션 = 관리·pruning 단위(보통 날짜, expression 권장), 버킷 = 파티션 안 분산·병렬 단위(hash 또는 Duplicate 전용 random), 파티션×버킷 = tablet.
3. 정렬 키 = tablet 안 정렬 순서 → prefix index(36바이트·3컬럼·VARCHAR는 맨 끝 한 번), 자주 거는 등치 필터를 앞에.

## 문제 (10문항, 주관식 4)
- Q1 (객관식·weak expression) 적재가 에러 나는 경우는? A `date_trunc('day', dt)` expression 파티션 테이블에 처음 보는 날짜 행 B dynamic partitioning 테이블에 파티션이 아직/이미 없는 날짜 행 C 둘 다 → **B**. expression은 행 값으로 파티션 이름 계산 → 없으면 생성. dynamic은 주기적으로 미리 만들 뿐.
- Q2 (주관식·weak 보관) 이벤트 로그 180일 보관. 매일 `DELETE WHERE dt < 오늘-180` 배치 대신 무엇을, 왜, 속성 키 이름.
  - 모범: 날짜 expression 파티션 + `partition_live_number = 180`(v3.5+ `partition_retention_condition`) → 오래된 파티션 통째 삭제. 이유: 메타데이터 수준이라 빠름, 행 단위 delete 표시·compaction 부담 없음, 배치 관리 불필요. 핵심 요소: 파티션 단위 삭제 + 이유 + 키 이름.
- Q3 (객관식·small tablet) `date_trunc('hour', ts)` + BUCKETS 32, 하루 원본 약 500MB. 가장 큰 문제? A pruning 불가 B small tablet 폭증(하루 768개, 각 1MB 미만) C skew → **B**. 대안: 일 파티션 + 버킷 1~2(또는 자동).
- Q4 (주관식·weak 정렬 키) 일 파티션 주문 테이블, 쿼리는 거의 `WHERE dt = 어제 AND store_id = ?`. 정렬 키 (dt, store_id) vs (store_id, ts) 중 무엇, 이유.
  - 모범: (store_id, ts). dt는 파티션 pruning이 해결, 파티션 안에선 거의 상수라 첫 정렬 컬럼으로 블록을 못 좁힘. store_id가 앞이면 prefix index가 그 store 블록으로 바로 좁힘. 핵심 요소: 파티션이 날짜 해결 + 등치 필터를 앞에.
- Q5 (객관식·skew) Duplicate Key 클릭 로그 `HASH(campaign_id)` 8버킷, tablet 2개가 10배 큼. 대응으로 **효과 없는** 것? A random bucketing B 고르게 분포하는 고카디널리티 키(또는 복합 키)로 변경 C 같은 campaign_id 키로 BUCKETS만 32로 → **C**. hot campaign_id는 해시상 여전히 한 버킷.
- Q6 (객관식·S3) 같은 CDC 데이터를 Unique Key vs PK 테이블에 넣고 값 컬럼 조건(`WHERE status = 'PAID'`)으로 조회. Unique Key가 느릴 수 있는 이유? A 읽을 때 여러 버전 중 최신을 고르는 병합(merge-on-read)이 필요해 값 컬럼 조건을 병합 전에 미리 걸기 어려움 B Unique Key는 정렬 키가 없음 C Unique Key는 버킷팅 불가 → **A**.
- Q7 (주관식·weak PK index 설정) PK index를 메모리에만 두지 않고 디스크에 두게 하는 테이블 속성 키 이름, 그리고 shared-data에서 지정하는 index 타입 값. 왜 켜는지 한 줄.
  - 모범: `enable_persistent_index`(기본 true), shared-data는 `persistent_index_type = CLOUD_NATIVE`(v3.3.2+). 이유: 키가 많으면 index 전부를 메모리에 올리면 메모리 부담 → 디스크에 두고 필요한 부분만 메모리. 핵심 요소: 키 이름 + 타입 값 + 메모리 이유.
- Q8 (객관식·S3+S4) `PRIMARY KEY(order_id)` + `DISTRIBUTED BY RANDOM` → A 정상 B 생성 실패(random은 Duplicate Key 전용) C HASH(order_id)로 자동 변경 → **B**. PK는 같은 키가 같은 tablet에 있어야 대체 가능.
- Q9 (주관식·weak Stream Load) Stream Load를 FE:8030에 보냈을 때 데이터의 실제 경로와, FE가 데이터를 직접 받지 않는 이유.
  - 모범: FE는 HTTP 307로 쓰기 노드(BE/CN :8040)를 알려주고 클라이언트가 그 노드에 직접 전송(curl `--location-trusted`로 인증 유지) → 받은 노드가 코디네이터로 다른 tablet 노드에 분배·커밋. 이유: FE는 메타·계획 담당이라 대용량 데이터가 FE를 거치면 병목·FE 부하(Kafka bootstrap 서버가 메타데이터만 주고 클라이언트가 리더 브로커에 직접 붙는 것과 비슷). 핵심 요소: 307 + 클라이언트→BE/CN 직접 + 이유.
- Q10 (객관식·weak run_mode) fe.conf에 `run_mode`를 안 쓰면? A shared_data B shared_nothing C 시작 실패 → **B**.

## 출처
- https://docs.starrocks.io/docs/table_design/data_distribution/expression_partitioning/
- https://docs.starrocks.io/docs/best_practices/bucketing/
- https://docs.starrocks.io/docs/table_design/indexes/Prefix_index_sort_key/
- https://docs.starrocks.io/docs/table_design/table_types/unique_key_table/
- https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- https://docs.starrocks.io/docs/loading/StreamLoad.md
- https://docs.starrocks.io/docs/deployment/deploy_shared_data_manually.md

## 결과
- 점수: **7.5/10** (graded=true, 부분 정답 0.5점). 진행은 11-23 저녁 시작, 사용자 답장은 11-24에 이어짐
- 시작 전 점심 압축 4개(보관=파티션 삭제 / small tablet / skew / 정렬 키 순서) → "이해함"
- Q1 (객관식·weak expression) dynamic만 에러 ✅
- Q2 (주관식·weak 보관) 🔺 — DROP PARTITION + 메타데이터만 수정(행 단위 삭제 흔적 없음) 정확 / 자동화 속성 `partition_live_number`(v3.5+ `partition_retention_condition`) 누락. 보충: DELETE 흔적은 Duplicate/Aggregate/Unique = delete 조건, PK = DelVector
- Q3 (객관식) small tablet 폭증 ✅
- Q4 (주관식·weak 정렬 키) (store_id, ts), dt는 파티션이 처리 ✅ — 아침 오답 회복(1회)
- Q5 (객관식) 같은 키로 BUCKETS만 늘리면 효과 없음 ✅
- Q6 (객관식·S3) Unique Key merge-on-read로 값 조건 pushdown 어려움 ✅
- Q7 (주관식·weak PK index) 🔺 — `enable_persistence_index`(철자 → `enable_persistent_index`), 기본 true, 이유(필요한 부분만 메모리) 정확 / shared-data `persistent_index_type = CLOUD_NATIVE` 누락
- Q8 (객관식) PK + RANDOM → 모름 ❌ → 재설명(같은 키 = 같은 tablet 필요, Kafka compacted 토픽 비유) → 변형 "random 가능한 타입" Duplicate Key ✅
- Q9 (주관식·weak Stream Load) 🔺 — 목적지 BE/CN + FE가 끼면 불필요한 홉(계획·메타 담당) 정확 / 307 리다이렉트·클라이언트 직접 전송·location-trusted 누락(3회째)
- Q10 (객관식·weak run_mode) 기본값 shared_nothing ✅
- 받은 질문: "Duplicate Key 테이블 기본값?" → 문서 확인(Latest-4.1): DISTRIBUTED BY 생략 시 random(v3.1.0+, 이전엔 hash 필수), BUCKETS 생략 시 자동(v2.5.7+), ORDER BY/DUPLICATE KEY 생략 시 앞 3컬럼 정렬 키, 둘 다 쓰면 DUPLICATE KEY 무시
- 재설명 요청: 없음(Q8 오답 재설명) / 못 끝낸 개념: 없음
