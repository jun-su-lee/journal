---
unit: review
slot: evening (예약 19:47 KST)
topics: [S6-compressed, S3-table-types(+3), S5-types-indexes(+1), weak_points, watch]
---

# 11-25 저녁 복습

S6 아침·점심 모두 미참여(결과 비어 있음) → 규칙대로 S6 핵심(설계 5단계)을 압축해 먼저 가르친다. next_unit은 S6 유지(내일 아침 S6 다시, 오늘 저녁 결과가 좋으면 짧게 정리 후 S7로).
복습일: S3(+3, 11-22 학습), S5(+1, 11-24 학습). S1·S2(+7)는 11-28, S4(+3)는 11-26.
문서 조회(web-fetch): Bloom filter 페이지 다시 PROVENANCE_REQUIRED로 실패 → bloom 기본 fpp·지원 테이블은 이번에도 단정하지 않음(watch 유지).

## 0. S6 압축 (먼저)
1. **설계 5단계 질문 순서**: ① 데이터가 어떻게 바뀌나 → 테이블 타입 ② 얼마나 보관·어떤 시간 범위로 읽나 → 파티션 ③ 어떻게 나눠 병렬 처리하나 → 버킷 ④ 가장 자주 거는 필터 → 정렬 키 ⑤ 남는 필터 → 인덱스. 앞 단계일수록 나중에 바꾸기 어렵다(타입·키는 사실상 재생성). Owl 비교: Iceberg는 partition spec·sort order 진화 가능, StarRocks 내부 테이블은 생성 시 고정.
2. **케이스**: 예약 CDC(Debezium) → Primary Key(PK=reservation_id), 병원별 조회가 많으면 정렬 키를 `ORDER BY (hospital_id)`로 PK와 따로 지정. 앱 이벤트 로그 → Duplicate Key, 일 파티션 + `partition_live_number`, 버킷 hash(user_id), 정렬 키 등치 컬럼 먼저, request_id 단건은 bloom filter.
3. **함정**: 시간 파티션 × 큰 버킷 수 → small tablet 폭증 / 버킷 키에 dt·저카디널리티 → skew.

## 기억나요? (핵심 3줄)
- S3: Duplicate(그대로 다 저장) / Aggregate(키 같으면 SUM·MAX·REPLACE로 합침, 원본 행 없음) / Unique(merge-on-read, 읽을 때 최신 버전 병합) / Primary Key(쓸 때 PK index로 옛 행 delete 표시 + 새 행 insert → 읽기 빠름, `__op` delete).
- S5: ZoneMap(자동, 블록 min/max — 데이터가 모여 있어야 skip) / Bloom filter(고카디널리티 `=`·`IN`, "없다"는 확실) / Bitmap(999/1000 이상 걸러낼 때, LIKE·!= 불가) / N-gram BF(`LIKE '%kw%'`).
- 약점: Stream Load 307 → BE/CN:8040 직접, `--location-trusted` / `partition_live_number` / `enable_persistent_index` + `CLOUD_NATIVE` / ZoneMap 무력 = 분포 문제.

## 문제 (11문항, 주관식 4)
- Q1 (객관식·S3) 일별 상품 PV 합계만 필요하고 원본 이벤트 행은 필요 없음. 테이블 타입? A Duplicate B Aggregate C Primary Key → **B**
- Q2 (주관식·S3) Unique Key와 Primary Key 둘 다 "같은 키면 최신 값"인데, PK 테이블 쿼리가 더 빠른 이유(언제 병합하나의 차이).
  - 모범: Unique Key는 merge-on-read — 같은 키의 여러 버전을 쓸 때는 그냥 쌓고 읽을 때 병합해야 해서 필터 pushdown도 제약. PK는 쓸 때 PK index로 옛 행을 찾아 delete 표시하고 새 행을 넣음(delete+insert) → 읽을 때 병합이 필요 없어 빠름(대신 쓰기·메모리 비용). 핵심 요소: 병합 시점(읽기 vs 쓰기) + PK index.
- Q3 (객관식·S6) 일 파티션 테이블에 `DISTRIBUTED BY HASH(dt)`. 문제? A 한 파티션 안 모든 행이 같은 dt → 한 버킷에 몰림(skew) B pruning이 빨라져 좋다 C 문제 없음 → **A**
- Q4 (주관식·weak ZoneMap) 이벤트 로그에서 `event_time` 범위 조건은 빠른데 `user_id = ?`는 ZoneMap으로 블록이 거의 안 걸러짐. 메커니즘 + 처방 하나.
  - 모범: 시간순 적재라 event_time은 블록별 min~max가 좁지만, user_id는 블록마다 흩어져 범위가 넓어 거의 모든 블록이 후보 → skip 불가(카디널리티가 아니라 정렬·분포 문제). 처방: user_id를 정렬 키 앞쪽에 둬서 모아 저장, 단건이면 bloom filter 보조.
- Q5 (객관식·S5) 로그에서 `WHERE request_id = 'uuid'` 단건 조회(정렬 키 아님). 보조 인덱스? A Bitmap B Bloom filter C N-gram BF → **B**
- Q6 (주관식·weak 보관) 90일 지난 로그 자동 삭제: 쓰는 테이블 속성 키 이름(v3.5+ 새 키도 알면) + `DELETE WHERE dt < ...` 배치보다 나은 이유.
  - 모범: `partition_live_number`(v3.5+ `partition_retention_condition`). 파티션 통째 drop은 메타데이터 작업이라 즉시·저렴. DELETE는 행 단위 삭제 표시 → compaction 부담·조회 시 필터 비용.
- Q7 (객관식·S6) 하루 200MB 로그, 일 파티션 + BUCKETS 64. 문제? A 문제 없음 B tablet이 매우 작고 많아 메타데이터·스캔 오버헤드 → 버킷 줄이기 C 결과가 틀림 → **B**
- Q8 (주관식·weak Stream Load) curl Stream Load를 FE:8030에 보냈다. 실제 데이터는 누가 받나? `--location-trusted`는 왜 필요한가?
  - 모범: FE가 307 리다이렉트 → 클라이언트가 BE/CN의 8040으로 직접 전송(FE는 데이터를 거치지 않음). 리다이렉트 때 curl이 인증 헤더를 떼므로 `--location-trusted`로 인증 유지.
- Q9 (객관식·weak PK index) shared-data PK 테이블의 PK index 메모리 부담을 줄이는 설정 조합? A `enable_persistent_index=true` + `persistent_index_type=CLOUD_NATIVE` B `bloom_filter_columns` C `replication_num=1` → **A**
- Q10 (객관식·S5) `WHERE memo LIKE '%환불%'` 가속 인덱스? A Bitmap B Bloom filter C N-gram bloom filter → **C**
- Q11 (객관식·S6) 예약 CDC PK 테이블(PK=reservation_id), 쿼리 대부분이 `WHERE hospital_id = ?`. 가장 나은 조치? A PK를 hospital_id로 변경 B `ORDER BY (hospital_id)`로 정렬 키를 PK와 별도 지정 C hospital_id로 파티션 수천 개 → **B**

## 출처 (이번 회차 조회 실패, 이전 회차 출처 재사용)
- https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- https://docs.starrocks.io/docs/table_design/table_types/unique_key_table/
- https://docs.starrocks.io/docs/table_design/table_types/aggregate_table/
- https://docs.starrocks.io/docs/table_design/data_distribution/Data_distribution/
- https://docs.starrocks.io/docs/table_design/indexes/Bloomfilter_index/ (재확인 필요)
- https://docs.starrocks.io/docs/table_design/indexes/Bitmap_index.md
- https://docs.starrocks.io/docs/loading/StreamLoad/

## 결과
