---
unit: review
slot: evening (예약 19:47 KST)
topics: [S6-compressed, S3-table-types(+3), S5-types-indexes(+1), weak_points, watch]
---

# 11-25 저녁 복습

**정정(시작 직후)**: 이 노트를 처음 쓸 때 저장소를 pull한 시점이 점심 결과 커밋(8efd110)보다 앞서 S6 점심을 '미참여'로 잘못 판단 → S6 압축 설명을 보냈음. 사용자 지적("점심은 하지 않았나")으로 확인: 점심 5.5/7 graded, S6 learned 11-25, next_unit S7. 압축 설명 속 "타입·키는 사실상 재생성"도 점심에서 정정된 대로 PK 테이블 정렬 키는 `ALTER TABLE ... ORDER BY`로 변경 가능(v3.0+ PK와 분리)으로 다시 정정. 문제는 점심과 겹치는 객관식을 빼고 점심 🔺 3개(보관 키, ZoneMap 메커니즘, location-trusted 이유) + 점심에 문서로 확인한 새 사실로 재구성.
복습일: S3(+3), S5(+1), S6(+0). S1·S2(+7)는 11-28, S4(+3)는 11-26.
문서 조회(web-fetch): Bloom filter 페이지 다시 실패 → watch 유지.

## 기억나요? (핵심 3줄)
- S3: Duplicate(그대로) / Aggregate(키 같으면 합침, 원본 없음) / Unique(merge-on-read) / Primary Key(쓸 때 PK index로 delete+insert → 읽기 빠름, `__op` 0=upsert 1=delete).
- S5: ZoneMap(블록 min/max, 데이터가 모여 있어야 skip) / Bloom(고카디널리티 `=`·`IN`) / Bitmap(LIKE·!= 불가) / N-gram BF(`LIKE '%kw%'`).
- S6: 타입 → 파티션 → 버킷 → 정렬 키 → 인덱스. 버킷 1~10GB 권장, PK에 파티션·버킷 컬럼 포함 필수, PK 정렬 키는 ALTER 가능.

## 문제 (11문항, 주관식 4)
- Q1 (객관식·S3) 일별 상품 PV 합계만 필요, 원본 행 불필요. 타입? A Duplicate B Aggregate C Primary Key → **B**
- Q2 (주관식·S3) Unique Key와 PK 둘 다 "같은 키면 최신 값"인데 PK 쿼리가 더 빠른 이유(병합 시점 차이).
  - 모범: Unique는 merge-on-read(쓸 땐 쌓고 읽을 때 버전 병합 → 필터 pushdown 제약). PK는 쓸 때 PK index로 옛 행 delete 표시 + 새 행 insert → 읽을 때 병합 불필요(대신 쓰기·메모리 비용). 핵심: 병합 시점 + PK index.
- Q3 (주관식·weak ZoneMap) `event_time` 범위는 빠른데 `user_id = ?`는 ZoneMap으로 거의 안 걸러짐. 흩어진 쪽에서 블록 min~max가 어떻게 되는지 중심으로 메커니즘 + 처방.
  - 모범: user_id가 블록마다 흩어져 각 블록 min~max가 넓음 → 거의 모든 블록 범위에 값이 들어가 skip 불가(분포 문제). 처방: 정렬 키 앞쪽, 단건이면 bloom 보조.
- Q4 (주관식·weak 보관) 오래된 날짜 파티션 자동 삭제 속성 키 이름 + v3.5+ 새 키.
  - 모범: `partition_live_number`, `partition_retention_condition`.
- Q5 (주관식·weak Stream Load) `--location-trusted`를 빼면 무슨 일이 생기고 왜인가?
  - 모범: FE 307 리다이렉트로 다른 호스트(BE/CN:8040)로 갈 때 curl이 보안상 인증 정보(Authorization)를 떼고 보냄 → BE/CN에서 인증 실패. 옵션은 리다이렉트 대상에도 인증을 다시 실어 보내게 함.
- Q6 (객관식·S6) `PARTITION BY date_trunc('day', dt)`인 PK 테이블을 `PRIMARY KEY(reservation_id)`로 만들면? A 그대로 생성 B PK에 파티션(·버킷) 컬럼이 포함돼야 해서 생성 실패 C dt가 자동으로 PK에 추가 → **B**
- Q7 (객관식·S6) 문서 권장 버킷(tablet) 크기(shared-nothing 기준)? A 10~100MB B 1~10GB C 100GB 이상 → **B**
- Q8 (객관식·S6 정정 확인) 운영 중 PK 테이블의 정렬 키를 바꾸려면? A 재생성만 가능 B `ALTER TABLE ... ORDER BY`로 변경 가능 C PK를 바꿔야 함 → **B**
- Q9 (객관식·CDC 미리보기) Debezium delete 이벤트를 PK 테이블에 반영할 때 `__op` 값? A 0 B 1 C 2 → **B**
- Q10 (객관식·S5) `WHERE memo LIKE '%환불%'` 가속 인덱스? A Bitmap B Bloom filter C N-gram bloom filter → **C**
- Q11 (객관식·watch PK index) shared-data PK 테이블의 `persistent_index_type` 값? A LOCAL B CLOUD_NATIVE C MEMORY → **B**

## 출처 (이번 회차 조회 실패, 이전 회차 출처 재사용)
- https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- https://docs.starrocks.io/docs/table_design/table_types/unique_key_table/
- https://docs.starrocks.io/docs/table_design/table_types/aggregate_table/
- https://docs.starrocks.io/docs/table_design/data_distribution/Data_distribution/
- https://docs.starrocks.io/docs/table_design/indexes/Bloomfilter_index/ (재확인 필요)
- https://docs.starrocks.io/docs/table_design/indexes/Bitmap_index.md
- https://docs.starrocks.io/docs/loading/StreamLoad/

## 결과
- 점수: **10/11** (graded=true). Q1에서 사용자 요청("객관식만. 졸려서")으로 주관식 Q2~Q5를 객관식으로 전환 → 주관식 0
- Q1 Aggregate ✅ / Q2 PK 쓸 때 병합 ✅ / Q3 ZoneMap 흩어진 분포 ✅ / Q4 partition_live_number ✅ (보기 정정: dynamic_partition.start도 오래된 파티션 삭제 가능해 보기가 애매했음을 알림) / Q5 location-trusted 빼면 인증 실패 ✅ / Q6 PK에 파티션 컬럼 미포함 → 생성 실패 ✅ / Q7 버킷 1~10GB ✅ / Q8 ALTER ORDER BY ✅ / Q9 __op delete ❌(0 선택, 정답 1) / Q10 N-gram BF ✅ / Q11 CLOUD_NATIVE ✅
- 받은 질문: "점심은 하지 않았나" → 점심 결과 pull 전에 노트를 써서 미참여로 오판했음을 인정, S6 압축 설명은 건너뛰고 정렬 키 ALTER 가능으로 재정정
- weak 추가: __op 값(0 = upsert, 1 = delete). weak 3개(Stream Load·보관 키·ZoneMap)는 객관식 정답 연속 1회 → 다음 복습에서 한 번 더
- 다음: 11-26 아침 S7(적재 개요, Stream Load, INSERT INTO / FILES())
