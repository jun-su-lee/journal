---
unit: review
slot: evening (예약 19:47 KST)
topics: [S7-lunch-compressed, S7-review(+0), S5-review(+3), S4-review(+3 overdue), S6-review(+1 overdue), weak_points]
---

# 11-27 저녁 복습

S7 점심(11-27) 미참여 → 시작에 점심 핵심(INSERT strict, "Success인데 행이 적다", 멱등 재처리)을 압축해 먼저 가르친다.
복습일: S7(+0, 11-27), S5(+3, 11-24 → 오늘), S4(+3 → 11-26 저녁 미참여로 밀림), S6(+1 → 11-26 저녁 미참여로 밀림). S1·S2(+7)는 11-28, S3(+7)는 11-29.
문서: 이번 회차 조회 실패(Bloomfilter_index.md·Bitmap_index.md 모두 PROVENANCE_REQUIRED, 승인 응답 없음) → watch의 "Bloom filter 기본 fpp·지원 연산자, Bitmap 카디널리티 권장" 재확인 못 함. 문항은 이전 조회로 확인된 사실·원리 수준에서만 낸다(세부 수치 단정 X).

## 압축 강의 (S7 점심분)
1. **INSERT는 기본이 엄격** — enable_insert_strict 기본 true: 변환 안 되는 행이 하나라도 있으면 트랜잭션 전체 실패. v3.4.0+ INSERT PROPERTIES의 max_filter_ratio·strict_mode는 FILES() 소스에만. 긴 INSERT는 SUBMIT TASK로 비동기(information_schema.task_runs), 타임아웃은 v3.4+ insert_timeout(이전 query_timeout).
2. **"Success인데 행이 적다"** — ① max_filter_ratio>0이라 불량 행이 필터됨 ② WHERE로 제외(unselected) ③ PK/Unique/Aggregate에서 같은 키 병합. 고장이 아니라 응답의 행 수 필드부터 본다.
3. **멱등 재처리 = INSERT OVERWRITE + 파티션** — INSERT INTO 재실행은 Duplicate 테이블에 중복. OVERWRITE PARTITION(또는 dynamic_overwrite=true, v3.4.0)은 같은 입력 → 같은 결과. Owl 비교: dbt incremental insert_overwrite.

## 기억나요? (핵심 3줄)
- S5: ZoneMap(자동 min/max)은 데이터가 그 컬럼 기준으로 모여 있어야 효과. 고카디널리티 등치 = bloom filter(오탐은 비용만, 결과는 정확), 중간 일치 LIKE = N-gram bloom filter. 인덱스는 적재 비용·공간이 대가.
- S4: 파티션 = 관리·pruning·보관(partition_live_number), 버킷 = 분산·병렬, 정렬 키 앞 = 파티션이 못 거르는 등치 필터 컬럼.
- S6: 타입 → 파티션 → 버킷 → 정렬 키 → 인덱스. PK에는 파티션·버킷 컬럼 포함 필수.

## 문제 (10문항, 주관식 4)
- Q1 (객관식·S7) 기본 세션 설정에서 `INSERT INTO t SELECT ... FROM src` 중 타입 변환 안 되는 행이 딱 1개. A 전체 실패 B 그 행만 빼고 성공 C 그 행 전까지만 커밋 → **A** (enable_insert_strict 기본 true)
- Q2 (주관식·S7) Stream Load가 Status=Success인데 테이블 행 수가 파일 행 수보다 적다. 가능한 이유 두 가지. → 모범: 필터 허용(max_filter_ratio>0) / WHERE 제외 / 키 모델 병합 중 둘. 둘 = ✅, 하나 = 🔺.
- Q3 (주관식·S7) Airflow가 매일 일별 집계(Duplicate, 일 파티션)를 만들고 장애 땐 같은 날짜를 다시 돌린다. INSERT INTO vs INSERT OVERWRITE 중 무엇을, 왜? → 모범: INSERT OVERWRITE ... PARTITION(그 날짜)(또는 dynamic_overwrite). 재실행해도 그 파티션만 원자적 교체 → 멱등. INSERT INTO는 중복. 핵심: OVERWRITE + 파티션 한정 + 멱등 이유. 파티션 한정 빠지면 🔺(나머지 파티션 비워짐 위험).
- Q4 (객관식·weak __op) Debezium op 코드 c/u/d를 PK 테이블 `__op`로 매핑하면? A c·u → 0, d → 1 B c → 0, u → 1, d → 2 C c·u → 1, d → 0 → **A** (0 = upsert, 1 = delete)
- Q5 (주관식·weak 보관) 날짜 파티션을 최근 N개만 남기고 자동 삭제하는 테이블 속성 키(+ v3.5+ 조건식 키), DELETE 배치보다 나은 이유 한 줄. → 모범: `partition_live_number`, `partition_retention_condition`. 파티션 통째 drop = 메타데이터 작업 → 행 단위 삭제 표시(DelVector 등)·compaction 부담 없음. 키 하나 + 이유 = ✅.
- Q6 (객관식·weak ZoneMap) 정렬 키 (dt, store_id)인 일 파티션 테이블에서 `WHERE dt = ? AND user_id = ?`가 느리다. user_id 쪽 원인과 처방? A user_id가 블록마다 흩어져 min~max 범위가 넓어 ZoneMap skip 불가 → bloom filter(또는 쿼리 패턴에 맞게 정렬 키 조정) B user_id 카디널리티가 높으면 ZoneMap이 아예 안 만들어짐 → bitmap 인덱스 C ZoneMap은 등치 조건을 지원 안 함 → 파티션 추가 → **A**
- Q7 (객관식·S5) bloom filter가 어떤 블록을 "있을 수도 있음"이라 했는데 실제론 값이 없다. A 결과는 정확, 불필요한 읽기 비용만 B 결과에 틀린 행이 섞임 C 실제 있는 행이 누락될 수 있음 → **A** (false negative 없음)
- Q8 (객관식·S5 watch bitmap) 비트맵 인덱스로 가속이 안 되는 조건? A `status IN ('A','B')` B `city = 'Seoul' AND gender = 'F'` C `name LIKE '%이어폰%'` → **C** (중간 일치는 N-gram bloom filter 영역)
- Q9 (객관식·S4) 일 파티션 테이블, 쿼리 대부분 `WHERE dt = ? AND store_id = ?`. 정렬 키 맨 앞에 둘 컬럼? A dt B store_id C 상관없음 → **B** (dt는 파티션 pruning이 이미 해결)
- Q10 (주관식·S6 판단) Primary Key 테이블에서 PK에 파티션 컬럼·버킷 컬럼을 반드시 포함해야 하는 이유는? → 모범: PK 중복 확인(PK index)은 tablet(파티션×버킷) 단위로 이뤄짐. 같은 키가 항상 같은 파티션·버킷에 떨어져야 그 안에서만 찾아 upsert·delete가 맞게 됨. 키에 없으면 같은 PK가 다른 파티션/버킷에 들어가 중복이 생길 수 있음. 핵심: 같은 키 → 같은 tablet 보장 + 그래야 유일성/upsert가 성립. (Owl 비교 가점: Kafka 같은 key → 같은 partition이어야 compaction·순서 보장)

## 출처 (이전 회차 조회분 재사용, 이번 회차 조회 실패)
- https://docs.starrocks.io/docs/loading/InsertInto/
- https://docs.starrocks.io/docs/loading/StreamLoad/
- https://docs.starrocks.io/docs/table_design/indexes/Bloomfilter_index/
- https://docs.starrocks.io/docs/table_design/indexes/Bitmap_index/
- https://docs.starrocks.io/docs/table_design/indexes/Prefix_index_sort_key/
- https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- https://docs.starrocks.io/docs/table_design/data_distribution/expression_partitioning/

## 결과
- 진행: 사용자가 Q1 직후 "객관식으로만 부탁해 졸려서" → 주관식 Q2·Q3·Q5·Q10을 객관식으로 바꿔 진행(답이 이어진 건 11-28 0시 이후).
  - Q2 → "원인으로 틀린 것은?" A max_filter_ratio>0 B WHERE 제외 C 키 병합 D 일부만 커밋 → **D**
  - Q3 → A INSERT INTO B OVERWRITE + PARTITION C OVERWRITE(파티션 미지정) → **B**
  - Q5 → 키 이름 A partition_live_number B partition_ttl_days C dynamic_partition.keep → **A** (이유는 해설로 전달)
  - Q10 → A 같은 키→같은 tablet B 저장 공간 C 정렬 키 때문 → **A**

| 문항 | 유형 | 결과 |
|---|---|---|
| Q1 INSERT strict 기본 | 객관식 | ✅ |
| Q2 Success인데 행 적음(틀린 원인) | 객관식(주관식→전환) | ✅ |
| Q3 재처리 멱등 | 객관식(주관식→전환) | ✅ |
| Q4 __op 매핑(weak) | 객관식 | ✅ |
| Q5 보관 키(weak) | 객관식(주관식→전환) | ✅ |
| Q6 ZoneMap 흩어짐(weak) | 객관식 | ✅ |
| Q7 bloom 오탐 | 객관식 | ✅ |
| Q8 bitmap 불가 조건 | 객관식 | ✅ |
| Q9 정렬 키 앞 컬럼 | 객관식 | ✅ |
| Q10 PK에 파티션·버킷 컬럼 | 객관식(주관식→전환) | ✅ |

점수: 10/10. 재설명 요청: 없음. 받은 질문: 없음. 못 끝낸 개념: 없음.
약점 변화: partition_live_number·ZoneMap 연속 2회 정답 → 해제. __op 연속 1회.
