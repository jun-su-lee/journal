---
unit: review
slot: evening (예약 19:47 KST)
topics: [S7-compressed, S4-review(+3), S6-review(+1), weak_points]
---

# 11-26 저녁 복습

S7 아침·점심 모두 미참여(결과 비어 있음) → 규칙대로 시작에 S7 핵심을 압축해 먼저 가르친다. next_unit은 S7 유지(내일 아침 다시 S7 — 오늘 저녁 S7 문항 결과가 좋으면 S7을 짧게 확인하고 S8로 가도 됨).
복습일: S4(+3, 11-23 학습), S6(+1, 11-25 학습). S1·S2·S3(+7)는 11-28·11-29, S5(+3)는 11-27.
문서: 이번 회차 새 조회 없음 — 11-26 아침(S7 조회 성공분)·11-23 S4·11-25 S6 노트의 문서 확인 사실 재사용.

## 압축 강의 (S7)
1. **적재 지도 + label** — 동기(Stream Load·INSERT: 응답이 곧 결과) vs 비동기(Broker Load·Pipe·Routine Load: 제출 후 상태 조회). 적격 행 기준 all-or-nothing. 성공 label 재사용 → "Label Already Exists" 거부 / 실패 label은 재사용 가능 → 같은 label 재시도 = 멱등. 성공 label 기본 3일 보관(label_keep_max_second). Owl 비교: Kafka idempotent producer.
2. **Stream Load + 버전** — FE:8030 → 307 → BE/CN:8040 직접(--location-trusted). CSV/JSON만. max_filter_ratio 기본 0. Publish Timeout = 커밋됨·곧 보임·재시도 불필요. 적재 1번 = 버전 1개 → 단건 남발 시 compaction 부담·too many versions → 배치, Merge Commit(v3.4.0 Beta), Kafka+Routine Load. Owl 비교: Iceberg small files·snapshot 폭증.
3. **INSERT / FILES()** — INSERT VALUES는 데모용. INSERT OVERWRITE 파티션 미지정 = 결과에 없는 파티션도 비워짐 → PARTITION 지정 또는 dynamic_overwrite=true(v3.4.0). FILES() v3.1.0+, Parquet 기본·ORC/CSV v3.3+·Avro v3.4.4+, 스키마 추론은 기본 파일 2개·500행 샘플링.

## 기억나요? (S4·S6 핵심 3줄)
- S4: 파티션 = 관리·pruning(보통 날짜, expression 권장, 보관 partition_live_number), 버킷 = 분산·병렬(hash/random), 파티션×버킷 = tablet.
- S4: 너무 잘게(시간 파티션×많은 버킷) → small tablet 폭증. 정렬 키는 파티션이 해결 못 하는 등치 필터 컬럼을 앞에.
- S6: 타입 → 파티션 → 버킷 → 정렬 키 → 인덱스. 버킷 1~10GB, PK에 파티션·버킷 컬럼 포함 필수.

## 문제 (11문항, 주관식 3)
- Q1 (객관식·S7) 동기 적재 방식 둘? A Stream Load + INSERT B Routine Load + Broker Load C Pipe + Stream Load → **A**
- Q2 (주관식·S7 label) Airflow 태스크가 Stream Load 후 타임아웃으로 재실행된다. 중복을 막는 label 설계와 원리. → 모범: 실행 단위로 결정적인 label(dag_id+실행일+파일명 등), 랜덤·현재 시각 X. 성공 label은 재사용 거부 → 이미 들어갔으면 "Label Already Exists"로 중복 없음, 실패했으면 재사용 가능해 새로 적재. 핵심: 결정적 label + 성공 label 거부 원리.
- Q3 (객관식·S7) Status "Publish Timeout" 조치? A 즉시 재시도 B 커밋됐고 곧 보임, 재시도 불필요 C 유실, 원본부터 → **B**
- Q4 (주관식·S7 버전) 앱 서버가 이벤트마다 `INSERT INTO ... VALUES`를 초당 수십 번. 왜 문제, 대안 하나. → 모범: 매 INSERT = 트랜잭션·버전 1개 → 버전 누적, compaction 부담, 쿼리 느려짐·too many versions. 대안: 모아서 Stream Load / Merge Commit / Kafka → Routine Load.
- Q5 (객관식·S7) 일 파티션 90개 테이블에 어제 데이터만 나오는 SELECT로 `INSERT OVERWRITE t SELECT ...`(PARTITION 미지정, 기본). A 어제 파티션만 교체 B 결과에 없는 파티션도 비워짐 → **B**
- Q6 (객관식·weak __op) Debezium delete 이벤트를 PK 테이블에 반영하는 `__op` 값? A 0 B 1 C 2 → **B**
- Q7 (주관식·weak 보관) 날짜 파티션을 N개만 남기고 오래된 것을 자동 삭제하는 테이블 속성 키 이름(+ v3.5+ 조건식 키), DELETE 배치보다 나은 이유 한 줄. → 모범: `partition_live_number`, `partition_retention_condition`. 파티션 통째 drop = 메타데이터 작업, 행 단위 삭제 흔적(DelVector 등)·compaction 부담 없음.
- Q8 (객관식·S4) `date_trunc('hour', ts)` + BUCKETS 32, 하루 원본 약 500MB. 가장 큰 문제? A pruning 불가 B small tablet 폭증 C skew → **B**
- Q9 (객관식·weak ZoneMap) `user_id = ?`가 ZoneMap으로 거의 안 걸러지는 이유? A 블록마다 user_id가 흩어져 min~max 범위가 넓음 B user_id 카디널리티가 높아서 C ZoneMap은 등치 조건 미지원 → **A**
- Q10 (객관식·S6) 한 파티션 원본이 약 100GB(shared-nothing). 문서 권장 기준 버킷 수? A 2 B 10 C 100 → **B** (÷ 약 10GB)
- Q11 (객관식·weak Stream Load) `--location-trusted`를 빼면? A BE/CN에서 인증 실패(curl이 리다이렉트된 다른 호스트엔 인증 정보를 떼서) B FE가 데이터를 중계해 느려짐 C 변화 없음 → **A**

## 출처 (이전 회차 조회분 재사용)
- https://docs.starrocks.io/docs/loading/loading_introduction/loading_concepts/
- https://docs.starrocks.io/docs/loading/StreamLoad/
- https://docs.starrocks.io/docs/loading/InsertInto/
- https://docs.starrocks.io/docs/sql-reference/sql-functions/table-functions/files/
- https://docs.starrocks.io/docs/table_design/data_distribution/expression_partitioning/
- https://docs.starrocks.io/docs/best_practices/bucketing/
- https://docs.starrocks.io/docs/table_design/indexes/Prefix_index_sort_key/
- https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/

## 결과
