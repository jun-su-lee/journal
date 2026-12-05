---
unit: review
slot: evening (예약 19:47 KST, 12-05)
topics: [S12 +0일, weak_points, evening_supplements(압축·임시 파티션), watch 주관식]
---

# 12-05 저녁 · 복습 (S12 당일 복습 + 약점 + 보충)

**미완료 자료 문제**: 없음(pending_lesson 없음, S12 아침에 완료 → next_unit S13).
**복습 대상**:
- 밀린 복습: 0개 — schedule()상 S1·S2·S6~S11에 놓친 단계가 표시되지만, 모두 그 뒤 단계 기간인 12-05 새벽 보너스 회차에서 복습 기록이 있어 아침 회차와 같은 기준으로 '따라잡음'으로 본다.
- 오늘 예정: S12(+0일).
- weak_points: JSON 옵션, SQL Transaction RYW, STOP vs PAUSE, Flink 트레이드오프, Pipe, Kafka connector 보장, merge_condition.
- evening_supplements: 데이터 압축, 임시 파티션(새 개념 → 쉬운 객관식).
- watch: PK persistent index, partition_live_number(객관식 연속 정답 → 주관식 단답 한 번 확인).
**문서 조회**: GitHub StarRocks/starrocks docs/en sparse clone 성공. 확인한 파일: table_design/data_compression.md, table_design/data_distribution/Temporary_partition.md, loading/spark/SparkLoad.md, loading/load_from_pulsar.md.

## 기억나요? (핵심 3줄)
1. JSON: 데이터가 안쪽에 있으면 json_root로 시작점을 옮기고, 그 자리가 배열이면 strip_outer_array로 원소를 행으로 편다.
2. Routine Load: PAUSE한 잡만 RESUME, STOP은 되돌릴 수 없음 → 새 잡에 파티션별 offset 지정.
3. SQL Transaction: 같은 트랜잭션에서 방금 쓴 테이블을 읽으면 에러(read-your-writes 없음).

## 묶음 A — S12 당일 복습 (객관식, S12 reviews 0회 → 핵심 확인)
- A1 (§4, weak) 파일 전체가 `[{...},{...}]`(맨 바깥이 배열) → 각 원소를 행으로: A strip_outer_array=true만 B json_root="$" + strip_outer_array C jsonpaths만 → **A**
- A2 (§4, weak) `{"meta":{...},"rows":[{...},{...}]}`에서 rows 원소를 행으로: A json_root만 B json_root="$.rows" + strip_outer_array=true C strip_outer_array만 → **B**
- A3 (§3) Broker Load에 strict_mode=true, NULL 허용 INT 컬럼에 'abc' → A NULL로 적재 B 그 행은 오류 행으로 필터 C 문자열 그대로 저장 → **B** (false면 NULL)
- A4 (§6) Spark Load로 적재할 수 없는 테이블 타입: A Duplicate Key B Primary Key C Aggregate → **B** (SparkLoad.md "can not be used to load data into a Primary Key table")

## 묶음 B — 약점 (객관식)
- B1 (SQL Transaction RYW) BEGIN; INSERT INTO orders ...; INSERT INTO summary SELECT ... FROM orders; COMMIT; → A 두 번째 문장이 에러 B 옛 orders 기준으로 계산 C 새 행 포함해 계산 → **A**
- B2 (STOP) Routine Load 잡을 STOP했다. 유실 없이 이어 받으려면? A 같은 잡 RESUME B 새 잡에 파티션별 kafka_offsets를 미리 기록해 둔 값으로 지정 C 새 잡을 아무 지정 없이 생성(자동으로 이어짐) → **B** (지정 안 하면 기본 OFFSET_END=최신부터 → 유실)
- B3 (Flink) Flink connector exactly-once 사용 시 감수하는 것: A exactly-once 자체가 안 됨 B checkpoint 주기만큼 데이터가 늦게 보임 + Flink 클러스터 운영 C SQL 변환을 못 씀 → **B**
- B4 (Pipe) Pipe가 같은 파일을 두 번 적재하지 않는 근거: A 파일 이름과 digest로 적재 이력을 추적 B 모든 파일을 한 트랜잭션으로 커밋 C 파일을 적재 후 삭제 → **A**

## 묶음 C — 약점 + 보충 (객관식)
- C1 (Kafka connector) StarRocks Kafka connector(Kafka Connect)의 기본 전달 보장: A exactly-once B at-least-once C at-most-once → **B**
- C2 (merge_condition) merge_condition="version"인 PK 테이블에 version이 기존보다 낮은 DELETE가 오면: A 조건 불만족으로 무시 B 조건과 무관하게 삭제 C 에러 → **B**
- C3 (보충·압축, 신규) compression 미지정 시 알고리즘과 변경 가능 여부: A LZ4, 생성 후 변경 불가 B ZSTD, ALTER로 변경 가능 C LZ4, ALTER로 변경 가능 → **A** (data_compression.md: 생성 시에만 지정, 기본 LZ4)
- C4 (보충·임시 파티션, 신규) 한 파티션을 다시 쓰는 동안 쿼리는 옛 데이터를 보고, 끝나면 한 번에 교체: A 임시 파티션에 적재 후 REPLACE PARTITION ... WITH TEMPORARY PARTITION B 파티션 DROP 후 재적재 C DELETE 후 INSERT → **A** (교체 시 원래 정식 파티션은 삭제·복구 불가)

## 묶음 D — 주관식 단답 (watch, 객관식 연속 정답)
- D1 PK 테이블의 PK 인덱스를 디스크에 영속화하는 테이블 속성 이름(기본 true)? → **enable_persistent_index**
- D2 표현식 파티셔닝 테이블에서 "가장 최근 N개 파티션만 남기고 나머지는 자동 삭제"를 지정하는 테이블 속성 이름? → **partition_live_number**

## 출처
- https://docs.starrocks.io/docs/table_design/data_compression/
- https://docs.starrocks.io/docs/table_design/data_distribution/Temporary_partition/
- https://docs.starrocks.io/docs/loading/spark/SparkLoad/
- https://docs.starrocks.io/docs/loading/Json_loading/
- https://docs.starrocks.io/docs/loading/load_from_pulsar/
- https://docs.starrocks.io/docs/table_design/data_distribution/expression_partitioning/
- https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/

## 결과
사용자 요청: "카드로 줘. 한 번에" → AskUserQuestion으로 4문제씩 묶어 출제. 묶음 D(주관식 단답)도 카드 요청에 맞춰 속성명 구분 객관식으로 바꿈, strict mode 추가 변형을 함께 냄.

| 문항 | 구분 | 유형 | 난이도 근거 | 결과 |
|---|---|---|---|---|
| 1 JSON 맨 바깥 배열 | 복습(S12 +0) | 객관식 | weak | 🔺 (json_root="$"+strip — 동작은 하나 json_root 불필요) |
| 2 JSON $.rows + strip | 복습(S12 +0) | 객관식 | weak | ✅ |
| 3 strict_mode=true 동작 | 복습(S12 +0) | 객관식 | S12 첫 복습 | ❌ (NULL 적재 선택) |
| 4 Spark Load 불가 타입 | 복습(S12 +0) | 객관식 | S12 첫 복습 | ❌ (Aggregate 선택) |
| 5 SQL Transaction RYW | 복습 | 객관식 | weak | ✅ |
| 6 STOP 후 이어 받기 | 복습 | 객관식 | weak | ❌ (RESUME 선택, 두 번째) |
| 7 Flink 트레이드오프 | 복습 | 객관식 | weak | ✅ |
| 8 Pipe 중복 방지 | 복습 | 객관식 | weak | ✅ (연속 2회 → 해제) |
| 9 Kafka connector 보장 | 복습 | 객관식 | weak | ✅ (연속 2회 → 해제) |
| 10 merge_condition DELETE | 복습 | 객관식 | weak | ✅ (연속 2회 → 해제) |
| 11 압축 기본값·변경 | 보충 | 객관식 | 신규 | ❓ 모름 |
| 12 임시 파티션 REPLACE | 보충 | 객관식 | 신규 | ✅ |
| 13 enable_persistent_index | 복습 | 객관식(속성명 구분) | watch | ✅ |
| 14 partition_live_number | 복습 | 객관식(속성명 구분) | watch | ✅ |
| 변형1 strict 기본(꺼짐) | 변형 | 객관식 | 오답 후 | ❌ (행 필터 선택) |
| 변형2 PK에 못 쓰는 방법 | 변형 | 객관식 | 오답 후 | ✅ |
| 변형3 PAUSE→RESUME | 변형 | 객관식 | 오답 후 | ✅ |
| 변형4 압축 변경 방법 | 변형 | 객관식 | 오답 후 | ✅ |
| 변형5 strict 켜짐·잘못된 날짜 | 변형 | 객관식 | 오답 후 | ✅ |

**점수**: 9.5/14 (변형 4/5 별도).
**오답 개념**: strict mode 켜짐/꺼짐 뒤바꿈(2회), STOP vs PAUSE(2회 연속), Spark Load PK 불가, 압축 기본값·변경 불가(모름).
**해제**: Pipe, Kafka connector, merge_condition(연속 2회 정답).
**받은 질문/요청**: "카드로 줘. 한 번에".
**못 푼 문항**: 없음.
