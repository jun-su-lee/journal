# 2026-12-09 아침 — 복습 위주 회차 (밀린 복습 5개) + 미완료 S14 자료 문제

- 학습자료(미완료, pending_lesson — 12-07 아침부터 4회차 미참여, 0/8): https://jun-su-lee.github.io/journal/starrocks/lessons/S14-query-plan-profile-cbo/
- 밀린 복습 5개(≥4) → 0-1 규칙대로 새 학습자료 없음(next_unit S14 그대로). 복습 묶음 12문제.
- 문서: GitHub StarRocks/starrocks docs/en sparse clone 성공. 복습 문제 근거를 다시 확인함 — strict_mode.md(기본 false, NOT NULL 컬럼은 에러, `\N`은 strict여도 NULL 적재), data_compression.md("only when creating the table, and you cannot change it afterwards"), Bitmap_index.md(고카디널리티 또는 저카디널리티 다중 조합, 필터 비율 < bitmap_max_filter_ratio/1000).

## 순서
묶음 ① 복습 12문제(Q1~Q12) → 채점 후 묶음 ② S14 자료 문제 8개(12-07 저녁 기록 starrocks/sessions/2026-12-07-s14-evening.md의 Q1~Q8 교체본, 번호 S1~S8로).

## 복습 대상 (schedule() 기준, TODAY=12-09)
- 밀린 복습: S4(+14, 12-07), S5(+14, 12-08), S9(+7, 12-08), S12(+3, 12-08), S13(+1, 12-07 → 오늘 +3)
- 오늘 예정: S6(+14), S10(+7), S13(+3)
- 약점: strict mode, Spark Load PK, Routine Load STOP, 압축, filter.query, Flink 읽기 checkpoint
- 내일 예정: S11(+7, 12-10)

## 묶음 ① 복습 문제 (객관식)
| # | 단원 | 난이도 근거 | 문제 | 정답 |
|---|---|---|---|---|
| Q1 | S6 | 오늘 +14, 복습 3회·약점 아님 → 설계 판단 | 하루 200MB 테이블, 일 파티션 + BUCKETS 64 고정 → tablet 수 MB로 매우 많음. 조치 | B) 버킷 수 줄이기/자동 버킷(tablet 1~10GB 목표) |
| Q2 | S4 | 밀린 +14, 복습 4회 → 판단형 | 정렬 키 (store_id, event_time), `WHERE dt=… AND user_id=123` 느림 | A) user_id가 정렬 키 앞에 없어 prefix index·ZoneMap skip 불가 → 파티션 하루치 전체 스캔 |
| Q3 | S5 | 밀린 +14, 복습 4회 → 구분형 | gender·region·device 저카디널리티 다중 조합 등치 필터 | B) Bitmap index |
| Q4 | S10 | 오늘 +7, 복습 2회 → 구분형 | 재처리로 옛 update가 늦게 도착, 최신 값 보호 설정 | B) merge_condition=<source ts 컬럼> |
| Q5 | S10 | 오늘 +7 | merge_condition 설정 후 늦게 도착한 오래된 DELETE | B) 조건 미적용 → 그대로 삭제 |
| Q6 | S9 | 밀린 +7 + weak(Spark Load PK) | 10억 행 스냅샷을 PK 테이블에 첫 적재, Spark Load 고려 | B) Spark Load는 PK 미지원 → Broker Load/INSERT FROM FILES/Spark 커넥터 쓰기 |
| Q7 | S12 | 밀린 +3 + weak(strict 기본) | 기본 설정, NOT NULL INT 컬럼에 'abc' | B) NULL로 변환되지만 NOT NULL이라 그 행은 에러(오류 행) |
| Q8 | S12 | weak(strict 켜짐 + max_filter_ratio) | strict_mode=true, max_filter_ratio 기본(0), 1000행 중 1행 변환 실패 | B) 필터 행이 허용 비율 0을 넘어 적재 전체 실패 |
| Q9 | S13 | 밀린·오늘 +3, 첫 복습 + weak | starrocks.filter.query="dt='2026-12-01'" 효과 | B) StarRocks 쪽에서 먼저 파티션·버킷 프루닝 → 읽는 tablet 감소 |
| Q10 | S13 | weak(Flink 읽기) | Flink 커넥터 exactly-once 범위 | B) 쓰기만(checkpoint+2PC), 읽기는 checkpoint 미지원 |
| Q11 | S8 | weak(STOP) | 1시간 점검 후 같은 오프셋부터 이어 가기 | B) PAUSE → RESUME (STOP은 비가역) |
| Q12 | 보충(압축) | weak(연속 1회) | `ALTER TABLE … SET ("compression"="zstd")` | B) 불가 — CREATE 때만, 새 테이블로 이관 |

## 묶음 ② S14 자료 문제
12-07 저녁 기록의 Q1~Q8과 같은 문제(정답은 그 파일 표).

## 출처
- https://docs.starrocks.io/docs/table_design/data_distribution/
- https://docs.starrocks.io/docs/table_design/indexes/Bitmap_index/
- https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- https://docs.starrocks.io/docs/loading/Load_to_Primary_Key_tables/
- https://docs.starrocks.io/docs/loading/spark/SparkLoad/
- https://docs.starrocks.io/docs/loading/strict_mode/
- https://docs.starrocks.io/docs/unloading/Spark_connector/
- https://docs.starrocks.io/docs/unloading/Flink_connector/
- https://docs.starrocks.io/docs/loading/RoutineLoad/
- https://docs.starrocks.io/docs/table_design/data_compression/

## 결과
진행: 사용자가 "팝업 ㄱ" 요청 → 묶음 메시지 대신 AskUserQuestion 4문제씩 출제(이번 회차만, 프롬프트 규칙은 묶음 메시지).

### 묶음 ① 복습 (객관식, 11/12)
| # | 단원 | 답 | 정오 |
|---|---|---|---|
| Q1 | S6 | B | ✅ |
| Q2 | S4 | A | ✅ |
| Q3 | S5 | B | ✅ |
| Q4 | S10 | B | ✅ |
| Q5 | S10 | B | ✅ |
| Q6 | S9 (weak) | B | ✅ |
| Q7 | S12 (weak) | B | ✅ |
| Q8 | S12 (weak) | B | ✅ |
| Q9 | S13 (weak) | B | ✅ |
| Q10 | S13 (weak) | B | ✅ |
| Q11 | S8 (weak) | B | ✅ |
| Q12 | 압축 (weak) | C | ❌ 정답 B — "다음 compaction부터"는 Iceberg식 감각. StarRocks는 생성 시에만 지정 |

### 묶음 ② S14 자료 (신규 → 이해 확인 객관식, 6/8)
첫 시도 S1~S4는 자료를 읽지 않고 전부 "모름" → 사용자 요청("학습자료 안 읽고 풀었었음")으로 같은 문제 재출제, 첫 시도는 채점에서 제외.
| # | 개념 | 정답 | 답 | 정오 |
|---|---|---|---|---|
| S1 | Fragment 경계 | B) EXCHANGE 지점 | A | ❌ |
| S2 | 기본 Profile 3층 | B | B | ✅ |
| S3 | INSERT에 EXPLAIN ANALYZE | C) 실행 후 abort | A | ❌ |
| S4 | EXPLAIN COSTS 용도 | A | A | ✅ |
| S5 | 외부 테이블 통계 | B | B | ✅ |
| S6 | 히스토그램 대상 | B | B | ✅ |
| S7 | 느린 쿼리만 Profile | C) big_query_profile_threshold | C | ✅ |
| S8 | pushdown 실패 지표 | B | B | ✅ |

### 변형 (2/3)
| # | 개념 | 정답 | 답 | 정오 |
|---|---|---|---|---|
| V1 | Fragment의 BE별 복사본 | A) FragmentInstance | A | ✅ |
| V2 | 데이터 안 넣고 INSERT 병목 보기 | A) EXPLAIN ANALYZE(실행 후 abort) | B | ❌ |
| V3 | LZ4→ZSTD 절차 | B) 새 테이블 + INSERT SELECT | B | ✅ |

점수: 17/20 (+변형 2/3). S14 자료 완료 → next_unit S15. 새 weak: Fragment 경계, EXPLAIN ANALYZE 실행 여부. 해제: Routine Load STOP, Spark Load PK(연속 2회).
받은 질문: 없음. 못 푼 문항: 없음.
