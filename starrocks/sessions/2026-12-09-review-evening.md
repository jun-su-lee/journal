# 2026-12-09 저녁 — 복습 회차 (12문제)

- 미완료 학습자료: 없음(S14 아침에 완료, next_unit S15)
- 학습자료(오늘 배운 단원): https://jun-su-lee.github.io/journal/starrocks/lessons/S14-query-plan-profile-cbo/
- 문서: GitHub StarRocks/starrocks docs/en sparse clone 성공(WebFetch 미사용). 확인 — hybrid_table.md(v3.2.3+, PK 테이블만, Short Circuit = WHERE에 PK 전부 + `=`/`IN`), rejected_records.md(`enable_rejected_record_sync` BE 설정 + `log_rejected_record_num`, max_filter_ratio > 0), Spark_connector.md(`starrocks.filter.query.in.max.count` 기본 100), Flink_connector.md(읽기 checkpoint 미지원).

## 복습 대상 (schedule() 기준, TODAY=12-09)
- 밀린 복습: 없음(모든 단원이 현재 단계 완료)
- 오늘 예정: S14(+0)
- 약점: Fragment 경계, EXPLAIN ANALYZE 실행 여부, strict mode, 압축, filter.query, Flink 읽기 checkpoint
- evening_supplements: Hybrid row-column, Rejected records (12-07 저녁에 냈지만 미참여 → 처음 푸는 개념)
- 내일 예정: S11(+7, 12-10)

## 문제 (모두 객관식, D = 모름)

> 처음 보낸 묶음의 답 형식 예시에 실수로 실제 정답 순서를 넣었음 → 즉시 정정 메시지를 보내고 **보기 순서를 섞어 재출제**. 아래 정답은 재출제본 기준. 해설 메모의 보기 글자는 처음 묶음 기준.
| # | 단원 | 난이도 근거 | 문제 요지 | 정답 |
|---|---|---|---|---|
| Q1 | S14 | +0 첫 복습 + weak(Fragment) | Fragment가 나뉘는 기준 | A) EXCHANGE 지점 |
| Q2 | S14 | weak(EXPLAIN ANALYZE) | 1시간 INSERT에 EXPLAIN ANALYZE | B) 실제 실행(부하 1시간) + 내부 테이블 INSERT는 abort |
| Q3 | S14 | +0 핵심 확인 | Instance·Driver 나눠 보기 | C) pipeline_profile_level = 2 |
| Q4 | S14 | +0 핵심 확인 | PendingTime 큼 | A) 입력 비었거나 출력 꽉 참 → 앞·뒤 대기 |
| Q5 | S14 | +0 핵심 확인 | 대량 적재 직후 계획 이상 | C) 큰 테이블 자동 수집 12시간 간격 → ANALYZE TABLE |
| Q6 | S12 | weak(strict, 연속 1) | 기본 strict, nullable INT에 'abc' | A) NULL로 적재 |
| Q7 | 보충 압축 | weak(연속 리셋 후 변형 ✅) | compression 변경 | C) CREATE 때만, 새 테이블로 이관 |
| Q8 | S13 | weak(filter.query, 연속 1) | dt 조건 + IN 150개 | B) dt는 StarRocks 프루닝, IN은 한도 100 초과로 Spark |
| Q9 | S13 | weak(Flink 읽기, 연속 1) | 읽기 작업 실패 | A) checkpoint 미지원 → 재실행 |
| Q10 | 보충 hybrid | 신규 | column_with_row 가능 테이블 | A) Primary Key 테이블만 |
| Q11 | 보충 hybrid | 신규 | Short Circuit 조건 | C) WHERE에 PK 전부 + `=`/`IN` |
| Q12 | 보충 rejected | 신규 | 불량 행 SQL 조회·재적재 | A) `_statistics_.rejected_records` |

## 해설 메모
- Q2: B는 그냥 EXPLAIN(실행 안 함), C는 EXPLAIN ANALYZE가 커밋까지 한다는 오해. 외부 카탈로그 테이블은 abort 대상이 아님(default catalog 내부 테이블만).
- Q5: 히스토그램·다중 컬럼 통계는 자동 수집 안 함. CBO는 v1.19부터 기본 켜짐.
- Q6: 켜짐이면 필터(A), NOT NULL 컬럼이면 에러 행. 전체 실패는 필터 비율이 max_filter_ratio를 넘을 때.
- Q8: `starrocks.filter.query.in.max.count` 기본 100.
- Q11: WHERE에 PK 외 컬럼이 더 있어도 됨. EXPLAIN에 `Short Circuit Scan: true`로 확인.

## 출처
- https://docs.starrocks.io/docs/best_practices/query_tuning/query_planning/
- https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_overview/
- https://docs.starrocks.io/docs/using_starrocks/Cost_based_optimizer/
- https://docs.starrocks.io/docs/loading/strict_mode/
- https://docs.starrocks.io/docs/table_design/data_compression/
- https://docs.starrocks.io/docs/unloading/Spark_connector/
- https://docs.starrocks.io/docs/unloading/Flink_connector/
- https://docs.starrocks.io/docs/table_design/hybrid_table/
- https://docs.starrocks.io/docs/loading/loading_introduction/rejected_records/

## 결과
