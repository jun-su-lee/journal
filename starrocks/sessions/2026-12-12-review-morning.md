# 2026-12-12 아침 · 복습 12 → S16 자료 문제(미완료 8)

- 학습자료(pending, 새 자료 없음): https://jun-su-lee.github.io/journal/starrocks/lessons/S16-materialized-views-rewrite/
- 12-11 아침·저녁 미응답 → pending_lesson S16 0/8 그대로. 문서 조회 없음(새 자료 없음)

## 복습 대상 (0-1, schedule() 기준)
- 밀린 복습 2: S7 +14(12-11), S15 +0(12-11) → 복습 블록 8문제 이상
- 오늘 예정: S12 +7, S14 +3, S15 +1
- weak: S15 Colocate Unstable·RF 방향·Join 힌트·Skew V2·프루닝·Hybrid, strict(연속 1), Flink 읽기(연속 1), Profile 설정(연속 1), Active/Pending(연속 1)

## 묶음 ① 복습 (12)
| # | 단원 | 난이도 근거 | 문제 요지 | 정답 |
|---|---|---|---|---|
| Q1 | S7 | 밀린 +14, 복습 3회 → 시나리오 객관식 | Stream Load Success인데 행 수 적음 — 원인이 아닌 것 | D) 타임아웃으로 일부 행만 커밋(적재는 all-or-nothing) |
| Q2 | S7 | 밀린 +14 | Merge Commit으로 묶인 요청 중 하나 실패 | B) 묶인 전체 실패 |
| Q3 | S15 | 밀린 +0, weak Colocate | BE 장애 다음 날 EXPLAIN colocate false(group is not stable) 이유 | A) 복구·균형 조정으로 복제본 이동 중(Unstable) |
| Q4 | S15 | weak RF 방향 | orders(10억) JOIN dim_store(100, region 필터) — 어느 스캔이 걸러지나 | A) orders 스캔이 dim_store 키로 |
| Q5 | S15 | weak Join 힌트 | 조인 힌트 쓸 때 주의 | A) Join Reorder 안 함 → 작은 표를 오른쪽에 직접 |
| Q6 | S15 | weak Skew V2 | 쏠린 값 처리 방식 | A) 쏠린 값만 Broadcast + 나머지 Shuffle → UNION |
| Q7 | S15 | weak 프루닝 | B가 조인에서 빠지는 경우 | A) LEFT JOIN·B PK 표(키=PK)·B 컬럼 안 씀·enable_cbo_table_prune=true |
| Q8 | S15 | weak Hybrid | PK(user_id, ts) Short Circuit 타는 WHERE | A) user_id = 1 AND ts IN (...) |
| Q9 | S12 | 오늘 +7, weak strict | strict_mode=true·max_filter_ratio=0.1, 1000행 중 'abc' 5행(nullable INT) | A) 5행 필터, 995행 적재 |
| Q10 | S14 | 오늘 +3, weak Active/Pending | AGGREGATE ActiveTime 큼, SCAN PendingTime 큼 → 범인 | A) AGGREGATE |
| Q11 | S14 | weak Profile 설정 | 느린 쿼리만 자동으로 Profile 남기기 | A) big_query_profile_threshold |
| Q12 | S13 | weak Flink 읽기 | Flink로 StarRocks 읽던 작업 중간 실패 | B) 작업을 다시 만들어 처음부터(읽기는 checkpoint 미지원) |

## 묶음 ② 자료 문제 (S16, 미완료 8) — 12-11 아침 기록의 S1~S8 그대로
| # | 섹션 | 문제 요지 | 정답 |
|---|---|---|---|
| S1 | 2 동기 MV | 동기 MV 갱신 시점 | A) 원본 적재 때 같은 트랜잭션에서 함께 |
| S2 | 2 동기 MV | 동기 MV로 만들 수 있는 것 | C) store_id별 SUM(sale_amt) GROUP BY |
| S3 | 표 비교 | 비동기 MV만 되는 것 | B) Iceberg 표 + 내부 표 조인 결과 저장 |
| S4 | 3 새로고침 | Iceberg 원본, 매시간 | B) SCHEDULE EVERY (INTERVAL 1 HOUR) |
| S5 | 3 새로고침 | 만들 때 계산 부담 피하기 | A) DEFERRED |
| S6 | 4-1 리라이트 | MV(store, day SUM)로 리라이트되는 쿼리 | A) store별 SUM |
| S7 | 4-2 일관성 | 기본 설정, 파티션 없는 내부 표 MV, 새로고침 전 | B) MV 후보 제외 → 원본으로 계산 |
| S8 | 보충 | 걸러진 행 보고 재적재 | A) _statistics_.rejected_records |

## 해설 메모
- Q1: 적재는 적격 행 기준 all-or-nothing. 행이 적은 건 필터(max_filter_ratio)·WHERE unselected·같은 키 병합.
- Q2: Merge Commit(v3.4.0, Beta)은 묶인 요청 하나가 실패하면 전체 실패, label은 서버 부여.
- Q3: 버킷 컬럼 이름·파티션 수는 CGS 아님. Unstable이면 일반 조인으로 떨어짐.
- Q9: strict 켜짐 → 변환 실패 행 필터, 5/1000=0.5% ≤ 10% → 성공. 꺼짐(기본)이면 NULL 적재.
- Q10: ActiveTime 큼 = 직접 계산(범인), PendingTime 큼 = 앞·뒤를 기다림(피해자).
- Q11: enable_profile은 전부, big_query_profile_threshold는 그 시간 넘는 쿼리만, pipeline_profile_level은 보기 방식.

## 출처
- https://docs.starrocks.io/docs/loading/StreamLoad/ · https://docs.starrocks.io/docs/loading/InsertInto/
- https://docs.starrocks.io/docs/using_starrocks/Colocate_join/ · https://docs.starrocks.io/docs/using_starrocks/skew_join_v2/ · https://docs.starrocks.io/docs/using_starrocks/accelerate-cardinality-preserving-joins/ · https://docs.starrocks.io/docs/table_design/hybrid_table/
- https://docs.starrocks.io/docs/loading/load_concept/strict_mode/ · https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_overview/ · https://docs.starrocks.io/docs/unloading/Flink_connector/
- (S16) https://docs.starrocks.io/docs/using_starrocks/Materialized_view-single_table/ · https://docs.starrocks.io/docs/using_starrocks/async_mv/Materialized_view/

## 결과
