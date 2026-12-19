# 2026-12-20 아침 · 밀린 복습 9 + S18 자료 5(미완료)

- 학습자료(12-17 생성, pending 0/5): https://jun-su-lee.github.io/journal/starrocks/lessons/S18-storage-hierarchy/
- 밀린 복습 단원 4개(S11·S12·S15·S16b) → 0-1 규칙대로 새 자료 없음, 복습 블록 확대. pending S18은 0-2 게이트라 같은 링크로 이어 감
- 문서 조회: 없음(새 자료 없음)
- 12-17 아침부터 미응답 → 이월 문항은 보기 순서를 다시 섞음. S13(+14)·S16a(+7)·S17(+3)은 오늘 예정이라 새 문항 추가
- 순서: 복습 9(Q1~Q9) → 자료 5(Q10~Q14). 팝업 4·4·4·2

## 복습 대상 (0-1, schedule() 기준, TODAY=12-20)
- 밀린: S11 +14(12-17), S12 +14(12-19), S15 +7(12-18), S16b +3(12-18)
- 오늘 예정: S13 +14, S16a +7, S17 +3(+0·+1도 놓침 — 가장 최근 단계만 셈)
- weak: S16b 신선도(checked), S16b Rollup, S17 partition_refresh_number

## 문제
| # | 구분 | 난이도 근거 | 문제 요지 | 보기 | 정답 |
|---|---|---|---|---|---|
| Q1 | 복습 S11 | 밀린 +14, 복습 3회 → 구분형 | Debezium→MSK, Protobuf, unwrap, 토픽 30개 → PK 테이블 | A Kafka Connect 싱크 / B Routine Load / C Spark Load / 모름 | A |
| Q2 | 복습 S12 | 밀린 +14, 복습 5회·최근 정답 → 설계 판단 | orders⋈users 조인 결과를 dt별 디렉터리 Parquet로 S3에 → Spark 팀이 읽음 | A EXPORT / B INSERT INTO FILES(format=parquet, partition_by=dt) / C Arrow Flight SQL로 받아 클라이언트가 저장 / 모름 | B |
| Q3 | 복습 S15 | 밀린 +7, 복습 3회 → 구분형 | JoinRuntimeFilterEvaluate≈0, 큰 쪽 전체 스캔 원인 | A enable_global_runtime_filter 기본 false / B Build 쪽이 너무 작음 / C 조인 양쪽 컬럼 타입 다름(INT vs VARCHAR) / 모름 | C |
| Q4 | 복습 S16b | 밀린 +3·weak → 객관식 | checked·staleness 없음, MV 새로고침 뒤 원본 적재, 쿼리 | A 쿼리가 새로고침 먼저 / B MV 탈락→원본 실행 / C MV 그대로 / 모름 | B |
| Q5 | 복습 S16b | weak Rollup → 객관식 | (dt,store)별 MV로 dt별 평균·고유 사용자 수 | A AVG, COUNT(DISTINCT) / B AVG, MAX / C SUM+COUNT, bitmap_union(to_bitmap) / 모름 | C |
| Q6 | 복습 S17 | 오늘 +3·weak → 객관식 | 365 파티션 변경, partition_refresh_number=10 | A 10개 태스크 동시 / B 10개만, 나머지 버림 / C 10개씩 배치로 차례로 전부 / 모름 | C |
| Q7 | 복습 S17 | 오늘 +3, 복습 0회 → 객관식 | partition_ttl='3 MONTH' | A 3개월 지난 MV 파티션 자동 삭제(원본 그대로) / B 원본의 3개월 지난 파티션 삭제 / C 3개월마다 전체 새로고침 / 모름 | A |
| Q8 | 복습 S13 | 오늘 +14, 복습 4회, 과거 weak(읽기 checkpoint) → 시나리오 | Flink 커넥터 bounded 읽기 중 BE 장애로 작업 실패 → 어떻게 되나 | A 마지막 checkpoint부터 재개 / B 읽기는 checkpoint 미지원 → 작업을 처음부터 다시 / C 쓰기처럼 트랜잭션으로 exactly-once, 이어서 읽음 / 모름 | B |
| Q9 | 복습 S16a | 오늘 +7, 복습 2회 → 구분형 | Iceberg 테이블 기반 비동기 MV를 1시간마다 갱신 | A REFRESH ASYNC … EVERY(SCHEDULE) / B ON_CHANGE(원본 변경 감지) / C 동기 MV로 만듦 / 모름 | A |
| Q10 | 자료 S18 §1 | 신규 | 행이 담기는 계층 순서 | A Table→Tablet→Partition→Segment→Rowset / B Table→Partition→Tablet→Replica→Rowset→Segment / C Table→Partition→Rowset→Tablet→Segment / 모름 | B |
| Q11 | 자료 S18 §2 | 신규 | FE 메타데이터에 없는 것 | A Segment 파일 목록 / B Replica가 어느 BE에 있는지 / C Tablet의 visible version / 모름 | A |
| Q12 | 자료 S18 §3 | 신규 | 적재 1회가 Tablet마다 만드는 것 | A 새 Tablet 1개 / B 크기 무관 Segment 정확히 1개 / C Rowset 1개(Segment 1개 이상) / 모름 | C |
| Q13 | 자료 S18 §3(소스 기준) | 신규 | shared-nothing BE의 Tablet 메타 저장 위치 | A Tablet 폴더 안 JSON 파일 / B FE에만 / C 같은 디스크 storage_root_path/meta의 RocksDB / 모름 | C |
| Q14 | 자료 S18 §4 | 신규 | WHERE _tablet_id_ = 123 | A 그 Tablet만 읽어 스캔량 감소 / B virtual column은 WHERE에 못 씀 / C 스캔하면서 평가, 읽는 Tablet 수 그대로 / 모름 | C |

## 해설
- Q1~Q7: 2026-12-18-S18-morning.md 해설 Q1~Q6, 2026-12-19-review-morning.md 해설 Q7과 같음(보기 순서만 바뀜).
- Q8: Flink 커넥터 읽기는 checkpoint 미지원 → 실패하면 일관성 보장이 없고 작업을 다시 만들어 처음부터 읽는다. exactly-once는 쓰기(Stream Load 트랜잭션 + checkpoint) 쪽 이야기. 암기: 쓰기만 checkpoint, 읽기는 처음부터. ([S13 노트 §3](../notes/s13-loading-synthesis-readers.md))
- Q9: ON_CHANGE는 내부 테이블 변경 감지용이라 외부 카탈로그 원본엔 못 쓴다 → SCHEDULE(EVERY 1 HOUR)이나 MANUAL. 동기 MV는 내부 테이블 1개만, 외부 카탈로그 불가. ([S16a 노트 §2](../notes/s16a-mv-sync-async.md))
- Q10~Q14: 학습자료 1~4절(2026-12-17-S18-morning.md 해설과 같음).

## 출처
- [Load data from Kafka / Kafka connector](https://docs.starrocks.io/docs/loading/Kafka-connector-starrocks/)
- [Read data from StarRocks using Flink connector](https://docs.starrocks.io/docs/unloading/Flink_connector/)
- [Asynchronous materialized views](https://docs.starrocks.io/docs/using_starrocks/async_mv/Materialized_view/)
- 나머지는 12-17·12-18·12-19 아침 노트와 같음

## 결과
