# 2026-12-19 아침 · 밀린 복습 7 + S18 자료 5(미완료 이월)

- 학습자료(12-17 생성, pending 0/5): https://jun-su-lee.github.io/journal/starrocks/lessons/S18-storage-hierarchy/
- 문서 조회: 없음(새 자료 없음 — 밀린 복습 4개라 0-1 규칙상 복습 우선, pending_lesson도 있음)
- 12-17 저녁 ~ 12-18 저녁 미응답 → 같은 문제를 보기 순서를 섞어 이월 + S12 +14 추가
- 순서: 복습 7(밀린 것부터) → 자료 5. 팝업 4·4·4

## 복습 대상 (0-1, schedule() 기준, TODAY=12-19, 마지막 완료 단계 이후 놓친 단계만)
- 밀린: S11 +14(12-17), S15 +7(12-18), S16b +3(12-18), S17 +1(12-18) → 4개
- 오늘 예정: S12 +14
- weak: S16b 신선도(checked), S16b Rollup, S17 partition_refresh_number

## 문제
| # | 구분 | 난이도 근거 | 문제 요지 | 보기 | 정답 |
|---|---|---|---|---|---|
| Q1 | 복습 S11 | 밀린 +14, 복습 3회 → 구분형 | Debezium→MSK, Protobuf, unwrap, 토픽 30개 → PK 테이블 | A Kafka Connect 싱크 / B Routine Load / C Spark Load / 모름 | A |
| Q2 | 복습 S15 | 밀린 +7, 복습 3회 → 구분형 | JoinRuntimeFilterEvaluate≈0, 큰 쪽 전체 스캔 원인 | A Build 쪽이 너무 작음 / B enable_global_runtime_filter 기본 false / C 조인 양쪽 컬럼 타입 다름(INT vs VARCHAR) / 모름 | C |
| Q3 | 복습 S16b | 밀린 +3·weak → 객관식 | checked·staleness 없음, MV 새로고침 뒤 원본 적재, 쿼리 | A 쿼리가 새로고침 먼저 / B MV 탈락→원본 실행 / C MV 그대로 / 모름 | B |
| Q4 | 복습 S16b | weak Rollup → 객관식 | (dt,store)별 MV로 dt별 평균·고유 사용자 수 | A AVG, MAX / B AVG, COUNT(DISTINCT) / C SUM+COUNT, bitmap_union(to_bitmap) / 모름 | C |
| Q5 | 복습 S17 | 밀린 +1·weak → 객관식 | 365 파티션 변경, partition_refresh_number=10 | A 10개씩 배치로 차례로 전부 / B 10개 태스크 동시 / C 10개만, 나머지 버림 / 모름 | A |
| Q6 | 복습 S17 | 밀린 +1, 복습 0회 → 객관식 | partition_ttl='3 MONTH' | A 3개월마다 전체 새로고침 / B 3개월 지난 MV 파티션 자동 삭제(원본 그대로) / C 원본의 3개월 지난 파티션 삭제 / 모름 | B |
| Q7 | 복습 S12 | 오늘 +14, 복습 5회·최근 정답 → 설계 판단 | orders⋈users 조인 결과를 dt별 디렉터리 Parquet로 S3에 → Spark 팀이 읽음 | A EXPORT / B INSERT INTO FILES(format=parquet, partition_by=dt) / C Arrow Flight SQL로 받아 클라이언트가 파일 저장 / 모름 | B |
| Q8 | 자료 S18 §1 | 신규 | 행이 담기는 계층 순서 | A Table→Partition→Rowset→Tablet→Segment / B Table→Tablet→Partition→Segment→Rowset / C Table→Partition→Tablet→Replica→Rowset→Segment / 모름 | C |
| Q9 | 자료 S18 §2 | 신규 | FE 메타데이터에 없는 것 | A Segment 파일 목록 / B Replica가 어느 BE에 있는지 / C Tablet의 visible version / 모름 | A |
| Q10 | 자료 S18 §3 | 신규 | 적재 1회가 Tablet마다 만드는 것 | A 새 Tablet 1개 / B Rowset 1개(Segment 1개 이상) / C 크기 무관 Segment 정확히 1개 / 모름 | B |
| Q11 | 자료 S18 §3(소스 기준) | 신규 | shared-nothing BE의 Tablet 메타 저장 위치 | A Tablet 폴더 안 JSON 파일 / B FE에만 / C 같은 디스크 storage_root_path/meta의 RocksDB / 모름 | C |
| Q12 | 자료 S18 §4 | 신규 | WHERE _tablet_id_ = 123 | A 스캔하면서 평가, 읽는 Tablet 수 그대로 / B 그 Tablet만 읽어 스캔량 감소 / C virtual column은 WHERE에 못 씀 / 모름 | A |

## 해설
- Q1~Q6: 12-18 아침 노트(2026-12-18-S18-morning.md) 해설 Q1~Q6과 같음(보기 순서만 바뀜).
- Q7: 조인 결과(임의 쿼리)를 Parquet·dt별 디렉터리로 → INSERT INTO FILES(Parquet v3.2+, partition_by). EXPORT는 테이블·파티션 통째, CSV만. Arrow Flight SQL은 결과를 클라이언트로 빨리 받는 프로토콜이지 파일 내보내기 수단이 아님(클라이언트가 병목·단일 지점).
- Q8~Q12: 학습자료 1~4절(12-17 아침 노트 해설과 같음).

## 출처
- 12-17 아침 노트·12-18 아침 노트와 같음
- https://docs.starrocks.io/docs/unloading/unload_using_insert_into_files/ · https://docs.starrocks.io/docs/unloading/Export/

## 결과
