# 2026-12-21 아침 · 밀린 복습 10 + S18 자료 5(미완료)

- 학습자료(12-17 생성, pending 0/5): https://jun-su-lee.github.io/journal/starrocks/lessons/S18-storage-hierarchy/
- 밀린 복습 단원 7개(S11·S12·S13·S15·S16a·S16b·S17) → 0-1 규칙대로 새 자료 없음, 복습 블록 확대. pending S18은 0-2 게이트라 같은 링크로 이어 감
- 문서 조회: 없음(새 자료 없음)
- 12-17 저녁부터 미응답 → 이월 문항은 보기 순서를 다시 섞음. S1·S2(+30)는 오늘 예정이라 새 문항 1개(묶음)
- 순서: 복습 10(Q1~Q10) → 자료 5(Q11~Q15). 팝업 4·4·4·3

## 복습 대상 (0-1, schedule() 기준, TODAY=12-21)
- 밀린: S11 +14(12-17), S12 +14(12-19), S13 +14(12-20), S15 +7(12-18), S16a +7(12-20), S16b +3(12-18), S17 +3(12-20)
- 오늘 예정: S1 +30, S2 +30
- weak: S16b 신선도(checked), S16b Rollup, S17 partition_refresh_number

## 문제
| # | 구분 | 난이도 근거 | 문제 요지 | 보기 | 정답 |
|---|---|---|---|---|---|
| Q1 | 복습 S11 | 밀린 +14, 복습 3회 → 구분형 | Debezium→MSK, Protobuf, unwrap, 토픽 30개 → PK 테이블 | A Routine Load / B Spark Load / C Kafka Connect 싱크 / 모름 | C |
| Q2 | 복습 S12 | 밀린 +14, 복습 5회·최근 정답 → 설계 판단 | 조인 결과를 dt별 디렉터리 Parquet로 S3에 | A INSERT INTO FILES(format=parquet, partition_by=dt) / B EXPORT / C Arrow Flight SQL로 받아 클라이언트 저장 / 모름 | A |
| Q3 | 복습 S13 | 밀린 +14, 복습 4회 → 시나리오 | Flink 커넥터 bounded 읽기 중 BE 장애로 실패 | A 마지막 checkpoint부터 재개 / B checkpoint 미지원 → 처음부터 다시 / C 트랜잭션 exactly-once로 이어 읽음 / 모름 | B |
| Q4 | 복습 S15 | 밀린 +7, 복습 3회 → 구분형 | JoinRuntimeFilterEvaluate≈0, 큰 쪽 전체 스캔 원인 | A 조인 양쪽 컬럼 타입 다름(INT vs VARCHAR) / B enable_global_runtime_filter 기본 false / C Build 쪽이 너무 작음 / 모름 | A |
| Q5 | 복습 S16a | 밀린 +7, 복습 2회 → 구분형 | Iceberg 기반 비동기 MV를 1시간마다 | A ON_CHANGE / B 동기 MV / C REFRESH ASYNC … EVERY(SCHEDULE) / 모름 | C |
| Q6 | 복습 S16b | 밀린 +3·weak → 객관식 | checked·staleness 없음, 새로고침 뒤 원본 적재, 쿼리 | A 쿼리가 새로고침 먼저 / B MV 탈락→원본 실행 / C MV 그대로 / 모름 | B |
| Q7 | 복습 S16b | weak Rollup → 객관식 | (dt,store)별 MV로 dt별 평균·고유 사용자 수 | A SUM+COUNT, bitmap_union(to_bitmap) / B AVG, COUNT(DISTINCT) / C AVG, MAX / 모름 | A |
| Q8 | 복습 S17 | 밀린 +3·weak → 객관식 | 365 파티션 변경, partition_refresh_number=10 | A 10개 태스크 동시 / B 10개만, 나머지 버림 / C 10개씩 배치로 차례로 전부 / 모름 | C |
| Q9 | 복습 S17 | 밀린 +3, 복습 0회 → 객관식 | partition_ttl='3 MONTH' | A 원본의 3개월 지난 파티션 삭제 / B 3개월 지난 MV 파티션 자동 삭제(원본 그대로) / C 3개월마다 전체 새로고침 / 모름 | B |
| Q10 | 복습 S1·S2 | 오늘 +30, 복습 4회 → 시나리오 | shared-data 클러스터 CN 2→6대 확장 시 일어나는 일 | A 데이터는 오브젝트 스토리지에 그대로, Tablet 담당만 바뀌어 빠르게 확장(새 CN은 캐시가 비어 첫 쿼리 느릴 수 있음) / B Tablet 데이터를 새 CN으로 복사·재분배하느라 오래 걸림 / C FE Follower도 같은 수로 늘려야 CN이 붙음 / 모름 | A |
| Q11 | 자료 S18 §1 | 신규 | 행이 담기는 계층 순서 | A Table→Partition→Rowset→Tablet→Segment / B Table→Tablet→Partition→Segment→Rowset / C Table→Partition→Tablet→Replica→Rowset→Segment / 모름 | C |
| Q12 | 자료 S18 §2 | 신규 | FE 메타데이터에 없는 것 | A Replica가 어느 BE에 있는지 / B Segment 파일 목록 / C Tablet의 visible version / 모름 | B |
| Q13 | 자료 S18 §3 | 신규 | 적재 1회가 Tablet마다 만드는 것 | A Rowset 1개(Segment 1개 이상) / B 새 Tablet 1개 / C 크기 무관 Segment 정확히 1개 / 모름 | A |
| Q14 | 자료 S18 §3(소스 기준) | 신규 | shared-nothing BE의 Tablet 메타 저장 위치 | A Tablet 폴더 안 JSON 파일 / B 같은 디스크 storage_root_path/meta의 RocksDB / C FE에만 / 모름 | B |
| Q15 | 자료 S18 §4 | 신규 | WHERE _tablet_id_ = 123 | A 그 Tablet만 읽어 스캔량 감소 / B virtual column은 WHERE에 못 씀 / C 스캔하면서 평가, 읽는 Tablet 수 그대로 / 모름 | C |

## 해설
- Q1~Q9: 2026-12-20-review-morning.md 해설과 같음(보기 순서만 바뀜).
- Q10: shared-data는 데이터의 원본이 오브젝트 스토리지에 있고 CN은 무상태(로컬 디스크는 캐시)라 CN을 늘리면 Tablet을 어느 CN이 맡을지만 다시 정하면 된다 → 데이터 복사·재분배 없이 빠르게 확장. 대신 새 CN의 로컬 캐시는 비어 있어 처음 쿼리는 오브젝트 스토리지에서 읽느라 느릴 수 있다. B는 shared-nothing BE를 늘릴 때 이야기(복제본 balance). C: FE 수는 CN 수와 무관. ([S1 노트](../notes/s01-architecture.md), [S2 노트](../notes/s02-deployment.md))
- Q11~Q15: 학습자료 1~4절(2026-12-17-S18-morning.md 해설과 같음).

## 출처
- [Architecture](https://docs.starrocks.io/docs/introduction/Architecture/)
- [Deploy shared-data StarRocks](https://docs.starrocks.io/docs/deployment/shared_data/shared_data/)
- 나머지는 12-17~12-20 아침 노트와 같음

## 결과
