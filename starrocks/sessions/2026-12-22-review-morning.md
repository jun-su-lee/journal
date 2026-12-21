# 2026-12-22 아침 · 밀린 복습 11 + S18 자료 5(미완료)

- 학습자료(12-17 생성, pending 0/5): https://jun-su-lee.github.io/journal/starrocks/lessons/S18-storage-hierarchy/
- 밀린 복습 단원 9개(S1·S2 +30, S11·S12·S13 +14, S15·S16a +7, S16b·S17 +3) → 0-1 규칙대로 새 자료 없음, 복습 블록 확대. pending S18은 0-2 게이트라 같은 링크로 이어 감
- 문서 조회: 없음(새 자료 없음)
- 12-17 저녁부터 미응답 → 이월 문항은 보기 순서를 다시 섞음. S3 +30·S16b +7은 오늘 예정(S3은 새 문항 1개, S16b는 weak 문항으로 겸함)
- 순서: 복습 11(Q1~Q11) → 자료 5(Q12~Q16). 팝업 4·4·4·4

## 복습 대상 (0-1, schedule() 기준, TODAY=12-22)
- 밀린: S1 +30(12-21), S2 +30(12-21), S11 +14(12-17), S12 +14(12-19), S13 +14(12-20), S15 +7(12-18), S16a +7(12-20), S16b +3(12-18), S17 +3(12-20)
- 오늘 예정: S3 +30, S16b +7
- weak: S16b 신선도(checked), S16b Rollup, S17 partition_refresh_number

## 문제
| # | 구분 | 난이도 근거 | 문제 요지 | 보기 | 정답 |
|---|---|---|---|---|---|
| Q1 | 복습 S11 | 밀린 +14, 복습 3회 → 구분형 | Debezium→MSK, Protobuf, unwrap, 토픽 30개 → PK 테이블 | A Spark Load / B Kafka Connect 싱크 / C Routine Load / 모름 | B |
| Q2 | 복습 S12 | 밀린 +14, 복습 5회·최근 정답 → 설계 판단 | 조인 결과를 dt별 디렉터리 Parquet로 S3에 | A EXPORT / B Arrow Flight SQL로 받아 클라이언트 저장 / C INSERT INTO FILES(format=parquet, partition_by=dt) / 모름 | C |
| Q3 | 복습 S13 | 밀린 +14, 복습 4회 → 시나리오 | Flink 커넥터 bounded 읽기 중 BE 장애로 실패 | A checkpoint 미지원 → 처음부터 다시 / B 마지막 checkpoint부터 재개 / C 트랜잭션 exactly-once로 이어 읽음 / 모름 | A |
| Q4 | 복습 S15 | 밀린 +7, 복습 3회 → 구분형 | JoinRuntimeFilterEvaluate≈0, 큰 쪽 전체 스캔 원인 | A enable_global_runtime_filter 기본 false / B 조인 양쪽 컬럼 타입 다름(INT vs VARCHAR) / C Build 쪽이 너무 작음 / 모름 | B |
| Q5 | 복습 S16a | 밀린 +7, 복습 2회 → 구분형 | Iceberg 기반 비동기 MV를 1시간마다 | A REFRESH ASYNC … EVERY(SCHEDULE) / B ON_CHANGE / C 동기 MV / 모름 | A |
| Q6 | 복습 S16b | 밀린 +3·오늘 +7·weak → 객관식 | checked·staleness 없음, 새로고침 뒤 원본 적재, 쿼리 | A MV 그대로 / B 쿼리가 새로고침 먼저 / C MV 탈락→원본 실행 / 모름 | C |
| Q7 | 복습 S16b | weak Rollup → 객관식 | (dt,store)별 MV로 dt별 평균·고유 사용자 수 | A AVG, COUNT(DISTINCT) / B SUM+COUNT, bitmap_union(to_bitmap) / C AVG, MAX / 모름 | B |
| Q8 | 복습 S17 | 밀린 +3·weak → 객관식 | 365 파티션 변경, partition_refresh_number=10 | A 10개씩 배치로 차례로 전부 / B 10개 태스크 동시 / C 10개만, 나머지 버림 / 모름 | A |
| Q9 | 복습 S17 | 밀린 +3, 복습 0회 → 객관식 | partition_ttl='3 MONTH' | A 원본의 3개월 지난 파티션 삭제 / B 3개월마다 전체 새로고침 / C 3개월 지난 MV 파티션 자동 삭제(원본 그대로) / 모름 | C |
| Q10 | 복습 S1·S2 | 밀린 +30, 복습 4회 → 시나리오 | shared-data CN 2→6대 확장 시 일어나는 일 | A FE Follower도 같은 수로 늘려야 CN이 붙음 / B 데이터는 오브젝트 스토리지에 그대로, Tablet 담당만 바뀌어 빠르게 확장(새 CN 캐시가 비어 첫 쿼리 느릴 수 있음) / C Tablet 데이터를 새 CN으로 복사·재분배 / 모름 | B |
| Q11 | 복습 S3 | 오늘 +30, 복습 5회·최근 정답 → 면접형 | 최신 값 유지에 Unique Key/Aggregate(REPLACE) 대신 PK 테이블을 고르는 이유 | A PK 테이블은 읽을 때만 버전 병합해서 적재가 빠름 / B Unique Key는 정렬 키를 못 가져서 / C PK 테이블은 쓸 때 옛 행을 delete 표시+새 행 insert(merge-on-write)라 읽을 때 병합이 없어 쿼리가 빠르고 조건 푸시다운이 잘 됨 / 모름 | C |
| Q12 | 자료 S18 §1 | 신규 | 행이 담기는 계층 순서 | A Table→Partition→Tablet→Replica→Rowset→Segment / B Table→Partition→Rowset→Tablet→Segment / C Table→Tablet→Partition→Segment→Rowset / 모름 | A |
| Q13 | 자료 S18 §2 | 신규 | FE 메타데이터에 없는 것 | A Replica가 어느 BE에 있는지 / B Tablet의 visible version / C Segment 파일 목록 / 모름 | C |
| Q14 | 자료 S18 §3 | 신규 | 적재 1회가 Tablet마다 만드는 것 | A 새 Tablet 1개 / B Rowset 1개(Segment 1개 이상) / C 크기 무관 Segment 정확히 1개 / 모름 | B |
| Q15 | 자료 S18 §3(소스 기준) | 신규 | shared-nothing BE의 Tablet 메타 저장 위치 | A 같은 디스크 storage_root_path/meta의 RocksDB / B Tablet 폴더 안 JSON 파일 / C FE에만 / 모름 | A |
| Q16 | 자료 S18 §4 | 신규 | WHERE _tablet_id_ = 123 | A 그 Tablet만 읽어 스캔량 감소 / B virtual column은 WHERE에 못 씀 / C 스캔하면서 평가, 읽는 Tablet 수 그대로 / 모름 | C |

## 해설
- Q1~Q10: 2026-12-21-review-morning.md(Q1~Q10) 해설과 같음(보기 순서만 바뀜).
- Q11: PK 테이블은 적재 시 PK 인덱스로 옛 행을 찾아 delete 표시(DelVector)하고 새 행을 쓰는 merge-on-write라, 쿼리 때 여러 버전을 병합할 필요가 없어 읽기가 빠르고 조건·집계 푸시다운이 된다. Unique Key·Aggregate(REPLACE)는 merge-on-read라 읽을 때 같은 키 버전을 병합해야 해서 느리다(A는 거꾸로). B: 두 테이블 모두 정렬 키가 있다(Unique Key는 키 컬럼이 곧 정렬 키). ([S3 노트](../notes/s03-table-types.md))
- Q12~Q16: 학습자료 1~4절(2026-12-17-S18-morning.md 해설과 같음).

## 출처
- [Table types / Primary Key table](https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/)
- 나머지는 12-17~12-21 아침 노트와 같음

## 결과
