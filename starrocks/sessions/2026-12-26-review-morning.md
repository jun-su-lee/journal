# 2026-12-26 아침 · 밀린 복습 15 + S18 자료 5(미완료)

- 학습자료(12-17 생성, pending 0/5): https://jun-su-lee.github.io/journal/starrocks/lessons/S18-storage-hierarchy/
- 밀린 복습 단원 14개(S1~S6 +30, S11~S15 +14, S16a·S16b·S17 +7) → 0-1 규칙대로 새 자료 없음. pending S18은 0-2 게이트라 같은 링크로 이어 감
- 오늘 예정: 없음(S6·S15는 어제 예정분이 밀림)
- 문서 조회: 없음(새 자료 없음)
- 12-17 저녁부터 미응답 → 이월 문항은 보기 순서를 다시 섞음
- 순서: 복습 15(Q1~Q15) → 자료 5(Q16~Q20). 팝업 4·4·4·4·4

## 복습 대상 (0-1, schedule() 기준, TODAY=12-26)
- 밀린: S1 +30(12-21), S2 +30(12-21), S3 +30(12-22), S4 +30(12-23), S5 +30(12-24), S11 +14(12-17), S12 +14(12-19), S13 +14(12-20), S14 +14(12-23), S16a +7(12-20), S16b +7(12-22), S17 +7(12-24, +3도 놓침), S6 +30(12-25), S15 +14(12-25)
- 오늘 예정: 없음
- weak: S16b 신선도(checked), S16b Rollup, S17 partition_refresh_number

## 문제
| # | 구분 | 난이도 근거 | 문제 요지 | 보기 | 정답 |
|---|---|---|---|---|---|
| Q1 | 복습 S1·S2 | 밀린 +30, 복습 4회 → 시나리오 | shared-data CN 2→6대 확장 시 일어나는 일 | A FE Follower도 같은 수로 늘려야 CN이 붙음 / B 데이터는 오브젝트 스토리지에 그대로, Tablet 담당만 바뀌어 빠르게 확장(새 CN 캐시가 비어 첫 쿼리 느릴 수 있음) / C Tablet 데이터를 새 CN으로 복사·재분배 / 모름 | B |
| Q2 | 복습 S3 | 밀린 +30, 복습 5회 → 면접형 | 최신 값 유지에 Unique Key/Aggregate(REPLACE) 대신 PK 테이블을 고르는 이유 | A 쓸 때 옛 행 delete 표시+새 행(merge-on-write) → 읽을 때 병합 없음, 푸시다운 잘 됨 / B PK 테이블은 읽을 때만 버전 병합해 적재가 빠름 / C Unique Key는 정렬 키를 못 가져서 / 모름 | A |
| Q3 | 복습 S4 | 밀린 +30, 복습 5회 → 설계 판단 | Duplicate Key 로그 테이블, user_id 해시 버킷인데 헤비 유저로 일부 Tablet만 비대, 버킷 키를 조인·필터에 안 씀 | A 버킷 수만 늘림 / B 파티션을 시간 단위로 더 잘게 / C 고르게 분포하는 키(복합 키)로 바꾸거나 Random bucketing으로 전환 / 모름 | C |
| Q4 | 복습 S5 | 밀린 +30, 복습 5회 → 설계 판단 | 정렬 키 (dt, user_id, event_type), WHERE user_id = 42만 → prefix index? | A 아니오, 정렬 키 앞쪽부터 맞아야 효과 / B 예, 위치 무관 / C user_id가 36바이트 넘어 항상 무시 / 모름 | A |
| Q5 | 복습 S11 | 밀린 +14, 복습 3회 → 구분형 | Debezium→MSK, Protobuf, unwrap, 토픽 30개 → PK 테이블 | A Routine Load / B Kafka Connect 싱크 / C Spark Load / 모름 | B |
| Q6 | 복습 S12 | 밀린 +14, 복습 5회 → 설계 판단 | 조인 결과를 dt별 디렉터리 Parquet로 S3에 | A EXPORT / B Arrow Flight SQL로 받아 클라이언트 저장 / C INSERT INTO FILES(format=parquet, partition_by=dt) / 모름 | C |
| Q7 | 복습 S13 | 밀린 +14, 복습 4회 → 시나리오 | Flink 커넥터 bounded 읽기 중 BE 장애로 실패 | A checkpoint 미지원 → 처음부터 다시 / B 마지막 checkpoint부터 재개 / C 트랜잭션 exactly-once로 이어 읽음 / 모름 | A |
| Q8 | 복습 S14 | 밀린 +14, 복습 5회 → 시나리오 | EXPLAIN cardinality 추정이 크게 틀리고 큰 테이블이 Build 쪽. 첫 조치 | A 조인 힌트로 순서 고정 / B ANALYZE TABLE로 통계(필요하면 FULL·히스토그램) 수집 후 다시 EXPLAIN / C enable_profile만 켜고 다시 실행 / 모름 | B |
| Q9 | 복습 S16a | 밀린 +7, 복습 2회 → 구분형 | Iceberg 기반 비동기 MV를 1시간마다 | A REFRESH ASYNC … EVERY(SCHEDULE) / B ON_CHANGE / C 동기 MV / 모름 | A |
| Q10 | 복습 S16b | 밀린 +7·weak → 객관식 | checked·staleness 없음, 새로고침 뒤 원본 적재, 쿼리 | A MV 그대로 / B 쿼리가 새로고침 먼저 / C MV 탈락→원본 실행 / 모름 | C |
| Q11 | 복습 S16b | weak Rollup → 객관식 | (dt,store)별 MV로 dt별 평균·고유 사용자 수 | A AVG, COUNT(DISTINCT) / B SUM+COUNT, bitmap_union(to_bitmap) / C AVG, MAX / 모름 | B |
| Q12 | 복습 S17 | 밀린 +7·weak → 객관식 | 365 파티션 변경, partition_refresh_number=10 | A 10개씩 배치로 차례로 전부 / B 10개 태스크 동시 / C 10개만, 나머지 버림 / 모름 | A |
| Q13 | 복습 S17 | 밀린 +7, 복습 0회 → 객관식 | partition_ttl='3 MONTH' | A 원본의 3개월 지난 파티션 삭제 / B 3개월마다 전체 새로고침 / C 3개월 지난 MV 파티션 자동 삭제(원본 그대로) / 모름 | C |
| Q14 | 복습 S6 | 밀린 +30, 복습 4회, 정정 이력 → 설계 판단 | 운영 중 PK 테이블(PK=order_id): 정렬 키를 (store_id, dt)로, PK를 (order_id, dt)로 바꾸고 싶다 | A 정렬 키는 ALTER TABLE … ORDER BY로 가능, PK는 못 바꿔 새 테이블+INSERT SELECT / B 둘 다 재생성 필요 / C 둘 다 ALTER로 가능 / 모름 | A |
| Q15 | 복습 S15 | 밀린 +14, 복습 3회 → 구분형 | JoinRuntimeFilterEvaluate≈0, 큰 쪽 전체 스캔 원인 | A Build 쪽이 너무 작음 / B enable_global_runtime_filter 기본 false / C 조인 양쪽 컬럼 타입 다름(INT vs VARCHAR) / 모름 | C |
| Q16 | 자료 S18 §1 | 신규 | 행이 담기는 계층 순서 | A Table→Partition→Rowset→Tablet→Segment / B Table→Tablet→Partition→Segment→Rowset / C Table→Partition→Tablet→Replica→Rowset→Segment / 모름 | C |
| Q17 | 자료 S18 §2 | 신규 | FE 메타데이터에 없는 것 | A Replica가 어느 BE에 있는지 / B Segment 파일 목록 / C Tablet의 visible version / 모름 | B |
| Q18 | 자료 S18 §3 | 신규 | 적재 1회가 Tablet마다 만드는 것 | A Rowset 1개(Segment 1개 이상) / B 새 Tablet 1개 / C 크기 무관 Segment 정확히 1개 / 모름 | A |
| Q19 | 자료 S18 §3(소스 기준) | 신규 | shared-nothing BE의 Tablet 메타 저장 위치 | A Tablet 폴더 안 JSON 파일 / B 같은 디스크 storage_root_path/meta의 RocksDB / C FE에만 / 모름 | B |
| Q20 | 자료 S18 §4 | 신규 | WHERE _tablet_id_ = 123 | A 스캔하면서 평가, 읽는 Tablet 수 그대로 / B 그 Tablet만 읽어 스캔량 감소 / C virtual column은 WHERE에 못 씀 / 모름 | A |

## 해설
- Q14: 2026-12-25-review-morning.md Q14 해설과 같음.
- Q1~Q3·Q5~Q13·Q15: 2026-12-22-review-morning.md·2026-12-24-review-morning.md 해설과 같음(보기 순서만 바뀜).
- Q4: 2026-12-24-review-morning.md Q14 해설과 같음.
- Q16~Q20: 학습자료 1~4절(2026-12-17-S18-morning.md 해설과 같음).

## 출처
- [Primary Key table](https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/)
- 나머지는 12-17~12-25 아침 노트와 같음

## 결과
