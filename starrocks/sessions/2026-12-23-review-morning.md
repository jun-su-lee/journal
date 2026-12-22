# 2026-12-23 아침 · 밀린 복습 13 + S18 자료 5(미완료)

- 학습자료(12-17 생성, pending 0/5): https://jun-su-lee.github.io/journal/starrocks/lessons/S18-storage-hierarchy/
- 밀린 복습 단원 10개(S1·S2·S3 +30, S11·S12·S13 +14, S15·S16a·S16b +7, S17 +3) → 0-1 규칙대로 새 자료 없음(영상·그림카드도 새 자료가 없어 만들지 않음). pending S18은 0-2 게이트라 같은 링크로 이어 감
- 문서 조회: 없음(새 자료 없음)
- 12-17 저녁부터 미응답 → 이월 문항은 보기 순서를 다시 섞음. 오늘 예정 S4 +30·S14 +14는 새 문항 1개씩
- 순서: 복습 13(Q1~Q13) → 자료 5(Q14~Q18). 팝업 4·4·4·4·2

## 복습 대상 (0-1, schedule() 기준, TODAY=12-23)
- 밀린: S1 +30(12-21), S2 +30(12-21), S3 +30(12-22), S11 +14(12-17), S12 +14(12-19), S13 +14(12-20), S15 +7(12-18), S16a +7(12-20), S16b +7(12-22), S17 +3(12-20)
- 오늘 예정: S4 +30, S14 +14
- weak: S16b 신선도(checked), S16b Rollup, S17 partition_refresh_number

## 문제
| # | 구분 | 난이도 근거 | 문제 요지 | 보기 | 정답 |
|---|---|---|---|---|---|
| Q1 | 복습 S11 | 밀린 +14, 복습 3회 → 구분형 | Debezium→MSK, Protobuf, unwrap, 토픽 30개 → PK 테이블 | A Kafka Connect 싱크 / B Routine Load / C Spark Load / 모름 | A |
| Q2 | 복습 S12 | 밀린 +14, 복습 5회·최근 정답 → 설계 판단 | 조인 결과를 dt별 디렉터리 Parquet로 S3에 | A Arrow Flight SQL로 받아 클라이언트 저장 / B INSERT INTO FILES(format=parquet, partition_by=dt) / C EXPORT / 모름 | B |
| Q3 | 복습 S13 | 밀린 +14, 복습 4회 → 시나리오 | Flink 커넥터 bounded 읽기 중 BE 장애로 실패 | A 마지막 checkpoint부터 재개 / B 트랜잭션 exactly-once로 이어 읽음 / C checkpoint 미지원 → 처음부터 다시 / 모름 | C |
| Q4 | 복습 S15 | 밀린 +7, 복습 3회 → 구분형 | JoinRuntimeFilterEvaluate≈0, 큰 쪽 전체 스캔 원인 | A Build 쪽이 너무 작음 / B enable_global_runtime_filter 기본 false / C 조인 양쪽 컬럼 타입 다름(INT vs VARCHAR) / 모름 | C |
| Q5 | 복습 S16a | 밀린 +7, 복습 2회 → 구분형 | Iceberg 기반 비동기 MV를 1시간마다 | A ON_CHANGE / B REFRESH ASYNC … EVERY(SCHEDULE) / C 동기 MV / 모름 | B |
| Q6 | 복습 S16b | 밀린 +7·weak → 객관식 | checked·staleness 없음, 새로고침 뒤 원본 적재, 쿼리 | A MV 탈락→원본 실행 / B MV 그대로 / C 쿼리가 새로고침 먼저 / 모름 | A |
| Q7 | 복습 S16b | weak Rollup → 객관식 | (dt,store)별 MV로 dt별 평균·고유 사용자 수 | A AVG, MAX / B AVG, COUNT(DISTINCT) / C SUM+COUNT, bitmap_union(to_bitmap) / 모름 | C |
| Q8 | 복습 S17 | 밀린 +3·weak → 객관식 | 365 파티션 변경, partition_refresh_number=10 | A 10개 태스크 동시 / B 10개씩 배치로 차례로 전부 / C 10개만, 나머지 버림 / 모름 | B |
| Q9 | 복습 S17 | 밀린 +3, 복습 0회 → 객관식 | partition_ttl='3 MONTH' | A 3개월 지난 MV 파티션 자동 삭제(원본 그대로) / B 원본의 3개월 지난 파티션 삭제 / C 3개월마다 전체 새로고침 / 모름 | A |
| Q10 | 복습 S1·S2 | 밀린 +30, 복습 4회 → 시나리오 | shared-data CN 2→6대 확장 시 일어나는 일 | A Tablet 데이터를 새 CN으로 복사·재분배 / B FE Follower도 같은 수로 늘려야 CN이 붙음 / C 데이터는 오브젝트 스토리지에 그대로, Tablet 담당만 바뀌어 빠르게 확장(새 CN 캐시가 비어 첫 쿼리 느릴 수 있음) / 모름 | C |
| Q11 | 복습 S3 | 밀린 +30, 복습 5회·최근 정답 → 면접형 | 최신 값 유지에 Unique Key/Aggregate(REPLACE) 대신 PK 테이블을 고르는 이유 | A 쓸 때 옛 행 delete 표시+새 행(merge-on-write) → 읽을 때 병합 없음, 푸시다운 잘 됨 / B PK 테이블은 읽을 때만 버전 병합해 적재가 빠름 / C Unique Key는 정렬 키를 못 가져서 / 모름 | A |
| Q12 | 복습 S4 | 오늘 +30, 복습 5회·최근 정답 → 설계 판단 | Duplicate Key 로그 테이블, dt 파티션 + user_id 해시 버킷인데 소수 헤비 유저 때문에 일부 Tablet만 비대. 조인·필터에 버킷 키를 쓰지 않음 | A 버킷 수만 늘림 / B 고르게 분포하는 키(복합 키)로 바꾸거나 Random bucketing으로 전환 / C 파티션을 시간 단위로 더 잘게 / 모름 | B |
| Q13 | 복습 S14 | 오늘 +14, 복습 5회·최근 정답 → 시나리오 | EXPLAIN의 cardinality 추정이 실제와 크게 다르고 큰 테이블이 Build 쪽에 옴. 첫 조치 | A 조인 힌트로 순서를 매번 고정 / B enable_profile만 켜고 다시 실행 / C ANALYZE TABLE로 통계(필요하면 FULL·히스토그램) 수집 후 다시 EXPLAIN / 모름 | C |
| Q14 | 자료 S18 §1 | 신규 | 행이 담기는 계층 순서 | A Table→Partition→Rowset→Tablet→Segment / B Table→Tablet→Partition→Segment→Rowset / C Table→Partition→Tablet→Replica→Rowset→Segment / 모름 | C |
| Q15 | 자료 S18 §2 | 신규 | FE 메타데이터에 없는 것 | A Segment 파일 목록 / B Replica가 어느 BE에 있는지 / C Tablet의 visible version / 모름 | A |
| Q16 | 자료 S18 §3 | 신규 | 적재 1회가 Tablet마다 만드는 것 | A 새 Tablet 1개 / B 크기 무관 Segment 정확히 1개 / C Rowset 1개(Segment 1개 이상) / 모름 | C |
| Q17 | 자료 S18 §3(소스 기준) | 신규 | shared-nothing BE의 Tablet 메타 저장 위치 | A Tablet 폴더 안 JSON 파일 / B 같은 디스크 storage_root_path/meta의 RocksDB / C FE에만 / 모름 | B |
| Q18 | 자료 S18 §4 | 신규 | WHERE _tablet_id_ = 123 | A 스캔하면서 평가, 읽는 Tablet 수 그대로 / B 그 Tablet만 읽어 스캔량 감소 / C virtual column은 WHERE에 못 씀 / 모름 | A |

## 해설
- Q1~Q11: 2026-12-22-review-morning.md(Q1~Q11) 해설과 같음(보기 순서만 바뀜).
- Q12: 해시 버킷은 키 값이 같은 행을 같은 Tablet에 모으므로 헤비 유저가 있으면 버킷 수를 늘려도 그 유저의 행은 여전히 한 Tablet에 몰린다(A). 고르게 퍼지는 고카디널리티 키(필요하면 복합 키)로 바꾸거나, 버킷 키로 얻는 이점(버킷 프루닝·Colocate)이 없으니 Duplicate Key 테이블이면 Random bucketing으로 고르게 나누는 게 맞다. 파티션을 더 쪼개도(C) 같은 날 안의 편중은 그대로고 파티션·Tablet 수만 늘어난다. ([S4 노트](../notes/s04-partition-bucket-sortkey.md))
- Q13: CBO는 통계로 cardinality를 추정해 조인 순서와 Build/Probe 쪽을 정한다. 추정이 크게 틀리면 먼저 ANALYZE TABLE로 통계를 갱신(편중 컬럼은 히스토그램)하고 EXPLAIN을 다시 본다. 힌트(A)는 데이터가 바뀌면 다시 틀어지는 임시방편, Profile(B)은 원인 확인용이지 계획을 고치지 않는다. ([S14 노트](../notes/s14-query-plan-profile-cbo.md))
- Q14~Q18: 학습자료 1~4절(2026-12-17-S18-morning.md 해설과 같음).

## 출처
- [Data distribution](https://docs.starrocks.io/docs/table_design/data_distribution/)
- [CBO](https://docs.starrocks.io/docs/using_starrocks/Cost_based_optimizer/)
- 나머지는 12-17~12-22 아침 노트와 같음

## 결과
