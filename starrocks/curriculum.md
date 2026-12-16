# StarRocks 37단원 커리큘럼 (2026-12-02 재설계, 12-17 구조 트랙 추가)

처음 30단원은 핵심 흐름만 골랐고 문서 전체를 다루지 않았다(사용자 지적, 12-02). 공식 문서 목차(llms.txt)와 대조해서 빠진 기능을 넣고 S10 이후를 다시 짰다.
- 12-03: Loading 섹션 35페이지 재대조 → Stream Load 트랜잭션 인터페이스(S11), strict mode·JSON 적재·Pulsar(S12) 추가.
- 대조 완료: Using StarRocks, Loading, Unloading, Administration, Quick start, Introduction 섹션
- 12-03(사용자 요청): Table design·Data source·Deployment·Best practices를 sitemap.xml로 대조 완료(llms.txt의 섹션 링크가 깨져 있음). 이후 단원에 ★로 추가. 이미 끝난 S1–S10 범위에서 빠진 것은 아래 '저녁 보충' 목록으로 저녁 복습에 넣는다.
- **저녁 보충(완료 단원 범위)**: 데이터 압축(table_design/data_compression), 임시 파티션(Temporary partition), Hybrid row-column 테이블, Vector index, Inverted index(GIN) 재확인, Best practices의 파티셔닝·버킷팅·PK 테이블 가이드, ☆Rejected records(`_statistics_.rejected_records`)
- 12-07(사용자 요청 '전체적으로 다시 봐봐'): GitHub docs/en 원본 전체(SQL 레퍼런스·릴리스 노트 제외 ~340페이지)를 파일 단위로 대조 → 빠진 것 ☆로 추가. 완료 단원 범위에서 빠진 _statistics_.rejected_records(불량 행 저장·재적재)는 저녁 보충에 추가.
- **12-17(사용자 요청) 구조 트랙 추가**: "기능을 브로드하게 아는 것도 좋지만 지금은 StarRocks 구조 — 파일을 어떻게, 어떤 형태로 저장하는지, 파티션·버킷·세그먼트 — 기초를 다듬자. 이미 한 부분을 다시 하자는 건 아니고 학습 방향을 그렇게." → S17(진행 중) 다음에 구조 트랙 S18–S23을 넣고 기존 S18 이후를 S24–S37로 밀었다(기존 S27 Shared-data 심화는 S22에 흡수). 공식 문서는 Segment 포맷 등 내부 구조 설명이 얇으므로, 문서에 없는 부분은 StarRocks 소스 코드(be/src/storage)를 읽어 보충하고 자료에 "소스 기준"이라고 표시한다. 이후 단원(MV·캐시·카탈로그 등)도 가능하면 "디스크·파일에서 무슨 일이 일어나나" 관점을 한 섹션씩 넣는다.
- 일부러 뺀 것(중요도 낮음, 필요할 때 질문): FE/BE 설정 파라미터 레퍼런스, BI·IDE 도구별 연동 페이지, DataX·CloudCanal, Developers(빌드·기여 가이드), FAQ 모음, Quick start(다른 단원과 중복), SQL 레퍼런스 문법 페이지 778개, StarGo, Static Extensions, FQDN, HTTP Interface, File manager, 벤치마크, 기타 클라우드 오브젝트 스토리지별 페이지, Claude MCP 연동
- ★ = 재설계 때 새로 들어간 항목, ☆ = 12-07 전체 재대조 때 추가

| 단원 | 주제 |
|---|---|
| S1 | 개요와 아키텍처 (FE/BE/CN, FE 역할, shared-nothing vs shared-data, 캐시, 벡터화·CBO) ✅ 11-21 |
| S2 | 배포 방식(Docker, Helm/Operator), shared-data + MinIO, MySQL 프로토콜 접속 ✅ 11-21 |
| S3 | 테이블 타입: Duplicate Key, Aggregate, Unique Key, Primary Key와 선택 기준 ✅ 11-22 |
| S4 | 파티셔닝(expression/range/list, 동적 파티션)과 버킷팅(hash/random), 정렬 키 ✅ 11-23 |
| S5 | 데이터 타입과 인덱스(prefix, bitmap, bloom filter, N-gram 등) ✅ 11-24 |
| S6 | 테이블 설계 종합 + 복습 ✅ 11-25 |
| S7 | 적재 개요, Stream Load, INSERT INTO / FILES() ✅ 11-27 |
| S8 | Routine Load (Kafka 연동) ✅ 11-29 |
| S9 | Broker Load, Pipe, Spark/Flink 커넥터 ✅ 12-01 |
| S10 | Primary Key 테이블로 CDC (upsert, delete, partial update, 조건부 업데이트) + ★적재 중 변환(컬럼 매핑·필터·파생 컬럼) |
| S11 | ★CDC·Kafka 생태계 연결: Kafka Connect 커넥터(at-least-once) vs Routine Load vs Flink CDC(MySQL/PostgreSQL, 멀티 테이블 트랜잭션), ★SQL Transaction(여러 DML을 하나의 트랜잭션으로), ★Stream Load 트랜잭션 인터페이스(멀티 테이블 트랜잭션의 바탕) |
| S12 | 내보내기(EXPORT, INSERT INTO FILES), ★Arrow Flight SQL(빠른 결과 읽기), 적재 트러블슈팅 + ★적재 고려사항(메모리·동시성·타임아웃), ★Spark Load(짧게), ★strict mode(타입 변환 실패 행 처리), ★JSON 적재 옵션(jsonpaths·strip_outer_array), ★Pulsar 적재(짧게) ✅ 12-05 |
| S13 | 적재 종합 + 복습 + ★Spark·Flink 커넥터로 읽기(Unloading 섹션, 짧게)·Arrow Flight best practices(12-04 목차 대조에서 발견) |
| S14 | 쿼리 실행 구조, EXPLAIN, Query Profile + ★CBO 통계 수집 + ★Query Profile 텍스트 분석·연산자 지표·튜닝 레시피(Best practices) |
| S15 | 조인 전략(broadcast, shuffle, bucket shuffle, colocate), runtime filter + ★Skew Join V2, ★조인 테이블 프루닝, ★Query Hint |
| S16 | 동기 MV(rollup)와 비동기 MV, 자동 쿼리 리라이트 — 12-13 사용자 요청으로 분할: S16a 동기·비동기 MV(+보충 Rejected records), S16b 자동 쿼리 리라이트(SPJG·일관성) |
| S17 | 비동기 MV 심화(파티션 리프레시, 외부 카탈로그 위 MV) |
| S18 | ★구조 1 · 데이터가 놓이는 계층: Table → Partition → Tablet(버킷) → Replica → Rowset → Segment, FE가 아는 것(메타데이터) vs BE/CN이 가진 것(파일), 디스크 경로·tablet 메타, ☆Virtual columns(_tablet_id_ 등으로 위치·skew 확인) |
| S19 | ★구조 2 · 쓰기 경로: 적재 → MemTable → flush → Segment 파일, 트랜잭션·publish·버전(version), 적재 1회 = Rowset 1개, 잦은 작은 적재와 버전 폭증(too many versions) |
| S20 | ★구조 3 · Segment 파일 포맷과 읽기 경로: 컬럼 단위 저장·Page·인코딩/압축, Ordinal index, ZoneMap(segment/page), Short key(prefix) index, Bloom/Bitmap 인덱스가 놓이는 곳, Footer → 파티션→Tablet→Segment→Page→행 순서의 가지치기 |
| S21 | ★구조 4 · 컴팩션과 PK 테이블 내부: cumulative/base compaction(shared-nothing), compaction score, 삭제 처리, PK 테이블 Primary index(메모리·persistent)·Delete vector(DelVec)·업데이트 경로 |
| S22 | ★구조 5 · Shared-data 저장 구조(기존 S27 흡수): 오브젝트 스토리지 위 tablet 메타데이터·txn log·segment 배치, FE 스케줄 컴팩션, Data Cache(block cache), vacuum/GC, 클러스터 스냅샷 — Iceberg(manifest·snapshot)와 비교 |
| S23 | ★구조 6 · 구조 종합과 진단: tablet 크기·버킷 수 산정, skew 진단(SHOW TABLET·SHOW PROC·virtual columns), Table clustering(Best practices), 구조 관점 복습 |
| S24 | 캐시(Data Cache, Query Cache), 튜닝 기본 + ★Query Feedback, ★SQL Plan Manager, ★JIT 컴파일·Sorted streaming aggregate(짧게), ★Data Cache 워밍업·관측·트러블슈팅, ★스키마 튜닝(Best practices) — Data Cache 구조는 S22에서 다룸 |
| S25 | ★반정형 데이터: JSON 타입 + ★Flat JSON(JSON 자동 컬럼화, Beta) + ARRAY/MAP/STRUCT + ★Lateral Join(unnest) |
| S26 | 함수·분석(window, bitmap/HLL count distinct) + ★AUTO INCREMENT·Global Dictionary |
| S27 | External Catalog와 Iceberg 카탈로그 + ★Iceberg DDL/DML(쓰기), ★메타데이터 테이블, ★Time travel, ★Procedures, ★REST 카탈로그 보안, ☆AWS 인증(IAM role·assume role, S3·Glue 접근), ☆S3 Tables용 Iceberg REST 카탈로그(Glue REST endpoint) |
| S28 | Hive/Hudi/Delta/JDBC 카탈로그, unified catalog, 레이크하우스 베스트 프랙티스 + ★Paimon·Kudu·Elasticsearch·MaxCompute 카탈로그(짧게), ★File external table, ★default catalog, ☆Fluss 카탈로그(실험)·Benchmark 카탈로그·예전 External table(비권장)(짧게) |
| S29 | 쿼리·카탈로그 종합 + 복습 + ☆도구 연동: dbt-starrocks, Airflow, JDBC 드라이버·SQLAlchemy(짧게) |
| S30 | 리소스 관리(리소스 그룹, 쿼리 큐, spill) + ☆실행 중 쿼리 보기(current_queries) + ★Memory Management, ★큰 쿼리 감시, ★SQL Digest, ★Query Management(사용자별 제한), ★FE 메모리 트러블슈팅·감사 로그로 리소스 그룹 설계(Best practices) |
| S31 | 사용자·권한(RBAC), 인증(LDAP/JWT/OAuth), 보안 + ★인증·권한 Best practices + ☆Security Integration·Group Provider(v3.5+), ☆SSL 접속, ☆Apache Ranger 연동 |
| S32 | 운영(모니터링·알림(MV·shared-data 지표 포함), ★AuditLoader, 스케일링, 백업·복원, ☆Data Recovery(DROP 후 RECOVER), ★Metadata Recovery, ☆Graceful Exit(v3.3+), ☆Replica 관리·Load balance·BE label, ☆로그 관리, ☆Proc Profile(FE·BE flame graph), ★BE/CN Blacklist, ★시간대 설정, ★클러스터 간 데이터 이전, 업그레이드·★다운그레이드, ★클러스터 규모 계획·환경 설정·배포 후 설정) |
| S33 | E2E 실습: Kafka → Routine Load → PK 테이블 → MV + Iceberg 조인 |
| S34–S36 | 종합 문제 + 약점 재설명, SRCA 범위 점검 |
| S37 | 최종 정리 + 실무 도입 체크리스트 |
