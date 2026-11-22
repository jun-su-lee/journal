# StarRocks 30단원 커리큘럼 (전반 균형)

| 단원 | 주제 |
|---|---|
| S1 | 개요와 아키텍처 (FE/BE/CN, FE 역할, shared-nothing vs shared-data, 캐시, 벡터화·CBO) ✅ 2026-11-21 |
| S2 | 배포 방식(Docker, Helm/Operator), shared-data + MinIO, MySQL 프로토콜 접속 ✅ 2026-11-21 |
| S3 | 테이블 타입: Duplicate Key, Aggregate, Unique Key, Primary Key와 선택 기준 ✅ 2026-11-22 |
| S4 | 파티셔닝(expression/range/list, 동적 파티션)과 버킷팅(hash/random), 정렬 키 |
| S5 | 데이터 타입과 인덱스(prefix, bitmap, bloom filter, N-gram 등) |
| S6 | 테이블 설계 종합 + 복습 |
| S7 | 적재 개요, Stream Load, INSERT INTO / FILES() |
| S8 | Routine Load (Kafka 연동) |
| S9 | Broker Load, Pipe, Spark/Flink 커넥터 |
| S10 | Primary Key 테이블로 CDC (upsert, delete, partial update, 조건부 업데이트) |
| S11 | 데이터 내보내기(EXPORT, INSERT INTO FILES), 적재 트러블슈팅 |
| S12 | 적재 종합 + 복습 |
| S13 | 쿼리 실행 구조, EXPLAIN, Query Profile |
| S14 | 조인 전략(broadcast, shuffle, bucket shuffle, colocate), runtime filter |
| S15 | 동기 MV(rollup)와 비동기 MV, 자동 쿼리 리라이트 |
| S16 | 비동기 MV 심화(파티션 리프레시, 외부 카탈로그 위 MV) |
| S17 | 캐시 계층(Data Cache, Query Cache), 성능 튜닝 기본 |
| S18 | 함수·분석(window, JSON, array, bitmap/HLL count distinct) |
| S19 | External Catalog와 Iceberg 카탈로그 |
| S20 | Hive/Hudi/Delta/JDBC 카탈로그, unified catalog, 레이크하우스 베스트 프랙티스 |
| S21 | 쿼리·카탈로그 종합 + 복습 |
| S22 | 리소스 관리(리소스 그룹, 쿼리 큐, spill) |
| S23 | 사용자·권한(RBAC), 보안 |
| S24 | 운영(모니터링, 스케일링, 백업·복원, 업그레이드) |
| S25 | Shared-data 심화(오브젝트 스토리지, 캐시, compaction) |
| S26 | E2E 실습: Kafka → Routine Load → PK 테이블 → MV + Iceberg 조인 |
| S27–S29 | 종합 문제 + 약점 재설명, SRCA 범위 점검 |
| S30 | 최종 정리 + 실무 도입 체크리스트 |
