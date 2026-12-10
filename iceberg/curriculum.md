# Iceberg 커리큘럼

- 교재: 『Apache Iceberg: The Definitive Guide』(Tomer Shiran·Jason Hughes·Alex Merced, O'Reilly, 2024) — 사용자 표기 『아파치 아이스버그 완벽 가이드』. 목차는 원서 기준(번역판도 같은 장 구성이라고 가정).
- 보충: Apache Iceberg 공식 문서(GitHub `apache/iceberg`의 `docs/docs`, `format/spec.md`) — 책은 2024년(1.5 무렵) 기준이라 최신 릴리스(2026-12 기준 1.12.0)와 스펙 v3(완성)·v4(개발 중)는 문서로 보충한다.
- 단원 번호: I1~I24. 하루 한 단원(아침), 진도 게이트·복습 우선 규칙은 다른 과목과 같다.

| 단원 | 책 | 범위 | 공식 문서 보충 |
|---|---|---|---|
| I1 | 1장 | 웨어하우스·레이크·레이크하우스, OLAP 구성 요소, 테이블 포맷이란, Hive 테이블 포맷의 한계 | — |
| I2 | 1장 | Iceberg 탄생 배경, 3계층 아키텍처 개요(카탈로그·메타데이터·데이터), 핵심 기능(ACID, 숨은 파티셔닝, 스키마·파티션 진화, 타임 트래블) | index.md, evolution.md |
| I3 | 2장 | 데이터 레이어: 데이터 파일 포맷, 삭제 파일(position·equality) | spec.md(삭제 파일, v3 deletion vectors) |
| I4 | 2장 | 메타데이터 레이어: metadata.json, manifest list, manifest, Puffin, 카탈로그 포인터 | spec.md(Overview·Snapshots·Manifests), puffin-spec.md |
| I5 | 3장 | 쓰기 생명주기: CREATE → INSERT → MERGE, 커밋과 낙관적 동시성(재시도·충돌) | reliability.md, spec.md(Commit) |
| I6 | 3장 | 읽기 생명주기: SELECT 스캔 계획(파티션·컬럼 통계로 가지치기), 타임 트래블 | performance.md, spark-queries.md |
| I7 | 4장 | 컴팩션: binpack vs sort 전략, 옵션, 자동화 | maintenance.md, spark-procedures.md(rewrite_data_files) |
| I8 | 4장 | 정렬·Z-order, 숨은 파티셔닝·변환 함수, 파티션 진화 | partitioning.md, evolution.md, spec.md(Partition Transforms) |
| I9 | 4장 | Copy-on-Write vs Merge-on-Read, 설정(write.delete/update/merge.mode) | configuration.md, spark-writes.md |
| I10 | 4장 | 메트릭 수집, 매니페스트 재작성, write distribution mode, 오브젝트 스토리지 배치, 블룸 필터 | configuration.md(write.metadata.metrics.*, write.distribution-mode, object-storage), maintenance.md |
| I11 | 5장 | 카탈로그 요건과 비교: Hadoop·Hive·Glue·Nessie·JDBC | jdbc.md, nessie.md, aws.md, catalog-properties.md |
| I12 | 5장 | REST 카탈로그(+스펙), 카탈로그 마이그레이션 | rest-catalog.md, rest-protocol.md, site/docs/rest-catalog-spec.md |
| I13 | 6장 | Spark 설정·카탈로그 구성, DDL, Iceberg SQL 확장(ALTER … 파티션·정렬·브랜치) | spark-configuration.md, spark-ddl.md |
| I14 | 6장 | Spark 읽기·쓰기(INSERT, MERGE INTO, INSERT OVERWRITE 동적/정적, DELETE, UPDATE), 유지보수 프로시저(expire_snapshots, rewrite_data_files, rewrite_manifests, remove_orphan_files) | spark-writes.md, spark-procedures.md |
| I15 | 7·8장 | Dremio·AWS Glue로 Iceberg 다루기(핵심만 짧게) + 엔진 간 상호운용성 | aws.md, site/docs/multi-engine-support.md |
| I16 | 9장 | Flink: 카탈로그·DDL, 배치·스트리밍 읽기, INSERT·OVERWRITE·UPSERT(equality delete), DataStream API | flink-*.md |
| I17 | 10장 | 메타데이터 테이블(history, snapshots, files, manifests, partitions, entries, refs …)과 조합 쿼리 | spark-queries.md(Inspecting tables) |
| I18 | 10장 | 브랜치·태그, 카탈로그 수준 브랜칭(Nessie), 다중 테이블 트랜잭션, 롤백 | branching.md, spark-procedures.md(rollback·cherrypick) |
| I19 | 11장 | 스트리밍: Spark Structured Streaming 쓰기·읽기, Flink, Kafka Connect Iceberg Sink(커밋 코디네이터) | spark-structured-streaming.md, kafka-connect.md, flink-writes.md |
| I20 | 12장 | 거버넌스·보안: 파일·시맨틱 레이어·카탈로그 수준 접근 제어 | encryption.md, rest-protocol.md(credential vending) |
| I21 | 13장 | 마이그레이션: in-place vs shadow, snapshot·migrate·add_files, Delta·Hudi에서 이전 | table-migration.md, hive-migration.md, delta-lake-migration.md |
| I22 | 14장 | 실전 사례: Write-Audit-Publish(브랜치), 레이크 위 BI, CDC(changelog view) | branching.md, spark-procedures.md(create_changelog_view) |
| I23 | 보충 | 스펙 v1→v2→v3 변화(행 수준 삭제, deletion vectors, row lineage, 기본값, variant·geo·timestamp_ns 등)와 v4 개발 방향 | spec.md(Format Versioning, Appendix E) |
| I24 | 보충 | 운영 종합: 주요 테이블 속성·메타데이터 정리(metadata.delete-after-commit 등)·유지보수 주기 설계, 뷰 스펙 개요, 전 범위 정리 | configuration.md, maintenance.md, view-spec.md |
