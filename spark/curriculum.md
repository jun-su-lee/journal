# Spark 커리큘럼

- 교재: 『러닝 스파크』 2판(Learning Spark 2nd ed., O'Reilly 2020, Spark 3.0 기준) 목차를 따르고, Apache Spark 공식 문서(GitHub `apache/spark`의 최신 릴리스 태그 `docs/`, 2026-12 기준 v4.3.0)로 보충한다.
- 비중: **내부 동작·튜닝 위주**(사용자 선택, 2026-12-12). 실행 모델·Catalyst·메모리·셔플·조인·AQE·스큐·Spark UI는 책보다 깊게 보충 단원을 두고, MLlib(10·11장)은 핵심만 짧게.
- 단원 번호: SP1~SP24. 하루 한 단원(아침), 진도 게이트·복습 우선 규칙은 다른 과목과 같다.

| 단원 | 책 | 범위 | 공식 문서 보충 |
|---|---|---|---|
| SP1 | 1장 | Spark 탄생 배경, 통합 스택, 분산 실행 구조(드라이버·익스큐터·클러스터 매니저·배포 모드) | cluster-overview.md, submitting-applications.md |
| SP2 | 2장 | SparkSession, 잡·스테이지·태스크, 트랜스포메이션·액션·지연 평가, 좁은/넓은 의존성, Spark UI 첫인상 | rdd-programming-guide.md(RDD Operations), web-ui.md |
| SP3 | 3장 | RDD의 한계와 구조화 API, DataFrame(타입·스키마·컬럼·Row), Dataset, DataFrame vs Dataset vs RDD | sql-programming-guide.md, sql-ref-datatypes.md |
| SP4 | 3장+보충 | Catalyst: 분석 → 논리 최적화 → 물리 계획 → 코드 생성(Whole-Stage Codegen), Tungsten, `EXPLAIN` 읽기 | sql-ref-syntax-qry-explain.md, sql-performance-tuning.md |
| SP5 | 4장 | 테이블·뷰(managed/unmanaged), 메타데이터, DataFrameReader/Writer, 파일 포맷(Parquet·ORC·JSON·CSV·Avro)과 파티션 디스커버리·프루닝·필터 푸시다운 | sql-data-sources*.md, sql-data-sources-parquet.md |
| SP6 | 5장 | Hive 연동, UDF의 비용(Catalyst가 못 보는 블랙박스), JDBC 병렬 읽기(partitionColumn·numPartitions), 고차 함수 | sql-data-sources-jdbc.md, sql-ref-functions-udf-scalar.md |
| SP7 | 5·6장 | 유니언·조인·윈도우, Dataset 인코더·내부 바이너리 포맷(UnsafeRow)·SerDe 비용 | sql-ref-syntax-qry-select-window.md |
| SP8 | 7장 | 설정 보기·바꾸기(우선순위), 대규모 스케일링: 동적 할당, 익스큐터 메모리·코어, `spark.sql.shuffle.partitions` | configuration.md, job-scheduling.md(Dynamic Resource Allocation) |
| SP9 | 보충 | 메모리 관리: 통합 메모리(실행 vs 저장), 오프힙, 스필, OOM 원인(드라이버·익스큐터·오버헤드) | tuning.md(Memory Management), configuration.md(Memory) |
| SP10 | 7장 | cache·persist와 스토리지 레벨, 캐시할 때·하지 말아야 할 때 | rdd-programming-guide.md(RDD Persistence), sql-ref-syntax-aux-cache-cache-table.md |
| SP11 | 7장+보충 | 조인 전략: Broadcast Hash, Shuffle Sort-Merge, Shuffle Hash, Broadcast Nested Loop, 선택 기준·조인 힌트·broadcast 임계값 | sql-performance-tuning.md(Join Strategy Hints), sql-ref-syntax-qry-select-hints.md |
| SP12 | 보충 | 셔플 내부: 정렬 기반 셔플, 맵·리듀스 측 파일, external shuffle service, push-based shuffle, repartition vs coalesce | configuration.md(Shuffle Behavior), job-scheduling.md |
| SP13 | 12장+보충 | AQE(파티션 병합·스큐 조인·조인 전략 전환), 동적 파티션 프루닝(DPP) | sql-performance-tuning.md(Adaptive Query Execution) |
| SP14 | 보충 | 데이터 스큐 진단과 대응: Spark UI로 찾기, salting, AQE 스큐 처리, 집계 스큐 | sql-performance-tuning.md, web-ui.md |
| SP15 | 7장+보충 | Spark UI 투어(Jobs·Stages·Storage·Environment·Executors·SQL), 이벤트 로그·히스토리 서버, 메트릭 | web-ui.md, monitoring.md |
| SP16 | 보충 | 스케줄링 내부: DAGScheduler·TaskScheduler, 데이터 로컬리티, 투기 실행(speculation), FAIR 스케줄러·풀 | job-scheduling.md, configuration.md(Scheduling) |
| SP17 | 8장 | Structured Streaming 모델, 마이크로배치·트리거, 체크포인트와 exactly-once, 소스·싱크(Kafka) | streaming/getting-started.md, streaming/apis-on-dataframes-and-datasets.md, streaming/structured-streaming-kafka-integration.md |
| SP18 | 8장+보충 | 상태 저장 스트리밍: 워터마크, 이벤트 시간 윈도우, 스트림 조인, mapGroupsWithState → transformWithState(4.0), RocksDB 상태 저장소, 스트리밍 튜닝 | streaming/structured-streaming-transform-with-state.md, streaming/performance-tips.md, streaming/structured-streaming-state-data-source.md |
| SP19 | 9장 | 레이크하우스와 Spark: DataSourceV2·카탈로그 플러그인, 테이블 포맷 연동(Iceberg 과목과 연결, 짧게) | sql-v2-data-sources.md, cloud-integration.md |
| SP20 | 10·11장 | MLlib 파이프라인 핵심(짧게), pandas UDF와 Arrow로 비-MLlib 모델 돌리기 | ml-pipeline.md, sql-pyspark-pandas-with-arrow.md |
| SP21 | 12장+보충 | PySpark 내부(Py4J·Python 워커·Arrow 직렬화), pandas UDF·Function API, Spark Connect 아키텍처 | sql-pyspark-pandas-with-arrow.md, spark-connect-overview.md |
| SP22 | 보충 | Spark 3.0 → 4.x 변화: ANSI 모드 기본, VARIANT, SQL 스크립팅, 파이프 문법, 콜레이션, 선언형 파이프라인 등 | sql-migration-guide.md, sql-ref-ansi-compliance.md, sql-pipe-syntax.md, sql-ref-scripting.md, declarative-pipelines-programming-guide.md |
| SP23 | 보충 | 배포와 클라우드: YARN·Kubernetes, 클라우드 스토리지 커미터(S3), 하드웨어 산정 | running-on-kubernetes.md, running-on-yarn.md, cloud-integration.md, hardware-provisioning.md |
| SP24 | 보충 | 튜닝 종합: 진단 순서(UI → 계획 → 설정) 체크리스트, 실전 시나리오 묶음, 전 범위 정리 | tuning.md, sql-performance-tuning.md |
