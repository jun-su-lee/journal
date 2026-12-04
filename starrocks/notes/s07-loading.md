---
title: StarRocks 적재 개요·Stream Load·INSERT/FILES() 개념 노트
unit: S7
learned: 2026-11-27
updated: 2026-12-05
---

# S7 적재 개요, Stream Load, INSERT INTO / FILES()

## 개요

StarRocks 적재는 **동기**(Stream Load·INSERT: 응답이 곧 결과)와 **비동기**(Broker Load·Pipe·Routine Load·Spark Load: 제출 후 상태 조회)로 나뉜다. 어떤 방식이든 "적재 1번 = 트랜잭션 1개 = 데이터 버전 1개"이고, label로 멱등 재시도를 한다. 이 단원의 뼈대는 ① label과 원자성 ② Stream Load의 HTTP 흐름과 응답 읽기 ③ 작은 적재 남발이 만드는 버전 누적 ④ INSERT OVERWRITE의 파티션 함정 ⑤ FILES()의 스키마 추론 샘플링이다. 문서 기준: docs.starrocks.io 최신(4.1 릴리스 시점).

## 그림으로 보기

```mermaid
sequenceDiagram
  participant C as "클라이언트 (curl)"
  participant FE as "FE :8030"
  participant BE as "BE/CN :8040 (coordinator)"
  C->>FE: "PUT /api/db/tbl/_stream_load<br/>(label, columns, where ...)"
  FE-->>C: "307 Redirect → BE/CN 주소"
  C->>BE: "같은 요청 + 데이터<br/>(--location-trusted로 인증 재전송)"
  BE->>BE: "데이터 분배 → 트랜잭션 1개 커밋<br/>= 버전 1개"
  BE-->>C: "응답 JSON: Status·행 수·에러 행 URL"
```

## 1. 적재 방법 지도

**한 줄 정의**: 소스 위치·크기·연속성으로 적재 도구를 고른다.

**비유**: Snowflake의 COPY INTO(배치) / Snowpipe(지속) / Snowpipe Streaming(Kafka)과 같은 지도.

**동작 원리**
- 동기: Stream Load(HTTP), INSERT(MySQL 프로토콜) → 요청이 끝나면 결과가 응답에 있음.
- 비동기: Broker Load, Pipe(v3.2+), Routine Load, Spark Load → FINISHED/CANCELLED까지 상태 조회.

| 소스·상황 | 도구 |
|---|---|
| 로컬/앱의 CSV·JSON, ≤10GB | Stream Load |
| S3·HDFS 대량 1회(수십~수백 GB) | Broker Load 또는 INSERT ... FILES() |
| S3에 계속 쌓이는 파일(100GB~1TB+) | Pipe |
| Kafka | Routine Load |
| 내부 테이블 가공·소량 | INSERT INTO SELECT |

**함정**
- 비동기 목록에서 Spark Load를 빠뜨리기 쉽다(11-27 정정).

**실무 연결**
- 우리 파이프라인(MSK)에 붙는 자리는 Routine Load(S8), S3 Iceberg 파일 쪽은 Pipe/FILES()(S9) 또는 External Catalog(S21).

**내가 헷갈렸던 점**
- (없음)

## 2. 원자성과 label

**한 줄 정의**: 적재 작업은 "적격 행" 기준 all-or-nothing이고, label은 작업 하나에만 쓸 수 있는 멱등 키다.

**비유**: Kafka idempotent producer의 PID+sequence — 재시도해도 한 번만 들어간다.

**동작 원리**
- 품질 문제로 걸러진 행을 제외하고 작업 단위로 전부 성공/전부 실패(행 단위가 아님).
- 성공한 label 재사용 → `Label Already Exists`로 거부. 실패한 label은 재사용 가능.
- 응답을 못 받았으면 **같은 label로 재전송**: 이미 성공했으면 거부(중복 없음), 실패했으면 정상 적재.
- `Label Already Exists`는 앞 작업이 **진행 중**일 수도 있다 → 상태 확인.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| label_keep_max_second | 3일 | 성공 label 보관 기간 |
| max_running_txn_num_per_db | 100 | DB당 동시 트랜잭션 |

**함정**
- label을 타임스탬프·랜덤으로 만들면 재시도가 곧 중복 적재.
- "같은 label이면 덮어쓴다" → 틀림. 거부된다.

**실무 연결**
- Airflow 재실행: label을 `dag_id + 실행일 + 파일명`처럼 **결정적으로** 만든다.

**내가 헷갈렸던 점**
- 12-05 보충 Q7: 같은 label 재전송 결과를 "덮어씀"으로 골랐다 → 정답은 Label Already Exists로 거부(멱등). 변형(응답 유실 시 같은 label 재시도)은 정답.

## 3. Stream Load

**한 줄 정의**: HTTP PUT으로 CSV/JSON을 동기 적재하는 방식.

**비유**: FE는 안내 데스크, 데이터는 307로 안내받은 BE/CN 창구에 직접 낸다.

**동작 원리**
- `PUT /api/<db>/<table>/_stream_load`를 FE(8030)로 → 307 리다이렉트 → BE/CN(8040)이 직접 받음(FE는 데이터 경유 X) → coordinator가 분배.
- `--location-trusted`: curl은 다른 호스트로 리다이렉트될 때 인증 정보를 뗀다 → 다시 실어 보내라는 옵션(이유는 StarRocks 문서가 아니라 curl 동작).
- 포맷 CSV/JSON만. Parquet/ORC는 FILES()·Broker Load·Pipe로.
- 응답 Status: `Success` / `Publish Timeout`(커밋됨·곧 보임·재시도 불필요) / `Label Already Exists` / `Fail`.
- 사용자 취소 불가, SHOW LOAD로 조회 불가(응답이 곧 결과).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| streaming_load_max_mb | 10GB | 파일당 최대 |
| timeout | 600초 | |
| max_filter_ratio | 0 | 불량 행 하나면 실패 |
| strict_mode (헤더) | false | 변환 실패 값 → NULL (S12) |

**함정**
- max_filter_ratio 0 → 나쁜 행 하나에 전체 실패. 먼저 응답의 에러 행 URL로 원인 확인.
- Publish Timeout에 새 label로 재전송 → 중복.
- "Success인데 행이 적다": ① max_filter_ratio>0으로 필터 ② WHERE 제외(unselected) ③ PK/Unique/Aggregate의 같은 키 병합. 고장이 아니라 응답의 행 수 필드부터 본다.

**실무 연결**
- Snowpipe REST처럼 앱이 푸시하는 자리. 다만 작은 요청을 자주 보내면 4번 문제가 생긴다.

**내가 헷갈렸던 점**
- `--location-trusted` 이유: 11-25~11-27 연속 정답으로 weak 해제(watch에 남김).

## 4. 버전 누적과 Merge Commit

**한 줄 정의**: 적재 1번 = 버전 1개라서, 작게 자주 넣으면 버전이 쌓여 compaction이 밀린다.

**비유**: Iceberg small files·snapshot 폭증 → 커밋 주기 늘리기·rewrite_data_files와 같은 문제.

**동작 원리**
- 버전 누적 → compaction 부담·쿼리 느려짐 → 심하면 `too many versions` 에러.
- 테이블 타입과 무관(Duplicate도 버전 compaction 필요, 11-29 질문).
- 추가 비용: Leader FE 트랜잭션 병목, shared-data에선 오브젝트 스토리지 요청 비용.
- 대안: 모아서 배치 Stream Load / Merge Commit / Kafka에 쓰고 Routine Load(이벤트당 버전 → 주기당 1 트랜잭션).
- Merge Commit(v3.4.0, Beta): 같은 테이블로 오는 비슷한 Stream Load를 시간 창(`merge_commit_interval_ms`) 안에서 한 트랜잭션으로 묶음. label은 서버가 부여(요청 label 무시), **묶인 요청 하나가 실패하면 전체 실패**, 동질 요청만.
- 진단: `information_schema.be_tablets`의 num_rowset > 100이면 적재 빈도 줄이기(S12).

**함정**
- Merge Commit은 **요청 파라미터**라 클라이언트(펌웨어)를 못 고치면 헤더를 붙이는 프록시가 필요(11-27 Q5 정정).

**실무 연결**
- IoT·앱 이벤트를 직접 Stream Load로 받기보다 MSK를 버퍼로 두고 Routine Load로 받는 편이 기존 구조와도 맞다.

**내가 헷갈렸던 점**
- "Kafka에 쓰고 Routine Load가 왜 해결책?" → 이벤트당 버전이 주기당 1 트랜잭션으로 줄고, 버퍼·재처리가 덤(11-27 질문).

## 5. INSERT INTO / INSERT OVERWRITE

**한 줄 정의**: MySQL 프로토콜로 SELECT 결과를 적재하는 동기 방식. OVERWRITE는 파티션을 원자적으로 교체한다.

**비유**: Spark `partitionOverwriteMode` static/dynamic, dbt incremental `insert_overwrite`.

**동작 원리**
- `INSERT INTO VALUES`는 데모용(문장마다 버전).
- OVERWRITE: 임시 파티션에 쓰고 FE Leader에서 교체(원자적).
- 파티션 미지정 기본 모드 = SELECT 결과에 **없는 파티션도 비워짐** → `PARTITION(...)` 지정 또는 `dynamic_overwrite = true`(v3.4.0, 기본 off).
- `enable_insert_strict` 기본 true: 변환 안 되는 행이 있으면 실패. v3.4 전후 동작 차이(v3.4+는 필터+상세 반환)는 12-04 strict mode 문서 기록 참고 — 문서 재확인 필요.
- v3.4.0+ INSERT PROPERTIES의 `max_filter_ratio`·`strict_mode`는 **FILES() 소스에만**.
- `INSERT INTO t WITH LABEL l ...`, `BY NAME` 컬럼 이름 매칭, 상태는 `information_schema.loads`(v3.1+).
- 긴 작업은 `SUBMIT TASK AS INSERT ...`(v2.5+) → `information_schema.task_runs`.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| enable_insert_strict | true | 세션 변수 |
| insert_timeout | 14400초 | v3.4.0+, 이전엔 query_timeout |
| dynamic_overwrite | false | v3.4.0+ |

**함정**
- 재처리를 INSERT INTO로 → Duplicate 테이블에 중복.
- 긴 INSERT를 노트북 클라이언트로 동기 실행 → 연결 끊기면 끝. SUBMIT TASK로.

**실무 연결**
- Airflow 일 배치 재실행 = `INSERT OVERWRITE t PARTITION(p20261201) SELECT ...` → 같은 입력, 같은 결과(멱등).

**내가 헷갈렸던 점**
- (없음) — 11-27 저녁 10/10.

## 6. FILES() 테이블 함수

**한 줄 정의**: 오브젝트 스토리지·HDFS 파일을 테이블처럼 SELECT하는 함수(v3.1.0+).

**비유**: Snowflake `INFER_SCHEMA` + `SELECT $1 FROM @stage`.

**동작 원리**
- 포맷: Parquet(기본), ORC·CSV v3.3+, Avro v3.4.4+(적재만).
- 스키마 추론(v3.2+): 기본 파일 2개(첫·마지막)·500행만 샘플링 → 중간 파일에만 있는 컬럼은 놓칠 수 있음.
- `DESC FILES(...)`(v3.3.4+)로 미리 보기 → 테이블 직접 정의 → `INSERT INTO ... SELECT FROM FILES()`.
- `CREATE TABLE AS SELECT * FROM FILES()`로 생성+적재 한 번에.
- 반대 방향 `INSERT INTO FILES()`는 내보내기(S12).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| auto_detect_sample_files | 2 | 첫·마지막 파일 |
| auto_detect_sample_rows | 500 | |
| csv.column_separator | `\t` | 콤마 CSV면 지정 필수 |
| fill_mismatch_column_with | none | v3.4.0+, null 가능 |

**함정**
- 콤마 CSV를 구분자 지정 없이 읽으면 한 컬럼으로 붙어 나온다.
- 파일 수백 개 폴더로 CTAS → 중간 시기 컬럼 누락.
- FILES()는 어떤 파일을 넣었는지 기억하지 않는다(→ 반복 적재는 Pipe, S9).

**실무 연결**
- S3 Parquet 1회 백필: `DESC FILES`로 스키마 확인 → 테이블 직접 정의 → `INSERT ... SELECT FROM FILES()`.
- Iceberg 테이블은 적재 없이 External Catalog로 직접 조회 가능(S21).

**내가 헷갈렸던 점**
- (없음)

## 관련 노트

- [S8 Routine Load](s08-routine-load.md)
- [S9 Broker Load·Pipe·커넥터](s09-broker-pipe-connectors.md)
- [S10 PK 테이블 CDC](s10-pk-cdc-transform.md)
- [S3 테이블 타입](s03-table-types.md)
- [S4 파티션·버킷·정렬 키](s04-partition-bucket-sortkey.md)

## 출처

- https://docs.starrocks.io/docs/loading/loading_introduction/
- https://docs.starrocks.io/docs/loading/loading_introduction/loading_concepts/
- https://docs.starrocks.io/docs/loading/loading_introduction/loading_considerations/
- https://docs.starrocks.io/docs/loading/StreamLoad/
- https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/STREAM_LOAD/
- https://docs.starrocks.io/docs/loading/InsertInto/
- https://docs.starrocks.io/docs/sql-reference/sql-functions/table-functions/files/
- https://docs.starrocks.io/docs/loading/loading_introduction/troubleshooting_loading.md
