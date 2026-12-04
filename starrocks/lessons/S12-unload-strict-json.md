# S12 · 내보내기 · strict mode · JSON 적재 · 적재 운영

**오늘 목표**

1. 데이터를 StarRocks **밖으로** 꺼내는 세 갈래(EXPORT / INSERT INTO FILES / Arrow Flight SQL)를 구분한다.
2. 적재 중 "타입이 안 맞는 행"이 어떻게 처리되는지(strict mode)와 JSON을 컬럼에 매핑하는 옵션을 안다.
3. 적재가 느리거나 실패할 때 어디를 보는지(rowset 수, `information_schema.loads`, 메모리·동시성 한도) 안다.

> 지난 단원과의 연결: S7~S11에서 "어떻게 넣나"를 배웠다. 오늘은 **넣을 때 생기는 문제**와 **꺼내는 방법**으로 적재 파트를 마무리한다.

## 큰 그림

```mermaid
flowchart LR
  subgraph IN["들어오는 쪽"]
    K["Kafka / Pulsar"] -->|"Routine Load<br/>JSON·CSV"| SR
    F["파일 JSON·CSV"] -->|"Stream Load<br/>jsonpaths·strip_outer_array"| SR
    H["HDFS·Hive 대량"] -->|"Spark Load<br/>외부 Spark가 ETL"| SR
  end
  SR[("StarRocks<br/>strict mode가 불량 행 판정")]
  subgraph OUT["나가는 쪽"]
    SR -->|"EXPORT<br/>테이블 통째 CSV"| OS1["S3·HDFS"]
    SR -->|"INSERT INTO FILES<br/>쿼리 결과 Parquet·ORC·CSV"| OS2["S3·HDFS·GCS"]
    SR -->|"Arrow Flight SQL<br/>컬럼형 그대로 전송"| CL["Python·Java 클라이언트"]
  end
```

---

## 1. 내보내기: EXPORT vs INSERT INTO FILES

**한 줄 정의**: EXPORT는 *테이블(또는 파티션)을 통째로* 파일로 내보내는 백그라운드 잡, INSERT INTO FILES는 *SELECT 결과*를 원하는 포맷의 파일로 쓰는 SQL.

**비유**: EXPORT는 창고 통째 이사, INSERT INTO FILES는 "골라 담아 택배 보내기".

| 항목 | EXPORT | INSERT INTO FILES |
|---|---|---|
| 내보내는 대상 | 테이블·파티션 전체 | 임의의 쿼리 결과(조인·필터 가능) |
| 포맷 | CSV | Parquet(v3.2+), ORC·CSV(v3.3+) |
| 실행 방식 | 비동기 잡, `SHOW EXPORT`로 확인 | INSERT 문(동기) |
| 대상 저장소 | HDFS, S3 등(Broker 경유 가능) | S3·HDFS·GCS·Azure·NFS 등 |
| 파티션별 디렉터리 | – | `partition_by` |
| 파일 크기 | – | 기본 파일당 최대 1GB(`target_max_file_size`), `single`로 한 파일 |
| 기본 타임아웃 | 2시간 | `insert_timeout` |

```sql
-- 보여주기용: 쿼리 결과를 Parquet로
INSERT INTO FILES (
  "path" = "s3://bucket/export/orders/",
  "format" = "parquet",
  "partition_by" = "dt"
) SELECT * FROM orders WHERE dt >= '2026-12-01';
```

!!! warning "함정"
    EXPORT 잡은 FE 재시작이나 리더 변경이 일어나면 **실패**하고, 다시 제출해야 한다. 몇십 GB 단위로 쪼개서 내보내는 걸 권장한다.

!!! tip "실무 비교"
    | | StarRocks | Snowflake |
    |---|---|---|
    | 쿼리 결과 → 파일 | `INSERT INTO FILES` | `COPY INTO @stage FROM (SELECT ...)` |
    | Iceberg로 쓰기 | `INSERT INTO iceberg_catalog.db.t`(Parquet, v3.2+) | Iceberg 테이블에 INSERT |

---

## 2. Arrow Flight SQL — 큰 결과를 빨리 읽기

**한 줄 정의**: Apache Arrow의 컬럼형 포맷 그대로 결과를 클라이언트까지 보내는 프로토콜(**v3.5.1+**). MySQL 프로토콜처럼 행 단위로 직렬화·역직렬화하지 않는다.

**비유**: MySQL 프로토콜은 엑셀 표를 한 줄씩 불러주며 받아 적게 하는 것, Arrow Flight는 표 파일을 통째로 건네주는 것.

```mermaid
sequenceDiagram
  participant C as 클라이언트(ADBC)
  participant FE as FE
  participant BE as BE
  C->>FE: 쿼리 제출 (arrow_flight_port)
  FE->>BE: 실행
  BE-->>FE: 결과 (Arrow 컬럼형)
  FE-->>C: Arrow 배치 그대로 전송 (프록시 모드 기본 on)
  Note over C: pandas/Polars로 바로 사용<br/>행으로 바꾸면 이득 사라짐
```

| 설정·항목 | 내용 |
|---|---|
| `arrow_flight_port` | fe.conf, be.conf에 각각(FE·BE는 서로 다른 포트) |
| 클라이언트 | ADBC(Python·Java), JDBC `jdbc:arrow-flight-sql` |
| FE 프록시 모드 | 기본 on — BE에 직접 못 붙는 네트워크에서도 동작, 대신 처리량 약 8–10% 손해 |

!!! warning "함정"
    클라이언트에서 받은 Arrow 데이터를 다시 행 단위 객체로 바꾸면 Arrow Flight를 쓴 이점이 대부분 사라진다.

!!! tip "실무 비교"
    Snowflake Python 커넥터의 `fetch_pandas_all()`도 내부적으로 Arrow 결과를 받는다. 같은 아이디어다.

---

## 3. strict mode — 타입이 안 맞는 행은 어떻게?

**한 줄 정의**: 적재할 때 **타입 변환에 실패하거나 범위를 넘는 값**이 있는 행을 NULL로 넣을지(off), 그 행을 걸러낼지(on) 정하는 스위치.

**비유**: off = 틀린 칸을 지우고 제출, on = 틀린 답안지는 아예 빼기.

```mermaid
flowchart TB
  V["원본 값 'abc' → INT 컬럼"] --> Q{"strict mode?"}
  Q -->|"off (기본)"| N{"컬럼이 NULL 허용?"}
  N -->|"예"| A["NULL로 적재"]
  N -->|"아니오"| E["오류 행"]
  Q -->|"on"| R["행 필터<br/>max_filter_ratio에 계산"]
```

| 적재 방식 | 지정 방법 | 기본값 |
|---|---|---|
| Stream Load | HTTP 헤더 `strict_mode` | false |
| Broker / Routine Load | 속성 `strict_mode` | false |
| INSERT | 세션 변수 `enable_insert_strict` | **true (v3.4.0+)** |

- 원본 값 자체가 `NULL`인 건 "변환 실패"가 아니다 → strict mode와 무관.
- v3.4 전 INSERT는 불량 행 하나로 문장 전체가 실패했고, v3.4+는 그 행을 필터하고 상세를 돌려준다.

!!! warning "함정"
    strict mode를 끄면 실패는 안 나지만 **잘못된 값이 조용히 NULL**로 들어간다. 품질 문제가 숨는다.

!!! tip "실무 비교"
    Snowflake `COPY INTO`의 `ON_ERROR = CONTINUE / SKIP_FILE / ABORT_STATEMENT`와 비슷한 고민. StarRocks는 행 필터 + `max_filter_ratio`(허용 비율)로 조절한다.

---

## 4. JSON 적재 옵션

**한 줄 정의**: JSON 문서를 테이블 컬럼으로 펼칠 때 "어디서부터(json_root)", "배열을 행으로(strip_outer_array)", "어떤 필드를 어느 컬럼에(jsonpaths)"를 정하는 옵션들.

| 옵션 | 하는 일 | 예 |
|---|---|---|
| `json_root` | 파싱 시작 위치 지정 | `$.data` (Canal 메시지의 data 배열) |
| `strip_outer_array` | 가장 바깥 배열을 벗겨 원소 하나 = 행 하나 | `[{...},{...}]` → 2행 |
| `jsonpaths` | 컬럼별 JSON 경로 | `["$.k2", "$.k1"]` |
| `columns` | 컬럼 순서 + 변환식 | `k2, tmp_k1, k1 = tmp_k1 * 100` |

```mermaid
flowchart LR
  M["Canal 메시지<br/>data: [ {id:1}, {id:2} ], type: INSERT"] -->|"json_root = $.data"| A["[{id:1},{id:2}]"]
  A -->|"strip_outer_array = true"| R1["행: id=1"]
  A --> R2["행: id=2"]
```

- `jsonpaths`는 **`columns`에 적은 순서대로** 짝지어진다(위치 기반).
- JSON에 필드가 없으면 NULL 허용 컬럼은 NULL. 기본값이 필요하면 `columns`에서 `ifnull(...)`.
- 지원: Stream Load(JSON 파일), Routine Load(Kafka 메시지 1개 = JSON 문서 1개), Broker Load(JSON은 v3.2.3+).

!!! warning "함정"
    Routine Load에서 메시지 하나가 여러 행을 담은 배열이어도 **Kafka offset은 1만 증가**한다. 그리고 JSON 파싱에 실패하면 행 수를 알 수 없어 **1행 오류로 센다**.

!!! tip "실무 비교"
    Debezium 메시지는 `payload.after`처럼 중첩되어 있다. Kafka Connect의 SMT(ExtractNewRecordState)로 미리 평평하게 하느냐, StarRocks에서 `json_root`/`jsonpaths`로 꺼내느냐의 선택이다.

---

## 5. 적재 고려사항과 트러블슈팅

**한 줄 정의**: 적재는 BE 메모리·DB별 동시 트랜잭션·타임아웃 한도 안에서 돌고, 작은 적재가 너무 잦으면 버전(rowset)이 쌓여 느려진다.

```mermaid
flowchart TB
  S["초당 수백 번 작은 적재"] --> V["tablet마다 rowset(버전) 급증"]
  V --> C["compaction이 못 따라감"]
  C --> X["쿼리 느려짐 / 'too many versions' 류 오류"]
  X --> F1["해결: 모아서 적재 빈도 ↓"]
  X --> F2["해결: compaction 스레드 조정"]
```

| 항목 | 설정 | 기본값 |
|---|---|---|
| 노드당 적재 메모리 | `load_process_max_memory_limit_bytes` / `_percent` | 100GB / 30% 중 **작은 값** |
| DB별 동시 실행 트랜잭션 | `max_running_txn_num_per_db` | 100 |
| INSERT 타임아웃 | `insert_timeout` | 14400초(4시간) |
| label 보관 | `label_keep_max_second` | 3일 |

**어디를 보나**

| 증상 | 볼 곳 |
|---|---|
| rowset 수 과다 | `information_schema.be_tablets`의 `num_rowset` (100 넘으면 의심) |
| 불량 행 원인 | `information_schema.loads`의 `ERROR_MSG`, `TRACKING_SQL`, `REJECTED_RECORD_PATH` |
| Stream Load 실패 행 | 응답의 `ErrorURL` |

!!! warning "함정"
    "버킷을 늘리면 해결"이 아니다. 원인은 **적재 횟수**다. 버킷을 늘리면 tablet이 늘어 오히려 버전이 더 흩어질 수 있다.

!!! tip "실무 비교"
    Iceberg의 작은 파일 문제(커밋마다 스냅샷·파일 증가 → compaction 필요)와 같은 구조다. Kafka → Iceberg 싱크에서 커밋 주기를 늘리는 것과 Routine Load 배치를 키우는 게 같은 처방.

---

## 6. 짧게: Spark Load와 Pulsar

| | Spark Load | Pulsar 적재 |
|---|---|---|
| 정체 | 외부 Spark 클러스터가 ETL(정렬·집계·전역 사전) 후 BE가 결과를 가져감 | Routine Load의 `FROM PULSAR` |
| 언제 | 수십 GB~TB 초기 이관 | Pulsar 토픽 연속 적재 |
| 준비 | `CREATE EXTERNAL RESOURCE`(type=spark, YARN) | `pulsar_service_url`, `pulsar_topic`, `pulsar_subscription` |
| 제한 | **Primary Key 테이블에는 못 씀**, 소스는 CSV·Hive 테이블 | 실험 기능(v2.5+), 특정 message ID부터 시작 불가(earliest/latest만), exclusive 구독 |
| 상태 확인 | `SHOW LOAD` (PENDING → ETL → LOADING → FINISHED) | `SHOW ROUTINE LOAD` |

!!! tip "실무 비교"
    문서 사이드바는 Spark로 넣을 땐 **Spark connector**를 "recommended"로 표시한다. Spark Load는 Hive 원본에서 BITMAP 전역 사전을 만들어야 하는 특수한 경우에 의미가 있다.

---

## 한눈에 요약

1. EXPORT = 테이블 통째 CSV(비동기 잡), INSERT INTO FILES = 쿼리 결과를 Parquet·ORC·CSV로.
2. Arrow Flight SQL(v3.5.1+) = 컬럼형 그대로 전송, 대용량 결과 읽기용.
3. strict mode off(기본) = 변환 실패 → NULL, on = 행 필터. INSERT는 v3.4+ 기본 on.
4. JSON: `json_root`로 시작점, `strip_outer_array`로 배열→행, `jsonpaths`는 columns 순서로 매핑.
5. 작은 적재가 잦으면 rowset 폭증 → 빈도를 줄인다. 불량 행은 `information_schema.loads`.

## 출처

- [Export data using EXPORT](https://docs.starrocks.io/docs/unloading/Export.md) · [Unload using INSERT INTO FILES](https://docs.starrocks.io/docs/unloading/unload_using_insert_into_files.md) · [Arrow Flight SQL](https://docs.starrocks.io/docs/unloading/arrow_flight.md) (12-04 조회)
- [Strict mode](https://docs.starrocks.io/docs/loading/strict_mode.md) · [Loading considerations](https://docs.starrocks.io/docs/loading/loading_introduction/loading_considerations.md) · [Troubleshooting loading](https://docs.starrocks.io/docs/loading/loading_introduction/troubleshooting_loading.md) (12-04 조회)
- [JSON loading](https://docs.starrocks.io/docs/loading/Json_loading/) · [Load from Pulsar](https://docs.starrocks.io/docs/loading/load_from_pulsar/) · [Spark Load](https://docs.starrocks.io/docs/loading/spark/SparkLoad/) · [Feature support: loading and unloading](https://docs.starrocks.io/docs/loading/loading_introduction/feature-support-loading-and-unloading/) (12-05 조회)

---

문제는 대화에서 풀어요.
