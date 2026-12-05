# S13 · 적재 종합 · Spark/Flink 커넥터로 읽기 · Arrow Flight 실전

**오늘 목표**

1. S7~S12에서 배운 적재 방법을 **"소스 → 방법" 한 장 지도**로 정리하고, 상황별로 고를 수 있다.
2. Spark·Flink가 StarRocks 데이터를 **읽어 갈 때** 어떤 경로로 읽는지(FE에서 계획 → BE에서 병렬로 직접), 무엇을 조심해야 하는지 안다.
3. Arrow Flight SQL로 대량 결과를 꺼낼 때 **클라이언트 코드에서 속도가 갈리는 지점**을 안다.

> 지난 단원과의 연결: S12에서 "꺼내는 세 갈래(EXPORT / INSERT INTO FILES / Arrow Flight)"를 봤다. 오늘은 넷째·다섯째 갈래인 **Spark·Flink 커넥터 읽기**를 더하고, 적재 파트 전체를 한 번에 묶는다. 다음 단원(S14)부터는 쿼리 실행으로 넘어간다.

## 큰 그림

```mermaid
flowchart LR
  subgraph SRC["데이터가 있는 곳"]
    LF["로컬 파일"]
    OS["S3·HDFS·GCS"]
    KF["Kafka"]
    FL["Flink"]
    SP["Spark"]
    LK["Iceberg·Hive 카탈로그"]
  end
  LF -->|"Stream Load"| SR
  OS -->|"FILES() / Broker Load / Pipe"| SR
  KF -->|"Routine Load / Kafka 커넥터"| SR
  FL -->|"Flink 커넥터(쓰기)"| SR
  SP -->|"Spark 커넥터(쓰기) / Spark Load"| SR
  LK -->|"INSERT INTO SELECT"| SR
  SR[("StarRocks")]
  SR -->|"Spark 커넥터(읽기)"| SP2["Spark 분석·ML"]
  SR -->|"Flink 커넥터(읽기)"| FL2["Flink 배치 처리"]
  SR -->|"Arrow Flight SQL"| PY["Python·Java 클라이언트"]
  SR -->|"EXPORT / INSERT INTO FILES"| OS2["S3·HDFS 파일"]
```

---

## 1. 적재 방법 한 장 지도

**한 줄 정의**: StarRocks의 적재는 *SQL로 끌어오기(pull)* 와 *외부가 밀어넣기(push)* 두 부류로 나뉘고, 소스와 데이터 크기에 따라 방법이 정해진다.

**비유**: 택배를 받는 방법. 내가 가서 가져오기(FILES·Broker Load·Pipe·Routine Load) vs 기사님이 문 앞에 놓기(Stream Load·Flink/Spark/Kafka 커넥터).

| 방법 | 소스 | 배치/스트림 | 포맷 | 권장 크기(문서) | 동기/비동기 |
|---|---|---|---|---|---|
| INSERT INTO VALUES | SQL | 배치 | – | 소량(테스트) | 동기 |
| INSERT INTO SELECT FILES() | S3(v3.1+), HDFS·GCS·Azure·MinIO(v3.2+) | 배치 | Parquet·ORC(·CSV) | 메모리에 따라 다름 | 동기 |
| Stream Load | 로컬 파일·애플리케이션(HTTP) | 배치 | CSV·JSON·Arrow | 10GB 이하 | 동기 |
| Broker Load | HDFS·클라우드 스토리지·NAS | 배치 | CSV·Parquet·ORC·JSON(v3.2.3+) | 수십~수백 GB | 비동기 |
| Pipe (v3.2+) | HDFS·S3 | 배치 + 지속 | Parquet·ORC | 100GB~1TB 이상 | 비동기(지속 감시) |
| Routine Load | Kafka | 스트림(마이크로배치) | CSV·JSON·Avro(v3.0.1+) | MB~GB 단위 미니배치 | 상주 잡 |
| Spark Load | Hive(HDFS) + 외부 Spark | 배치 | CSV·Parquet·ORC | 수십 GB~TB | 비동기 |
| Stream Load 트랜잭션 인터페이스 (v2.4+) | Flink·Kafka 등 외부 시스템 | 2PC | CSV·JSON | 10GB 이하 | API |

생태계 도구: Kafka 커넥터(Kafka Connect), Spark 커넥터, Flink 커넥터, SMT(MySQL 등 → Flink → StarRocks 테이블·작업 SQL 생성), DataX, CloudCanal, Kettle 커넥터.

```mermaid
flowchart TD
  Q{"데이터가 어디 있나?"}
  Q -->|"Kafka"| K{"조인·복잡한 ETL 필요?"}
  K -->|"아니오"| RL["Routine Load<br/>(또는 Kafka 커넥터)"]
  K -->|"예"| FK["Flink로 가공 → Flink 커넥터"]
  Q -->|"S3·HDFS 파일"| O{"한 번? 계속 쌓임?"}
  O -->|"한 번, 소~중간"| FI["INSERT INTO SELECT FROM FILES()"]
  O -->|"한 번, 아주 큼"| BL["Broker Load"]
  O -->|"계속 새 파일이 옴"| PP["Pipe"]
  Q -->|"로컬 파일·앱이 HTTP로"| SL["Stream Load"]
  Q -->|"Iceberg·Hive 테이블"| CT["카탈로그 + INSERT INTO SELECT"]
  Q -->|"MySQL CDC"| CDC["Flink CDC / Kafka(Debezium) → Routine Load·커넥터<br/>→ Primary Key 테이블"]
```

!!! warning "함정"
    "Kafka면 무조건 Routine Load"가 아니다. 문서도 **여러 테이블 조인·ETL이 필요하면 Flink로 먼저 가공**하라고 안내한다. Routine Load는 컬럼 매핑·간단한 필터·파생 컬럼(S10) 정도까지만 된다.

!!! tip "실무 비교 (Owl 스택 기준)"
    | 지금 하는 일 | StarRocks에서 대응 |
    |---|---|
    | Debezium → MSK → (Kafka Connect) → Iceberg | Routine Load 또는 Kafka 커넥터 → **Primary Key 테이블**(op 필드로 upsert/delete, S10) |
    | Snowflake `COPY INTO` (스테이지 → 테이블, 한 번) | `INSERT INTO SELECT FROM FILES()` 또는 Broker Load |
    | Snowpipe (새 파일 자동 적재) | **Pipe** |
    | Iceberg 테이블을 웨어하우스로 복사 | Iceberg 카탈로그 + `INSERT INTO SELECT` (복사 없이 바로 쿼리도 가능 — S21) |

---

## 2. Spark 커넥터로 읽기

**한 줄 정의**: StarRocks Connector for Apache Spark로 StarRocks 테이블을 **Spark SQL 임시 뷰 / DataFrame(권장) / RDD**로 읽는다. Spark에서 복잡한 가공·ML을 할 때 쓴다.

**비유**: 도서관(FE)에서 "어느 서가(BE)에 어떤 책(tablet)이 있는지" 목록을 받고, 여러 명이 서가로 흩어져 동시에 가져오는 것.

```mermaid
sequenceDiagram
  participant S as Spark Driver/Executor
  participant FE as FE (http 8030 / query 9030)
  participant BE as BE 여러 대 (be_port 9060)
  S->>FE: 테이블 메타·쿼리 계획 요청 (+ filter.query 조건)
  FE-->>S: 읽을 tablet 목록 (파티션·버킷 프루닝 반영)
  par tablet 묶음마다 병렬
    S->>BE: tablet 읽기 요청
    BE-->>S: Arrow 형식 배치 (최대 batch.size 행)
  end
  Note over S: tablet 묶음 1개 = Spark 파티션 1개
```

| 속성 | 기본값 | 의미 |
|---|---|---|
| `starrocks.fe.http.url` (옛 이름 `starrocks.fenodes`) | – | FE HTTP 주소 |
| `starrocks.fe.jdbc.url` | – | FE MySQL 주소. **커넥터 1.1.0+부터 필수**(테이블 메타 조회) |
| `starrocks.table.identifier` | – | `db.table` |
| `starrocks.filter.query` | – | StarRocks 쪽에서 **먼저 거를 조건** → 파티션·버킷 프루닝, prefix index 필터 |
| `starrocks.filter.query.in.max.count` | 100 | IN 값이 이보다 많으면 pushdown 안 하고 Spark에서 필터 |
| `starrocks.request.tablet.size` | Integer.MAX_VALUE | Spark 파티션 하나에 묶을 tablet 수. **작게 → Spark 병렬↑, StarRocks 부담↑** |
| `starrocks.batch.size` | 4096 | BE에서 한 번에 읽는 최대 행 수 |
| `starrocks.exec.mem.limit` | 2GB | 쿼리당 메모리 한도 |
| `starrocks.request.query.timeout.s` | 3600 | 쿼리 타임아웃(1시간) |
| `starrocks.request.warehouse` (1.1.5+) | default_warehouse | shared-data에서 읽기를 처리할 warehouse |

타입 매핑 요점: DATE→DateType, DATETIME→TimestampType(1.1.0+; 1.0.0은 문자열), LARGEINT→String, JSON→String(1.1.2+), ARRAY/MAP/STRUCT(1.1.3+), **HLL·BITMAP은 읽기 미지원**.

```scala
// 보여주기용: dt 파티션 하나 + k=1 prefix index로 좁혀서 읽기
val df = spark.read.format("starrocks")
  .option("starrocks.table.identifier", "test.mytable")
  .option("starrocks.fe.http.url", "<fe_host>:8030")
  .option("starrocks.fe.jdbc.url", "jdbc:mysql://<fe_host>:9030")
  .option("starrocks.user", "root").option("starrocks.password", "")
  .option("starrocks.filter.query", "k=1 and dt='2022-01-02 08:00:00'")
  .load()
```

문서의 Best practices 예시: 조건 없이 읽으면 FE 로그의 계획에 `partitions=3/3`, `tabletRatio=9/9`(전부 스캔) → `dt` 조건을 주면 파티션 1개만, 버킷 키 `k` 조건까지 주면 tablet 1개만 읽는다.

!!! warning "함정"
    - Spark가 **BE에 직접** 붙는다. Spark 쪽에서 FE(8030, 9030)뿐 아니라 **BE `be_port`(9060)**까지 열려 있어야 한다.
    - 커넥터 1.1.1부터 MySQL JDBC 드라이버(`mysql-connector-java`)를 **번들하지 않는다**(GPL 라이선스). Spark classpath에 직접 넣어야 한다.
    - SELECT 권한이 있는 사용자만 읽을 수 있다.

!!! tip "실무 비교"
    | | StarRocks Spark 커넥터(읽기) | Iceberg를 Spark로 읽기 |
    |---|---|---|
    | 데이터를 주는 쪽 | **BE 프로세스**가 스캔해서 Arrow로 보내줌 | 서버 없음, Spark가 S3의 Parquet 파일을 직접 읽음 |
    | 필터 pushdown | `filter.query` → StarRocks가 파티션·버킷·인덱스로 거름 | Iceberg 메타데이터(파티션·컬럼 통계)로 파일 스킵 |
    | 부하 | StarRocks 클러스터 CPU·메모리를 씀 → 일반 쿼리와 경쟁 | 스토리지 I/O만 |

    그래서 문서도 "한 번에 너무 많이 읽지 않게 테이블 설계와 필터로 줄이라"고 한다. Snowflake Spark 커넥터도 쿼리를 Snowflake 쪽으로 pushdown하는 점은 비슷하다.

---

## 3. Flink 커넥터로 읽기 (짧게)

**한 줄 정의**: StarRocks Connector for Apache Flink로 StarRocks 데이터를 **한 번에 대량(bounded) 읽기**. Flink SQL(권장)과 DataStream 두 방식.

| 비교 | StarRocks Flink 커넥터 | Flink 기본 JDBC 커넥터 |
|---|---|---|
| 경로 | FE에서 쿼리 계획 → **여러 BE에서 병렬로** 읽음 | **FE 하나**를 통해 한 번에 하나씩 |
| 속도 | 빠름 | 느림 |

| 속성 | 기본값 | 의미 |
|---|---|---|
| `connector` | – | `starrocks` |
| `scan-url` / `jdbc-url` | – | FE HTTP(8030) / FE MySQL(9030) |
| `scan.params.query-timeout-s` | 600 | 읽기 작업 타임아웃 |
| `scan.params.mem-limit-byte` | 1GB | BE당 쿼리 메모리 한도 |
| `scan.max-retries` | 1 | 실패 시 재시도 횟수 |
| `scan.columns` / `scan.filter` | – | (DataStream) 읽을 컬럼 / 필터 조건 |

Flink SQL로 읽을 때 문서에 적힌 제약:

1. WHERE 조건은 **StarRocks로 pushdown**된다(따로 설정 불필요).
2. **LIMIT은 지원하지 않는다.**
3. StarRocks 읽기는 **checkpoint를 지원하지 않는다** → 읽기 작업이 실패하면 일관성 보장 X, **작업을 다시 만들어야** 한다.
4. Flink 테이블의 필드 순서는 StarRocks 테이블과 같아야 한다.

!!! warning "함정"
    "Failed to get next from be" 에러 → BE 설정 `scan_context_gc_interval_min`(기본 5분)을 늘려 스캔 컨텍스트가 일찍 정리되지 않게 한다(문서 FAQ).

!!! tip "실무 비교"
    쓰기 쪽 Flink 커넥터(S9)는 Stream Load 트랜잭션 인터페이스 + checkpoint로 exactly-once가 되지만, **읽기 쪽은 checkpoint가 없다**. 방향에 따라 보장이 다르다는 점만 기억하면 된다.

---

## 4. Arrow Flight SQL 실전 (Best practices)

**한 줄 정의**: Arrow Flight SQL은 결과를 **컬럼형(Arrow) 그대로** gRPC로 보내는 프로토콜. 문서 벤치마크 기준 MySQL 프로토콜보다 원시 전송은 **3~9배**, pandas DataFrame까지는 **19~97배** 빠르다.

**비유**: MySQL 프로토콜은 엑셀 표를 한 칸씩 읽어 불러주는 것, Arrow Flight는 열 단위로 묶은 상자를 통째로 건네는 것. 그런데 받는 쪽이 상자를 다시 한 칸씩 풀면 이점이 사라진다.

```mermaid
flowchart LR
  BE["BE: 컬럼형 결과"] -->|"MySQL 프로토콜<br/>행 단위 텍스트"| P1["PyMySQL: 셀마다 Python 객체 생성"] --> D1["pandas 변환 (느림)"]
  BE -->|"Arrow Flight<br/>컬럼 배치 그대로"| P2["ADBC: Arrow 버퍼 그대로"] --> D2["pandas / Parquet (거의 공짜)"]
```

속도를 가르는 지점(문서의 4가지):

| # | 상황 | 이렇게 | 피할 것 |
|---|---|---|---|
| 0 | 클라이언트 선택 | **ADBC 또는 FlightSqlClient로 raw Arrow 배치** (권장) | BI 도구·기존 JDBC 코드일 때만 Arrow Flight JDBC 드라이버 |
| 1 | Arrow Flight JDBC | `rs.getObject(i)` + 타입 캐스팅 | `rs.getString(i)` (모든 값을 문자열로 포맷) |
| 2 | raw 배치 순회 | `root.getVector()`를 **배치당 한 번**, 루프 밖에서 | 행마다 벡터 조회 |
| 3 | 숫자 컬럼 | 타입별 `.get(i)` → primitive, 할당 없음 | 범용 접근자(값마다 박싱) |
| 4 | Parquet로 저장 | Python **PyArrow**(코드 거의 없음) / 그냥 서버에서 **INSERT INTO FILES** | Java는 `WriteSupport`를 손으로 짜야 함 |

```python
# 보여주기용: 기존 pd.read_sql 코드에서 연결 객체만 바꾸면 된다
import adbc_driver_flightsql.dbapi as fl
with fl.connect(uri="grpc://<fe_host>:<arrow_flight_port>", db_kwargs={...}) as conn:
    df = pd.read_sql("SELECT * FROM my_table", conn)
```

!!! warning "함정"
    - 이득이 가장 큰 건 **숫자 컬럼이 많은 결과**. VARCHAR 위주면 이득이 작다(문서 벤치마크 2~3배대).
    - JDBC 인터페이스는 셀마다 박싱된 `Object`를 돌려줘야 해서, JDBC 드라이버를 쓰면 raw 배치보다 이득이 줄어든다.
    - "결과를 Parquet 파일로 떨구는 게 목적"이면 클라이언트로 끌어올 필요 없이 **INSERT INTO FILES**(S12)가 더 간단하다.

!!! tip "실무 비교"
    | | StarRocks Arrow Flight | Snowflake |
    |---|---|---|
    | 대량 결과를 pandas로 | ADBC Flight SQL → `fetch_arrow_table()` / `pd.read_sql` | Python 커넥터의 `fetch_pandas_all()`도 Arrow 기반 |
    | 파일로 떨구기 | INSERT INTO FILES | `COPY INTO @stage` |

---

## 5. 꺼내는 방법 종합

| 하고 싶은 일 | 방법 |
|---|---|
| 테이블·파티션 통째로 CSV 백업 | EXPORT |
| 쿼리 결과를 Parquet/ORC 파일로 | INSERT INTO FILES |
| Python·Java 앱으로 대량 결과 | Arrow Flight SQL |
| Spark에서 가공·ML | Spark 커넥터(읽기) |
| Flink 배치 작업의 입력 | Flink 커넥터(읽기) |
| BI·소량 조회 | MySQL 프로토콜 그대로 |

---

## 한눈에 요약

1. 적재 선택은 **소스(파일/Kafka/Flink/Spark/카탈로그) × 한 번/계속 × 크기**로 정한다. 계속 쌓이는 S3 파일은 Pipe, Kafka 단순 적재는 Routine Load, 조인·ETL은 Flink.
2. Spark·Flink 커넥터 읽기는 **FE에서 계획을 받고 여러 BE에서 병렬로 직접** 읽는다 → BE 포트까지 열려 있어야 한다.
3. Spark 읽기는 `starrocks.filter.query`로 파티션·버킷·prefix index를 타게 해서 읽는 양을 줄이고, `request.tablet.size`로 병렬도를 조절한다.
4. Flink 읽기는 bounded 배치 읽기, LIMIT·checkpoint 미지원 → 실패하면 다시 만든다.
5. Arrow Flight는 클라이언트가 **컬럼형 그대로** 받아야 빠르다(ADBC·typed 접근·PyArrow), 파일이 목적이면 INSERT INTO FILES.

## 출처

- [Loading options](https://docs.starrocks.io/docs/loading/loading_introduction/loading_introduction/)
- [Load data using tools](https://docs.starrocks.io/docs/loading/loading_tools/)
- [Read data from StarRocks using Spark connector](https://docs.starrocks.io/docs/unloading/Spark_connector/)
- [Read data from StarRocks using Flink connector](https://docs.starrocks.io/docs/unloading/Flink_connector/)
- [Arrow Flight SQL Best Practices](https://docs.starrocks.io/docs/unloading/arrow_flight_best_practices/)

(문서는 GitHub StarRocks/starrocks main 브랜치 `docs/en` 원본으로 읽음, 2026-12-06)

---

문제는 대화에서 풀어요.
