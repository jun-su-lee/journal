---
title: S12 내보내기·strict mode·JSON 적재·적재 운영
unit: S12
learned: 2026-12-05
updated: 2026-12-05
---

# S12 내보내기 · strict mode · JSON 적재 · 적재 운영

## 개요

적재 파트의 마무리. 데이터를 **꺼내는** 세 갈래(EXPORT, INSERT INTO FILES, Arrow Flight SQL), 적재 중 **타입이 안 맞는 행**의 처리(strict mode), **JSON을 컬럼으로 펼치는** 옵션(json_root, strip_outer_array, jsonpaths), 그리고 적재가 느리거나 실패할 때 보는 곳(rowset 수, `information_schema.loads`, 메모리·동시성 한도)을 다룬다. Spark Load와 Pulsar는 짧게. 학습자료: [S12 학습자료](../lessons/S12-unload-strict-json.md)

## 그림으로 보기

```mermaid
flowchart LR
  K["Kafka / Pulsar"] -->|"Routine Load"| SR
  F["JSON·CSV 파일"] -->|"Stream Load"| SR
  H["HDFS·Hive 대량"] -->|"Spark Load"| SR
  SR[("StarRocks<br/>strict mode 판정")]
  SR -->|"EXPORT: 테이블 통째 CSV"| O1["S3·HDFS"]
  SR -->|"INSERT INTO FILES: 쿼리 결과"| O2["S3·HDFS·GCS"]
  SR -->|"Arrow Flight SQL"| C["Python·Java 클라이언트"]
```

## 1. EXPORT vs INSERT INTO FILES

**한 줄 정의**: EXPORT = 테이블·파티션을 통째로 CSV로 내보내는 비동기 잡. INSERT INTO FILES = SELECT 결과를 Parquet·ORC·CSV 파일로 쓰는 SQL.

**비유**: 창고 통째 이사 vs 골라 담아 택배.

| 항목 | EXPORT | INSERT INTO FILES |
|---|---|---|
| 대상 | 테이블·파티션 | 임의의 쿼리 결과 |
| 포맷 | CSV | Parquet(v3.2+), ORC·CSV(v3.3+) |
| 실행 | 비동기, `SHOW EXPORT` | 동기 INSERT |
| 기타 | 기본 타임아웃 2시간, 몇십 GB 단위 권장 | `partition_by`, `single`, 파일당 기본 최대 1GB(`target_max_file_size`) |

**함정**: EXPORT는 FE 재시작·리더 변경 시 **실패 → 재제출**.

**실무 연결**: Snowflake `COPY INTO @stage FROM (SELECT ...)` ≈ INSERT INTO FILES. Iceberg로 쓰려면 Iceberg 카탈로그에 INSERT(Parquet, v3.2+).

**내가 헷갈렸던 점**
- (없음 — 12-05 자료 문제 2/2)

## 2. Arrow Flight SQL

**한 줄 정의**: 결과를 Arrow 컬럼형 그대로 클라이언트까지 보내는 프로토콜(v3.5.1+). 행 직렬화·역직렬화 없음.

**비유**: 표를 한 줄씩 불러주기(MySQL 프로토콜) vs 표 파일 통째로 건네기.

| 항목 | 내용 |
|---|---|
| `arrow_flight_port` | fe.conf·be.conf 각각(서로 다른 포트) |
| 클라이언트 | ADBC(Python·Java), `jdbc:arrow-flight-sql` |
| FE 프록시 모드 | 기본 on(처리량 약 8–10% 손해, 대신 BE 직접 접근 불필요) |

**함정**: 받은 뒤 행 객체로 바꾸면 이득이 사라진다. 프록시 모드가 기본이라 "FE를 안 거친다"는 틀림.

**실무 연결**: Snowflake Python 커넥터 `fetch_pandas_all()`도 Arrow 기반.

**내가 헷갈렸던 점**
- (없음)

## 3. strict mode

**한 줄 정의**: 타입 변환 실패·범위 초과 값이 있는 행을 off면 NULL로 넣고, on이면 그 행을 걸러낸다(`max_filter_ratio`에 계산).

**비유**: 틀린 칸만 지우고 제출 vs 틀린 답안지는 아예 빼기.

| 적재 방식 | 지정 | 기본값 |
|---|---|---|
| Stream Load | HTTP 헤더 `strict_mode` | false |
| Broker·Routine Load | 속성 `strict_mode` | false |
| INSERT | `enable_insert_strict` | true (v3.4.0+: 행 필터 + 상세 반환, 그 전엔 문장 전체 실패) |

- off + NOT NULL 컬럼이면 NULL을 못 넣으니 오류 행.
- 원본이 원래 NULL인 건 변환 실패가 아님.

**함정**: off는 실패를 숨긴다 — 불량 값이 조용히 NULL.

**실무 연결**: Snowflake `COPY INTO ... ON_ERROR`와 같은 고민. CDC 파이프라인에선 타입 불일치를 조용히 NULL로 만들지 말고 원인(매핑·스키마 변경)을 고친다.

**내가 헷갈렸던 점**
- 12-05 저녁 복습 Q3 ❌: strict_mode=true인데 'NULL로 적재'를 고름 → 켜짐 = 행 필터. 변형(기본값=꺼짐) ❌: '행 필터'를 고름 → 꺼짐 = NULL 적재. 켜짐/꺼짐 동작을 뒤바꿔 기억함. 추가 변형(켜짐·잘못된 날짜 → 필터) ✅.
  - 암기: **기본은 꺼짐 → NULL**, 켜면 → 필터(max_filter_ratio에 포함). INSERT만 v3.4+ enable_insert_strict 기본 true라 기본이 필터.
- 12-09 저녁 Q6 ❌(기본·nullable INT 'abc'에 '전체 실패'), V3 ❌(기본·nullable DATE에 '999행만 적재'): 기본인데도 '뭔가 막아 주겠지' 직관. **기본은 관대** — MySQL non-strict `sql_mode`처럼 NULL로 넣고 행을 버리지 않음. 전체 실패는 strict 켜짐 + 버린 비율 > max_filter_ratio일 때만.

  ```
  변환 실패 ─┬─ strict 꺼짐(기본) → NULL (NOT NULL 컬럼이면 그 행 에러)
            └─ strict 켜짐 → 행 버림 ─┬─ 비율 ≤ max_filter_ratio → 나머지 적재
                                      └─ 비율 > max_filter_ratio → 전체 실패
  ```
- 12-06 저녁 복습 V2 ❌: 기본값(꺼짐)인데 '행이 걸러짐'을 고름(세 번째 뒤바꿈). 같은 회차 V3(켜짐→필터) ✅, 변형(기본·잘못된 날짜→NULL) ✅, 변형(기본·NOT NULL 컬럼→에러) ✅.
  - 외우는 법: **strict(엄격)=버린다 / 기본(느슨)=NULL로 봐준다**.

## 4. JSON 적재 옵션

**한 줄 정의**: `json_root` = 파싱 시작점, `strip_outer_array` = 시작점의 배열을 벗겨 원소 하나 = 행 하나, `jsonpaths` = 필드↔컬럼 매핑(`columns` 순서대로).

**비유**: json_root는 "몇 쪽부터 읽어라", strip_outer_array는 "목록을 한 줄씩 잘라라", jsonpaths는 "어느 칸을 어디에 옮겨 적어라".

| 문서 모양 | 필요한 옵션 |
|---|---|
| `[{...},{...}]` (맨 바깥이 배열) | `strip_outer_array=true`만 |
| `{"data":[{...},{...}]}` (안쪽에 배열) | `json_root=$.data` + `strip_outer_array=true` |
| `{"payload":{...}}` (안쪽에 객체 하나) | `json_root=$.payload`만 |
| 필드 이름과 컬럼 이름이 다름 | `jsonpaths` + `columns` |

- 판단 순서: ① 원하는 데이터가 맨 바깥인가 안쪽인가 → 안쪽이면 json_root ② 그 위치가 배열인가 → 배열이면 strip_outer_array.
- 없는 필드 → NULL 허용 컬럼은 NULL, 기본값은 `columns`의 `ifnull(...)`.
- 지원: Stream Load, Routine Load(메시지 1개 = JSON 문서 1개), Broker Load(JSON v3.2.3+).

**함정**: Routine Load에서 배열 메시지가 여러 행이어도 Kafka offset은 1 증가. JSON 파싱 실패는 행 수를 몰라 1행 오류로 센다.

**실무 연결**: Debezium 메시지의 `payload.after` 같은 중첩 → Kafka Connect SMT(ExtractNewRecordState)로 평평하게 하거나, StarRocks에서 json_root/jsonpaths로 꺼낸다.

**내가 헷갈렸던 점**
- 12-05 자료 Q6 ❌: `{"data":[...]}`에 strip_outer_array만 고름 → 맨 바깥이 객체라 벗길 배열이 없음, json_root로 먼저 data로 이동.
- 변형 ❌: 맨 바깥이 배열인 파일에 json_root까지 필요하다고 고름 → strip_outer_array만. 변형 2(`{"payload":{...}}` → json_root만) ✅.
- 12-05 저녁 Q1 🔺: 맨 바깥 배열에 json_root="$" + strip을 고름(동작은 하지만 json_root 불필요). Q2(`$.rows` + strip) ✅.

## 5. 적재 고려사항·트러블슈팅

**한 줄 정의**: 적재는 BE 메모리·DB별 동시 트랜잭션·타임아웃 한도 안에서 돌고, 작은 적재가 잦으면 rowset(버전)이 쌓여 느려진다.

| 항목 | 설정 | 기본값 |
|---|---|---|
| 노드당 적재 메모리 | `load_process_max_memory_limit_bytes` / `_percent` | 100GB / 30% 중 작은 값 |
| DB별 동시 트랜잭션 | `max_running_txn_num_per_db` | 100 |
| INSERT 타임아웃 | `insert_timeout` | 14400초 |
| label 보관 | `label_keep_max_second` | 3일 |

| 증상 | 볼 곳 |
|---|---|
| rowset 과다 | `information_schema.be_tablets`의 `num_rowset`(100 넘으면 의심) |
| 불량 행 | `information_schema.loads`의 `ERROR_MSG`, `TRACKING_SQL`, `REJECTED_RECORD_PATH` |
| Stream Load 실패 행 | 응답의 `ErrorURL` |

**함정**: 버킷을 늘리는 건 처방이 아니다 — 원인은 적재 횟수.

**실무 연결**: Iceberg 작은 파일 문제와 같은 구조. 커밋 주기를 늘리는 것이 공통 처방.

**내가 헷갈렸던 점**
- (없음)

## 6. Spark Load·Pulsar (짧게)

| | Spark Load | Pulsar |
|---|---|---|
| 정체 | 외부 Spark가 ETL(정렬·집계·전역 사전) → BE가 결과를 가져감 | Routine Load `FROM PULSAR` |
| 용도 | 수십 GB~TB 초기 이관 | Pulsar 연속 적재 |
| 제한 | PK 테이블 불가, 소스는 CSV·Hive | 실험 기능(v2.5+), earliest/latest에서만 시작, exclusive 구독 |
| 상태 | `SHOW LOAD`(PENDING→ETL→LOADING→FINISHED) | `SHOW ROUTINE LOAD` |

Spark에서 넣을 땐 문서가 Spark connector를 "recommended"로 표시.

**내가 헷갈렸던 점**
- 12-05 저녁 Q4 ❌: Spark Load로 적재 불가한 타입을 Aggregate로 고름 → **Primary Key** 테이블이 불가(SparkLoad.md). 변형 ✅.

## 관련 노트

- [S7 적재·Stream Load](s07-loading.md) · [S8 Routine Load](s08-routine-load.md) · [S9 Broker Load·Pipe·커넥터](s09-broker-pipe-connectors.md) · [S10 PK 테이블 CDC](s10-pk-cdc-transform.md)

## 출처

- https://docs.starrocks.io/docs/unloading/Export.md · https://docs.starrocks.io/docs/unloading/unload_using_insert_into_files.md · https://docs.starrocks.io/docs/unloading/arrow_flight.md
- https://docs.starrocks.io/docs/loading/strict_mode.md · https://docs.starrocks.io/docs/loading/Json_loading/
- https://docs.starrocks.io/docs/loading/loading_introduction/loading_considerations.md · https://docs.starrocks.io/docs/loading/loading_introduction/troubleshooting_loading.md
- https://docs.starrocks.io/docs/loading/spark/SparkLoad/ · https://docs.starrocks.io/docs/loading/load_from_pulsar/ · https://docs.starrocks.io/docs/loading/loading_introduction/feature-support-loading-and-unloading/
