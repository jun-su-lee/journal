# 1장 · 레이크하우스·테이블 포맷·Hive 한계 + Iceberg 아키텍처·핵심 기능

> 학습: I1 (2026-12-12 완료) · 자료: [I1 학습자료](../lessons/I01-warehouse-lake-lakehouse-table-format.md)
> 학습: I2 (2026-12-13 완료) · 자료: [I2 학습자료](../lessons/I02-iceberg-architecture-features.md) — 아래 "Part 2"

## 그림으로 보기

```mermaid
flowchart TB
  E["⑤ 컴퓨트 엔진<br/>Spark · Flink · Trino · Snowflake"]
  C["④ 카탈로그<br/>테이블 이름 → 현재 메타데이터 위치"]
  T["③ 테이블 포맷<br/>파일 목록 + 통계 + 스냅샷"]
  F["② 파일 포맷<br/>Parquet · ORC · Avro"]
  S["① 스토리지<br/>S3 · GCS · ADLS · HDFS"]
  E --> C --> T --> F --> S
```

## 개념

### 웨어하우스 · 레이크 · 레이크하우스
- **정의**: 웨어하우스 = OLAP용으로 정리한 닫힌 시스템 / 레이크 = 오브젝트 스토리지 + 오픈 파일 / 레이크하우스 = 레이크 위에 오픈 테이블 포맷으로 ACID·성능.
- **비유**: 호텔 뷔페 / 정리 안 된 창고 / 재고 장부를 들인 창고.

| | 웨어하우스 | 레이크 | 레이크하우스 |
|---|---|---|---|
| 비용·개방성 | 비쌈·닫힘(lock-in) | 쌈·열림 | 쌈·열림 |
| ACID | 있음 | 없음 | 있음(테이블 포맷) |
| 엔진 | 벤더 엔진만 | 여러 엔진 | 여러 엔진이 같은 테이블 공유 |

- **함정**: 웨어하우스의 문제는 성능이 아니라 비용·폐쇄성. 레이크에 ACID가 없는 건 Parquet 탓이 아니라 "현재 파일 목록을 원자적으로 바꾸는 장치(테이블 포맷)"가 없어서.

### OLAP 5가지 부품
| 부품 | 역할 |
|---|---|
| 스토리지 | 바이트 저장 |
| 파일 포맷 | 파일 하나의 내부 구조(열 배치·압축·파일 내 통계) |
| 테이블 포맷 | 여러 파일을 하나의 테이블로: 파일 목록·스키마·파티션·통계·스냅샷 |
| 카탈로그 | 테이블 이름 → 현재 메타데이터 위치(포인터만) |
| 컴퓨트 엔진 | 쿼리 계획·실행 |

- **함정**: Parquet footer 통계는 파일을 열어야 보임. 테이블 포맷은 파일별 통계를 메타데이터에 모아 **파일을 열지 않고** 건너뜀.

### Hive 테이블 포맷의 한계
- **정의**: 디렉터리 = 테이블, 하위 디렉터리 = 파티션, 위치는 Hive Metastore.
- **한계**: 원자적 교체 단위가 파티션뿐(파일 단위 원자 교체 불가 → 일반 테이블에서 행 수정은 보통 파티션 `INSERT OVERWRITE`; Hive ACID 테이블은 delta 디렉터리로 행 수준 변경 가능하나 ORC·Hive에 묶임), 여러 파티션 원자 갱신 불가, 동시 쓰기 불안전, 파일 목록 LIST O(n), 사용자가 파티션 컬럼을 알아야 함(`event_ts` 조건만으론 `event_month` 가지치기 안 됨), 낡은 통계, S3 prefix throttling.
- **함정**: 엔진(Hive) 문제가 아니라 테이블 포맷(디렉터리 기반 추적) 문제.

## 책(2024) → 현재
- 최신 릴리스 1.12.0, 스펙 v1~v3 완성·v4 개발 중. 스펙 Goals(O(1) 스캔 계획, 커밋된 스냅샷만 읽기, 숨은 파티셔닝)가 Hive 한계와 1:1 대응.

## 실무 연결
- 내 스택: S3(스토리지) · Parquet(파일) · Iceberg(테이블 포맷) · Glue/REST(카탈로그) · Snowflake·Spark·Flink(엔진). Kafka Connect Iceberg Sink의 분 단위 커밋 + 동시 조회는 파일 단위 추적·원자적 커밋이 전제.

## 내가 헷갈렸던 점
- (I1 자료 문제 8/8, 첫 복습 8/8 — 틀린 개념 없음)

## 복습 때 질문해서 더 본 것 (2026-12-12 저녁)
- **Hive 격리 수준**: 일반 Hive 테이블엔 트랜잭션이 없어 ANSI 격리 수준이 딱 맞지 않음. 실행 중 태스크 출력은 숨김 경로(`.hive-staging`·`_temporary`)라 대체로 안 보이지만, 커밋(삭제+이동, S3는 copy+delete)이 비원자적이라 반쯤 커밋된 상태·빈 파티션이 보이고, 파티션 간 일관성 없음, 긴 쿼리 중 파일 삭제로 실패 가능. 예외: 포인터 교체(`SET LOCATION`)는 파티션 하나만 원자적, `hive.support.concurrency` 락(기본 꺼짐, Spark·Trino 무시), Hive ACID는 스냅샷 격리. Iceberg: 읽기는 스냅샷 고정, 쓰기는 CAS + `write.*.isolation-level`(기본 serializable).
- **정정 — "행 몇 개 수정에도 파티션 전체 재작성"은 과장**: 파일만 직접 바꿀 수는 있지만 원자성이 없음, Hive ACID(transactional, ORC)는 delta/delete_delta로 행 수준 변경 가능. 정확한 요지는 "포맷이 보장하는 원자적 교체 단위가 파티션뿐".
- **계획 단계 LIST 비용**: Hive는 파일 목록이 어디에도 적혀 있지 않음 → 파티션마다 S3 LIST(한 번에 최대 1,000개) → 계획 비용 O(파티션 + 파일). 통계는 footer를 또 열어야 함. Iceberg는 manifest에 경로·파일별 통계가 있어 LIST 없이 manifest list 요약 → manifest 순으로 건너뜀(스펙 Goals "O(1) 원격 호출").
- **다중 파티션 원자성**: Hive Metastore는 파티션마다 위치 포인터가 따로 있음 → 하나는 원자적이지만 여러 개를 한 단위로 바꿀 장치가 없음 → 중간 상태가 보이고 실패하면 그대로 남음. Iceberg는 테이블당 포인터 하나(현재 metadata.json)를 CAS로 바꿔 스냅샷 단위로 커밋.
- **S3 throttling**: S3 한도는 접두사별(대략 PUT 3,500/s, GET 5,500/s, 초과 시 503 SlowDown). Hive는 "경로 = 파티션"이라 핫 파티션이 곧 핫 접두사. Iceberg는 경로를 manifest에 적으므로 `write.object-storage.enabled=true`로 해시 디렉터리를 앞에 붙여 분산(I10).

## 관련 노트 · 출처
- 다음: I2 Iceberg 아키텍처(파일 단위 추적)
- 책 1장 · <https://iceberg.apache.org/spec/> · <https://iceberg.apache.org/terms/>

---

# Part 2 · Iceberg 아키텍처와 핵심 기능 (I2)

## 그림으로 보기

```mermaid
flowchart TB
  Cat["카탈로그<br/>db.t → 현재 metadata.json 위치"]
  M["metadata.json (테이블 단위, 커밋마다 새로)<br/>스키마·spec·properties·스냅샷 목록·current-snapshot-id"]
  ML["manifest list snap-….avro (스냅샷 단위)<br/>manifest마다 한 줄: 경로·파티션 범위 요약·파일 수·sequence number"]
  MF["manifest (Avro)<br/>데이터·delete 파일마다 한 줄: 경로·파티션·컬럼 통계"]
  D["데이터 파일 · delete 파일 (Parquet 등)"]
  Cat --> M --> ML --> MF --> D
```

## 개념

### 핵심 아이디어
- **정의**: 테이블 = 디렉터리가 아니라 **메타데이터에 적힌 파일 목록**. Iceberg는 파일 포맷도 엔진도 아닌 스펙 + 라이브러리(Netflix 2017 → ASF TLP 2020).

### 3계층과 읽기 경로
| 층 | 들고 있는 것 |
|---|---|
| 카탈로그 | 현재 metadata.json 위치(포인터)만 |
| metadata.json | 테이블 단위 상태: 스키마·partition spec·sort order·properties·스냅샷 목록·refs |
| manifest list | 스냅샷 하나를 이루는 manifest 목록 + manifest별 요약 |
| manifest | 데이터·delete 파일 목록 + 파일별 통계 |
- 읽기: 카탈로그 → metadata.json → manifest list(파티션 요약으로 manifest 건너뜀) → manifest(파일 통계로 파일 건너뜀) → 데이터 파일.

### ACID와 낙관적 동시성
- 커밋 = 새 metadata.json 작성 + 카탈로그 포인터 **CAS**("지금도 v5일 때만 v6로"). 지면 최신 버전을 다시 읽고 → 충돌 검사 → 그 위에 다시 얹어 재시도(`commit.retry.num-retries` 기본 4). 실제로 겹치는 변경일 때만 실패.

### 숨은 파티셔닝 · 파티션 진화
- `days(event_ts)`처럼 **변환으로 파티션 정의** → `WHERE event_ts …`만으로 가지치기.
- spec 변경은 메타데이터 연산: 옛 파일은 옛 spec 그대로(파일마다 `partition_spec_id`), 새 파일만 새 spec, 쿼리는 spec별로 나눠 계획.

### 스키마 진화
- 컬럼을 **field ID**로 추적 → drop 후 같은 이름으로 add해도 새 ID라 옛 값이 되살아나지 않음(이름 기준이면 un-delete, 위치 기준이면 값 밀림).

### 타임 트래블 · 롤백 · 행 수준 연산
- 스냅샷이 남아 있어 `VERSION/TIMESTAMP AS OF`, `rollback_to_snapshot`(포인터만 옮기는 새 커밋).
| | 쓰기 | 읽기 | 맞는 곳 |
|---|---|---|---|
| COW | 파일 통째로 재작성(비쌈) | 빠름 | 수정 드묾 |
| MOR | delete file로 표시(쌈) | 읽을 때 병합(느림) | CDC·스트리밍 upsert |

## 실무 연결
- Kafka Connect Iceberg Sink의 upsert = equality delete 기반 MOR → delete file 누적 → 주기적 컴팩션 필요. Sink와 Spark 컴팩션 동시 커밋 = CAS 재시도 상황.

## 내가 헷갈렸던 점
- (I2 자료 문제 8/8 — 틀린 개념 없음)

## 질문해서 더 본 것 (2026-12-13 저녁)
- **metadata.json vs manifest list를 나눈 이유**: 범위가 다름(테이블 전체 vs 스냅샷 하나). metadata.json은 커밋마다 통째로 다시 쓰므로 작아야 함 → 스냅샷당 manifest list 경로 한 줄만. manifest list는 불변·스냅샷 1:1, 기존 manifest를 참조로 공유. 쿼리는 고른 스냅샷의 list 하나만 열고 파티션 요약으로 manifest를 안 열고 건너뜀. JSON(작고 읽기 쉬움) vs Avro(행 많고 정형). 스펙: v1은 snapshot에 `manifests`(경로 목록 인라인) 허용, **v2부터 `manifest-list` 필수**. v4(개발 중)는 manifest list를 스냅샷당 root manifest로 대체.
- **이름**: metadata = 테이블에 대한 데이터(`v3.metadata.json` / `00003-<uuid>.metadata.json`), manifest = 적하 목록(무엇이 들었나), manifest list = 목록들의 목록(`snap-<snapshot-id>-<attempt>-<uuid>.avro`, 스펙의 "snapshot root file"). 유래는 공식 설명 없음, 단어 뜻 기준 해석.
- **manifest list 한 줄 = 참조 + 요약**: `manifest_path`·`manifest_length`·`partition_spec_id`·`content`·`sequence_number`·`min_sequence_number`·`added_snapshot_id`·파일/행 수·`partitions`(lower/upper bound, contains_null). manifest 안의 파일 항목은 복사하지 않음. v6 = v5의 [m1,m2,m3] 줄 + 새 m4, m1~m3 파일은 공유.
- **커밋 재시도와 sequence number 상속**: 재시도 때 데이터 파일·새 manifest는 재사용, manifest list와 metadata.json만 다시 씀. 커밋 번호가 6→7로 밀려도 manifest 안 항목은 sequence number가 null이고 manifest list 줄의 값을 물려받으므로 manifest list만 새로 쓰면 됨. Java: `SnapshotProducer.commit()` 재시도 루프 → `refresh` → `apply()`가 새 manifest list 작성, 파일 이름의 `<attempt>`가 시도 번호.

## 출처
- 책 1장 · https://iceberg.apache.org/spec/ (Snapshots, Manifest Lists, Sequence Number Inheritance, Version 2) · https://iceberg.apache.org/docs/latest/reliability/ · https://iceberg.apache.org/docs/latest/evolution/ · https://iceberg.apache.org/docs/latest/configuration/
