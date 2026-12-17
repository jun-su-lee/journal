# I4 · 메타데이터 레이어 — metadata.json · manifest list · manifest · Puffin

책: 2장 *The Architecture of Apache Iceberg* — The Metadata Layer(Manifest Files · Manifest Lists · Metadata Files · Puffin Files) · The Catalog

**오늘 목표**

1. 카탈로그 → **metadata.json → manifest list → manifest → 데이터 파일**로 이어지는 트리를 그리고, 층마다 "무엇을 담는지" 한 줄로 말할 수 있다.
2. 커밋 한 번이 **어떤 파일을 새로 쓰고 어떤 파일을 재사용하는지** 안다.
3. 쿼리가 이 트리를 위에서 아래로 내려가며 **두 번 걸러내는**(manifest list의 파티션 요약 → manifest의 파일 통계) 흐름을 설명할 수 있다.

> 지난 단원과의 연결: I3에서는 맨 아래 데이터 레이어(데이터 파일·삭제 파일)를 봤다. 오늘은 그 파일들을 **가리키고 요약하는 위층**이다. I3의 "매니페스트가 가리켜야 테이블의 일부"라는 말이 오늘 구조로 완성된다.

## 큰 그림

```mermaid
flowchart TB
  C["카탈로그<br/>db.orders → 현재 metadata.json 위치(포인터)"]
  subgraph ML["메타데이터 레이어 — 모두 불변 파일"]
    direction TB
    M["metadata.json (v5)<br/>스키마들 · 파티션 spec들 · 속성<br/>스냅샷 목록 · current-snapshot-id · refs"]
    L1["manifest list (스냅샷 S3)<br/>snap-…avro"]
    L0["manifest list (스냅샷 S2)"]
    MA["manifest A (Avro)<br/>파티션 day=12-14 파일들"]
    MB["manifest B (Avro)<br/>파티션 day=12-15 파일들"]
    MC["delete manifest C"]
    PF["Puffin 통계 파일<br/>(NDV 스케치)"]
  end
  subgraph DL["데이터 레이어"]
    D1["data 1.parquet"]
    D2["data 2.parquet"]
    D3["data 3.parquet"]
    DD["delete / DV"]
  end
  C --> M
  M -->|"current snapshot"| L1
  M -.->|"옛 스냅샷(타임 트래블)"| L0
  M -.->|"statistics"| PF
  L1 --> MA & MB & MC
  L0 --> MA
  MA --> D1 & D2
  MB --> D3
  MC --> DD
```

| 층 | 파일 | 담는 것 | 형식 |
|---|---|---|---|
| 카탈로그 | (파일 아님) | 테이블 이름 → **현재 metadata.json 위치** | 카탈로그 구현마다 다름 |
| 테이블 메타데이터 | `metadata.json` | 테이블 전체 상태: 스키마·파티션·정렬·속성·**스냅샷 목록** | JSON |
| 스냅샷 루트 | manifest list | 스냅샷 하나를 이루는 **매니페스트 목록 + 매니페스트별 요약** | Avro |
| 매니페스트 | manifest | 데이터/삭제 파일 목록 + **파일별 파티션 값·컬럼 통계** | Avro |
| 보조 통계 | Puffin | 테이블 수준 통계(NDV 스케치), v3 DV | Puffin(자체 바이너리) |

---

## 1. 메타데이터 트리 — 왜 3단으로 나눴나

**한 줄 정의**: 메타데이터 레이어는 "테이블 = 이 파일들"이라는 목록을 **트리**로 나눠 저장한다. 위로 갈수록 요약, 아래로 갈수록 상세.

**비유**: 도서관. metadata.json은 **도서관 안내판**(지금 어느 서가 배치도를 쓰는지), manifest list는 **서가 배치도**(서가마다 "역사 1900~1950" 같은 라벨), manifest는 **서가별 책 목록 카드**(책마다 쪽수·주제 범위), 데이터 파일은 **책**.

| 나눈 이유 | 효과 |
|---|---|
| 커밋마다 전체 목록을 다시 쓰지 않기 | 새 파일만 담은 **새 manifest 하나** + 작은 manifest list만 새로 씀, 옛 manifest는 **재사용** |
| 위층 요약으로 아래층을 건너뛰기 | 쿼리 계획 때 manifest list만 보고 대부분의 manifest를 **열지도 않음** |
| 스냅샷끼리 공유 | 스냅샷 S2와 S3가 같은 manifest A를 같이 가리킴 → 타임 트래블 비용 ↓ |
| LIST 없이 파일 찾기 | 디렉터리를 나열하지 않고 트리만 따라가면 정확한 파일 목록이 나옴(I1 Hive 한계 해결) |

!!! warning "함정"
    "manifest list = 스냅샷"이라고 외우면 반만 맞다. **스냅샷 자체(ID, 부모, 시각, summary)는 metadata.json 안**에 있고, 스냅샷 항목이 자기 manifest list 파일 경로를 가리킨다.

---

## 2. metadata.json — 테이블의 현재 상태 한 장

**한 줄 정의**: 테이블 메타데이터 파일. 테이블을 바꿀 때마다(데이터 커밋, 스키마 변경, 속성 변경 모두) **새 파일**이 생기고, 카탈로그 포인터가 그 새 파일로 옮겨 간다.

**비유**: 매번 새로 인쇄하는 "오늘자 안내판". 어제 안내판은 고치지 않고 옆에 쌓아 둔다(metadata-log).

| 필드 | 뜻 | 비고 |
|---|---|---|
| `format-version` | 스펙 버전(1/2/3) | 리더가 지원 못 하면 예외 |
| `table-uuid` | 테이블 고유 ID | 새로 고친 뒤 UUID가 다르면 예외(다른 테이블로 바꿔치기 방지) |
| `location` | 테이블 기본 위치 | 데이터·메타데이터를 쓸 곳 |
| `last-sequence-number` | 지금까지 준 가장 큰 sequence number | I3의 삭제 적용 판단에 쓰는 그 번호 |
| `last-column-id` | 지금까지 준 가장 큰 field ID | drop 후 re-add해도 ID가 재사용되지 않는 이유 |
| `schemas` + `current-schema-id` | **스키마 전체 이력** + 현재 스키마 | |
| `partition-specs` + `default-spec-id` | 파티션 spec 전체 이력 + 쓰기용 기본 spec | 읽기는 manifest마다 적힌 spec을 씀 |
| `sort-orders` + `default-sort-order-id` | 정렬 순서 | |
| `properties` | 테이블 속성(`commit.retry.num-retries` 등) | |
| `snapshots` | **유효한 스냅샷 목록** | 각 스냅샷 → manifest list 경로 |
| `current-snapshot-id` · `refs` | 현재 스냅샷, 브랜치·태그 | `main`은 항상 current를 가리킴 |
| `snapshot-log` · `metadata-log` | 현재 스냅샷 변경 이력 · 이전 metadata.json 경로 이력 | |
| `statistics` · `partition-statistics` | Puffin 통계 파일·파티션 통계 파일 목록 | 읽기에 필수 아님 |
| `next-row-id` | (v3) 다음 행 ID | row lineage(I23) |

파일 이름(Java 구현): `metadata/00005-<uuid>.metadata.json` — 앞 숫자가 버전, 뒤는 겹치지 않게 붙인 UUID.

```json
{
  "format-version": 2,
  "table-uuid": "a1b2…",
  "location": "s3://lake/db/orders",
  "last-sequence-number": 3,
  "current-schema-id": 1,
  "default-spec-id": 0,
  "current-snapshot-id": 3003,
  "snapshots": [
    {"snapshot-id": 3002, "sequence-number": 2, "manifest-list": "s3://…/snap-3002-1-….avro",
     "summary": {"operation": "append", "added-data-files": "2"}},
    {"snapshot-id": 3003, "parent-snapshot-id": 3002, "sequence-number": 3,
     "manifest-list": "s3://…/snap-3003-1-….avro",
     "summary": {"operation": "overwrite"}}
  ],
  "metadata-log": [{"timestamp-ms": 1765…, "metadata-file": "s3://…/00004-….metadata.json"}]
}
```

| 속성 | 기본값 | 역할 |
|---|---|---|
| `write.metadata.previous-versions-max` | 100 | metadata-log에 추적할 이전 metadata.json 개수 |
| `write.metadata.delete-after-commit.enabled` | false | 커밋 후 추적 범위를 벗어난 **가장 오래된 metadata.json 삭제** |
| `write.metadata.compression-codec` | none | `gzip`이면 `.gz.metadata.json` |

!!! warning "함정"
    `expire_snapshots`는 오래된 **스냅샷과 그 데이터·manifest 파일**을 지우지만, 쌓인 **metadata.json 파일 자체**는 따로다. 커밋이 잦은 테이블은 위 두 속성을 켜지 않으면 `metadata/` 폴더에 JSON이 끝없이 쌓인다. 게다가 metadata.json은 **스냅샷 목록 전체**를 담으므로 스냅샷을 만료하지 않으면 파일 하나하나도 점점 커진다.

!!! tip "실무 연결"
    Kafka Connect Iceberg Sink는 커밋 주기(`iceberg.control.commit.interval-ms`, 기본 5분)마다 테이블당 커밋 1번 → **metadata.json 1개**. 테이블 100개면 하루 약 2.9만 개. `write.metadata.delete-after-commit.enabled=true` + 적절한 `previous-versions-max`를 테이블 생성 때 같이 넣어 두는 것이 좋다.

---

## 3. 스냅샷 — metadata.json 안의 한 항목

**한 줄 정의**: 어느 시점에 테이블이 "이 파일들"이었다는 기록. 실체는 metadata.json의 `snapshots` 배열 원소이고, 파일 목록은 manifest list에 위임한다.

| 필드 | 뜻 |
|---|---|
| `snapshot-id` · `parent-snapshot-id` | 고유 ID와 부모(이력 체인) |
| `sequence-number` | 커밋 순서(v2+) — I3의 삭제 적용 비교에 쓰임 |
| `timestamp-ms` | 생성 시각 — 타임 트래블 `TIMESTAMP AS OF`, 만료 기준 |
| `manifest-list` | 이 스냅샷의 manifest list 경로 |
| `summary.operation` | `append` · `replace` · `overwrite` · `delete` |
| `schema-id` | 스냅샷 당시 스키마 |

| operation | 뜻 | 예 |
|---|---|---|
| `append` | 데이터 파일 추가만 | INSERT, Kafka Connect 일반 커밋 |
| `replace` | 파일을 바꾸지만 **데이터 내용은 그대로** | 컴팩션(`rewrite_data_files`) |
| `overwrite` | 파일 추가·제거로 논리적 덮어쓰기 | MERGE, INSERT OVERWRITE |
| `delete` | 파일 제거 또는 삭제 파일 추가 | DELETE |

!!! tip "실무 연결"
    스트리밍 읽기는 새 스냅샷마다 "새로 추가된 파일 = 새 행"으로 보고 다운스트림에 보낸다. 컴팩션은 이미 보낸 행을 **새 파일로 다시 쓰므로**, 그냥 두면 같은 행이 한 번 더 나간다(중복). 그래서 `operation` 라벨을 보고 다르게 처리한다.

    | operation | 뜻 | Spark Structured Streaming 읽기 |
    |---|---|---|
    | `append` | 진짜 새 행 | 읽어서 보냄 |
    | `replace` | 파일만 바뀜, 행 내용 그대로(컴팩션) | **건너뜀** → 중복 없음 |
    | `overwrite` · `delete` | 기존 행이 바뀌거나 지워짐 | 기본은 **에러로 멈춤**(append 스트림으로 표현 불가). `streaming-skip-overwrite-snapshots=true` 등으로 무시 가능(I19) |

    비유: 택배 수신함 — `append`는 새 택배라서 받고, `replace`는 같은 물건을 큰 상자로 다시 포장한 것이라 무시하고, `overwrite`는 "이미 보낸 물건을 바꿔 달라"는 요청이라 수신함으로는 처리할 수 없어 담당자를 부른다(에러).

---

## 4. manifest list — 스냅샷의 서가 배치도

**한 줄 정의**: 스냅샷 하나를 구성하는 **manifest 파일 목록**. 매니페스트마다 파티션 값의 범위 요약과 파일 수를 같이 적어 둬서, 쿼리가 필요 없는 매니페스트를 **열지 않고** 건너뛰게 한다.

| 필드(`manifest_file`) | 뜻 |
|---|---|
| `manifest_path` · `manifest_length` | 매니페스트 위치·크기 |
| `partition_spec_id` | 그 매니페스트를 쓸 때의 파티션 spec |
| `content` | 0 = data, 1 = deletes |
| `sequence_number` · `min_sequence_number` | 매니페스트가 추가된 seq · 안의 살아 있는 파일 중 최소 data seq |
| `added_snapshot_id` | 이 매니페스트를 추가한 스냅샷 |
| `added/existing/deleted_files_count`, `…_rows_count` | 상태별 파일·행 수 |
| `partitions` (`field_summary` 목록) | 파티션 필드마다 `contains_null` · `contains_nan` · `lower_bound` · `upper_bound` |
| `first_row_id` | (v3) row lineage용 |

```mermaid
flowchart LR
  Q["WHERE day = '2026-12-15'"] --> ML
  subgraph ML["manifest list"]
    A["manifest A<br/>day: 12-01 ~ 12-07"]
    B["manifest B<br/>day: 12-08 ~ 12-14"]
    C["manifest C<br/>day: 12-15 ~ 12-16"]
  end
  A -->|"범위 밖 → 안 엶"| X1["skip"]
  B -->|"범위 밖 → 안 엶"| X2["skip"]
  C -->|"범위 안 → 엶"| O["manifest C 읽기"]
```

파일 이름(Java 구현): `metadata/snap-<snapshot-id>-<attempt>-<uuid>.avro`. 커밋을 재시도하면 manifest list는 **새로 쓴다**(목록과 seq가 바뀌므로).

!!! warning "함정"
    파티션 범위 요약은 **매니페스트 단위**다. 매니페스트 하나에 12-01부터 12-16까지 섞여 있으면 범위가 넓어 거의 못 건너뛴다. 매니페스트가 파티션별로 잘 모여 있어야 이 1차 가지치기가 효과적이다 → `rewrite_manifests`(I10·I14)가 매니페스트를 파티션 기준으로 다시 묶는 이유.

---

## 5. manifest — 파일 하나하나의 목록 카드

**한 줄 정의**: 데이터 파일 또는 삭제 파일의 목록. 파일마다 경로·포맷·**파티션 값**·행 수·크기·**컬럼별 통계**를 담는다. v1~v3에서는 Avro이고, 한 매니페스트 안의 파일은 모두 **같은 파티션 spec**이다.

| 항목(`manifest_entry`) | 뜻 |
|---|---|
| `status` | 0 = EXISTING, 1 = ADDED, 2 = DELETED |
| `snapshot_id` | 추가(또는 삭제)한 스냅샷 — null이면 상속 |
| `sequence_number` · `file_sequence_number` | data seq · 파일을 추가한 커밋의 seq — null이면 상속 |
| `data_file.content` | 0 = DATA, 1 = POSITION DELETES, 2 = EQUALITY DELETES |
| `data_file.file_path` · `file_format` · `partition` · `record_count` · `file_size_in_bytes` | 파일 기본 정보 |
| `value_counts` · `null_value_counts` · `nan_value_counts` | **field ID → 개수** 맵 |
| `lower_bounds` · `upper_bounds` | **field ID → min / max** 맵 (2차 가지치기) |
| `split_offsets` | row group 시작 위치(병렬 읽기 분할용) |
| `equality_ids` · `referenced_data_file` · `content_offset/size` | 삭제 파일용(I3) |

**status의 뜻** — 스캔은 살아 있는(EXISTING·ADDED) 항목만 쓴다. DELETED는 "이 스냅샷에서 목록에서 빠졌다"는 **기록용**이고, 파일을 실제로 지운 것이 아니다(옛 스냅샷이 여전히 그 파일을 가리킬 수 있다).

```mermaid
sequenceDiagram
  participant W as Writer
  participant S as 스토리지
  participant C as 카탈로그
  W->>S: data 파일 쓰기
  W->>S: 새 manifest 쓰기 (status=ADDED, seq=null)
  W->>S: 새 manifest list 쓰기 (옛 manifest 재사용 + 새 manifest, seq=4)
  W->>S: 새 metadata.json 쓰기 (snapshot 추가)
  W->>C: 포인터 교체 (v4 → v5, CAS)
  Note over W,C: CAS 실패 → manifest는 그대로 두고<br/>manifest list·metadata.json만 다시 써서 재시도
```

**sequence number 상속** — 새로 추가한 파일은 매니페스트에 seq를 **null**로 쓴다. 커밋이 성공하기 전에는 번호를 모르기 때문이다. 읽을 때 manifest list에 적힌 그 매니페스트의 seq를 물려받는다. 덕분에 커밋 재시도 때 **매니페스트는 다시 쓰지 않고** manifest list만 다시 쓰면 된다.

| 속성 | 기본값 | 역할 |
|---|---|---|
| `commit.manifest-merge.enabled` | true | 쓰기 때 작은 매니페스트를 자동 병합 |
| `commit.manifest.min-count-to-merge` | 100 | 매니페스트가 이만큼 쌓여야 병합 |
| `commit.manifest.target-size-bytes` | 8 MB | 병합 목표 크기 |

!!! note "fast append"
    append 커밋은 기존 매니페스트를 고치지 않고 **새 파일만 담은 새 매니페스트**를 추가한다(fast append). 커밋은 빠르지만 커밋이 잦으면 작은 매니페스트가 쌓인다. Spark의 일반 append는 위 merge 속성에 따라 병합하고, 스트리밍 쓰기(Flink·Kafka Connect 등)는 fast append를 쓰는 경우가 많아 주기적인 `rewrite_manifests`가 필요하다.

!!! warning "함정"
    통계 맵의 키는 컬럼 이름이 아니라 **field ID**다(I3·I2와 같은 이유). 또 기본적으로 **앞쪽 100개 컬럼**까지만 통계를 모은다(`write.metadata.metrics.max-inferred-column-defaults`, I10). 넓은 CDC 테이블에서 뒤쪽 컬럼 조건으로는 파일 가지치기가 안 될 수 있다.

!!! tip "실무 연결"
    Debezium → Kafka Connect 싱크 테이블에서 "쿼리 계획(planning)만 수십 초"라면 작은 매니페스트가 수천 개 쌓인 경우가 많다. Spark에서 `SELECT count(*) FROM db.t.manifests`로 개수를 보고 `CALL system.rewrite_manifests('db.t')`로 묶는다.

---

## 6. Puffin — 행이 아닌 "통계·인덱스"를 담는 파일

**한 줄 정의**: 테이블 데이터로는 표현하기 어려운 **통계·인덱스 덩어리(blob)**를 담는 Iceberg 전용 파일 포맷. 읽기 정확성에는 필요 없고(무시해도 됨), 최적화용이다. v3부터는 deletion vector도 Puffin에 담는다.

```mermaid
flowchart LR
  subgraph P["Puffin 파일"]
    direction LR
    M1["Magic<br/>PFA1"] --> B1["Blob 1<br/>theta sketch<br/>(customer_id)"] --> B2["Blob 2<br/>deletion-vector-v1"] --> F["Footer<br/>Magic · Payload(JSON: blob 목록·offset·length) · 크기 · Flags · Magic"]
  end
```

| blob 타입 | 내용 | 쓰임 |
|---|---|---|
| `apache-datasketches-theta-v1` | 컬럼의 고유값 수(NDV) 근사 스케치 | 엔진 비용 기반 최적화(조인 순서 등) |
| `deletion-vector-v1` | 데이터 파일 하나의 삭제 위치 비트맵 | v3 행 단위 삭제(I3) |

- 통계용 Puffin은 metadata.json의 `statistics` 필드가 **스냅샷 ID와 함께** 가리킨다(스냅샷마다 통계가 다를 수 있으므로).
- DV용 Puffin은 manifest의 삭제 항목이 `content_offset`·`content_size_in_bytes`로 blob 위치를 직접 가리킨다.
- Spark: `CALL system.compute_table_stats('db.t')`로 NDV 통계 Puffin을 만든다.

!!! note "책(2024) → 현재"
    책은 Puffin을 "통계·인덱스를 위한 새 포맷"으로 소개한다. 현재(1.12) Puffin의 가장 큰 쓰임은 **v3 deletion vector**가 됐다. 또 파티션별 통계를 담는 **partition statistics 파일**(`partition-statistics`)이 스펙에 추가돼 있다.

---

## 7. 카탈로그 — 트리의 맨 위 포인터 하나

**한 줄 정의**: "테이블 `db.orders`의 현재 metadata.json은 여기"라는 **포인터 하나**를 들고 있고, 그 포인터를 **원자적으로 교체**(예전 값일 때만 새 값으로, CAS)하는 곳. 자세한 비교는 5장(I11·I12).

| 카탈로그 | 포인터를 어디에 두나 | 원자적 교체 방법 |
|---|---|---|
| Hive Metastore | 테이블 속성 `metadata_location` | 락 + 비교 후 갱신 |
| AWS Glue | 테이블 파라미터 `metadata_location` | 버전 ID 조건부 갱신 |
| JDBC | DB 테이블의 행 | `UPDATE … WHERE metadata_location = 옛 값` |
| REST | 서버가 관리 | 서버 쪽 커밋 API(요구사항 검사) |
| Hadoop(파일시스템) | `version-hint.text` + `v<N>.metadata.json` | 파일 rename(원자적 rename이 되는 FS에서만 안전) |

!!! warning "함정"
    Hadoop 카탈로그는 **원자적 rename**에 기대므로 S3 같은 오브젝트 스토리지에서는 동시 쓰기가 안전하지 않다. 운영에는 Glue·REST·JDBC 같은 카탈로그를 쓴다.

    보충(2026-12-16 사용자 지적): S3도 이제 조건부 쓰기를 지원한다. 2024년 8월부터 `If-None-Match`(없을 때만 쓰기), 2024년 11월부터 `If-Match`(ETag가 같을 때만 덮어쓰기)를 쓸 수 있다. 그래도 S3에는 여전히 rename 연산이 없다(S3A rename = 복사 + 삭제). Iceberg Java의 Hadoop 카탈로그(`HadoopTableOperations`)는 조건부 PUT이 아니라 Hadoop `FileSystem.rename`으로 `v<N>.metadata.json`을 확정한다. 그래서 공식 문서도 "Concurrent writes with a Hadoop catalog are not safe with a local FS or S3"라고 적고 있다. S3의 put-if-absent로 "한 번만 만들어지는 파일"을 커밋 수단으로 쓸 수 있어도, 지금의 Hadoop 카탈로그는 그 방식으로 구현되어 있지 않다.

!!! tip "실무 연결"
    Snowflake에서 외부(오브젝트 스토리지) 카탈로그로 Iceberg 테이블을 붙이면, Snowflake는 **특정 metadata.json 파일 경로**를 받아 그 트리를 읽는다. 그래서 다른 엔진이 커밋한 뒤 Snowflake 쪽은 새 metadata.json으로 **refresh**해야 최신 데이터가 보인다 — "어느 metadata.json을 보고 있나"가 엔진 간 데이터 차이의 첫 번째 확인 지점이다.

---

## 8. 한 번의 SELECT가 트리를 내려가는 길

```mermaid
sequenceDiagram
  participant E as 엔진
  participant C as 카탈로그
  participant S as 스토리지
  E->>C: db.orders 현재 metadata 위치?
  C-->>E: s3://…/00005-….metadata.json
  E->>S: metadata.json 읽기 (스키마, current snapshot)
  E->>S: manifest list 읽기
  Note over E: ① 파티션 요약으로 manifest 건너뛰기
  E->>S: 남은 manifest만 읽기
  Note over E: ② 파일별 파티션 값 + min/max로 데이터 파일 건너뛰기
  E->>S: 남은 데이터 파일 읽기 (+ 삭제 파일 적용)
  Note over E: ③ Parquet footer의 row group 통계로 한 번 더 (I3)
```

| 단계 | 보는 곳 | 건너뛰는 단위 |
|---|---|---|
| ① | manifest list `partitions` | 매니페스트 |
| ② | manifest `partition` · `lower/upper_bounds` | 데이터 파일 |
| ③ | Parquet footer | row group |

---

## 한눈에 요약

1. 트리: **카탈로그(포인터) → metadata.json → manifest list → manifest → 데이터/삭제 파일**. 모두 불변 파일, 바꿀 때는 새로 쓴다.
2. **metadata.json** = 테이블 전체 상태(스키마·spec·속성·스냅샷 목록·refs). 변경마다 새 파일 → `delete-after-commit` + `previous-versions-max`로 정리.
3. **manifest list** = 스냅샷 하나의 매니페스트 목록 + 파티션 범위 요약 → 매니페스트 단위 1차 가지치기.
4. **manifest**(Avro) = 파일별 파티션 값·field ID 기준 통계·status(EXISTING/ADDED/DELETED) → 파일 단위 2차 가지치기. seq는 null로 써서 상속 → 재시도 때 재사용.
5. **Puffin** = NDV 스케치·DV 같은 blob 파일(읽기 정확성엔 불필요). 카탈로그는 metadata.json 포인터를 **CAS로 교체**해 커밋을 원자적으로 만든다.

## 질문 모음 (2026-12-16 대화)

| 질문 | 짧은 답 |
|---|---|
| operation 1개 = 스냅샷 1개? | 데이터를 바꾸는 **커밋 1번 → 스냅샷 1개 → operation 1개**. MERGE도 1개(`overwrite`). 스키마·속성 변경은 metadata.json만 새로 쓰고 스냅샷은 없음 |
| 커밋 한 번에 avro를 몇 개 쓰나? | manifest list **1개** + manifest **0~N개**(바뀐 부분만, 옛 것은 재사용) |
| manifest는 데이터 파일 몇 개당 1개? | 고정 규칙 없음. 커밋에서 추가된 파일을 한 manifest에 담고 `commit.manifest.target-size-bytes`(8MB)를 넘으면 나눔. spec이 다르거나 data/delete면 따로 |
| 둘 다 v5를 보고 커밋하면 파일 번호는? | 둘 다 `00006-<uuid>`를 만들고, 포인터 CAS에 성공한 쪽만 테이블이 됨. 진 쪽은 재시도 때 `00007-<uuid>` |
| 스키마 변경과 INSERT가 겹치면? | 데이터 커밋은 자동 재시도로 성공(옛 파일의 새 컬럼은 NULL). 스키마 변경(`SchemaUpdate`)은 재시도 없이 실패 → 다시 실행 |
| seq null은 언제 실제 값이 되나? | 읽을 때 메모리에서(manifest list 값 상속). 그 항목이 새 manifest로 옮겨 적힐 때(EXISTING·DELETED) 실제 숫자로 기록 |
| DELETED는 왜 남기나? | 스캔엔 안 씀. "이번 스냅샷에서 빠진 파일" 기록 → `expire_snapshots`(물리 삭제 후보), 동시 커밋 충돌 검사, changelog가 전체 목록 비교 없이 변경분을 앎. 다음에 manifest를 다시 쓸 때 사라짐 |

## 출처

- 책: 『Apache Iceberg: The Definitive Guide』 2장 *The Architecture of Apache Iceberg* — The Metadata Layer(Manifest Files, Manifest Lists, Metadata Files, Puffin Files), The Catalog
- Table Spec — Overview · Manifests · Manifest Schema · Inheritance · Snapshots · Manifest Lists · Scan Planning · Table Metadata · Table Statistics · Commit Conflict Resolution and Retry · File System Tables: <https://iceberg.apache.org/spec/>
- Puffin Spec(파일 구조, `apache-datasketches-theta-v1`, `deletion-vector-v1`): <https://iceberg.apache.org/puffin-spec/>
- Configuration(`write.metadata.*`, `commit.manifest*`): <https://iceberg.apache.org/docs/latest/configuration/>
- Maintenance(Remove old metadata files, Rewrite manifests): <https://iceberg.apache.org/docs/latest/maintenance/>
- Kafka Connect(`iceberg.control.commit.interval-ms`): <https://iceberg.apache.org/docs/latest/kafka-connect/>
- 기준 버전: 최신 릴리스 1.12.0, 문서는 apache/iceberg main 브랜치(2026-12-16). v4 스펙(root manifest·Parquet manifest)은 개발 중이라 이 자료에서는 v1~v3 구조로 설명했다.

---

문제는 대화에서 풀어요.
