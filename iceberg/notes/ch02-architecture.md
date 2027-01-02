# 2장 · Iceberg 아키텍처: 데이터 레이어 → 메타데이터 레이어

> 학습: I3 (2026-12-16 완료) · I4 (2026-12-16 완료) · 자료: [I3 학습자료](../lessons/I03-data-layer-delete-files.md) · [I4 학습자료](../lessons/I04-metadata-layer.md)

## 그림으로 보기

```mermaid
flowchart TB
  MF["manifest<br/>content = DATA / POSITION_DELETES / EQUALITY_DELETES"]
  D1["data file A.parquet"]
  D2["data file B.parquet"]
  PD["position delete<br/>(A.parquet, pos 7)"]
  ED["equality delete<br/>equality_ids=[1] → id = 1500"]
  DV["deletion vector (v3)<br/>Puffin 비트맵 B.parquet → {3, 9}"]
  MF --> D1 & D2 & PD & ED & DV
  PD -. "경로 + 행 번호" .-> D1
  ED -. "값이 같으면 삭제" .-> D2
  DV -. "파일 하나의 삭제 위치" .-> D2
```

## 개념

### 데이터 레이어 = 불변 파일
- **정의**: 실제 행을 담은 파일. 한 번 쓰면 고치지 않고, 변경은 "새 파일 추가 + 메타데이터에서 옛 파일 빼기".
- **비유**: 장부에 붙인 영수증. 고쳐 쓰지 않고 정정 쪽지(삭제 파일)를 붙이거나 새 영수증으로 바꿔 끼운다.
- **스토리지 요구**: in-place write 없음 · seekable read · delete. rename·LIST 불필요 → 오브젝트 스토리지에 적합.
- **함정**: 폴더에 있는 파일 ≠ 테이블. 현재 스냅샷 매니페스트가 가리켜야 테이블. 나머지는 고아 파일(`remove_orphan_files`).

### 파일 포맷
| 포맷 | 저장 | 주 용도 |
|---|---|---|
| Parquet(기본, `write.format.default`) | 열 지향, footer에 스키마·row group 통계 | 분석 데이터 파일 |
| ORC | 열 지향 | Hive 계열 |
| Avro | 행 지향 | manifest·manifest list 자체 |

- **두 단계 가지치기**: manifest의 파일 단위 통계 → Parquet footer의 row group 단위 통계.
- **컬럼 매칭은 field ID**: 파일에 Iceberg field ID를 함께 기록하고 ID로 읽는다. 통계 map(`lower_bounds` 등)의 키도 field ID다.

### 삭제 파일 비교
| | position delete | equality delete | deletion vector(v3) |
|---|---|---|---|
| 가리키는 방법 | (file_path, pos) | 컬럼 값(`equality_ids`) | 데이터 파일 하나 + 비트맵 |
| 쓰기 비용 | 위치를 찾으려고 스캔 필요 | 거의 공짜(값만 적음) | 스캔 필요, 기존 DV와 병합 |
| 읽기 비용 | 낮음 | 높음(모든 행을 대조) | 가장 낮음 |
| 주 사용처 | Spark MOR | Flink upsert/CDC | v3 MOR |
| 스펙 | v2(v3부터 새로 쓰기 금지) | v2·v3 | v3~, Puffin `deletion-vector-v1`, 파일당 최대 1개 |

- **equality 매칭 규칙**: 여러 컬럼이면 AND, 삭제 파일의 NULL은 `IS NULL`로 매칭.

### 적용 범위(sequence number)
| 삭제 종류 | 적용 대상 데이터 파일 |
|---|---|
| equality | data seq **<** delete seq, 같은 파티션(unpartitioned spec이면 전역) |
| position / DV | data seq **≤** delete seq(같은 커밋에서 쓴 파일에도 적용) |

### 스키마 진화가 안전한 이유(field ID)
- 새 컬럼은 항상 `last-column-id + 1`을 받아 ID가 재사용되지 않는다(Java `SchemaUpdate.assignNewColumnId`).
- drop 후 re-add: 옛 파일에는 옛 ID 값만 있으므로 새 ID로 읽으면 NULL → 지운 데이터가 되살아나지 않는다(이름 매칭이면 좀비 데이터).
- rename: ID가 그대로라 옛 파일도 그대로 읽힌다.
- field ID가 없는 파일(migrate·`add_files`)은 `schema.name-mapping.default`로 보정한다.

## 메타데이터 레이어 (I4)

```mermaid
flowchart TB
  C["카탈로그<br/>현재 metadata.json 포인터(CAS로 교체)"] --> M["metadata.json<br/>스키마·spec·속성·스냅샷 목록·refs"]
  M --> L["manifest list (스냅샷당 1개, Avro)<br/>manifest별 파티션 범위·파일 수·seq"]
  L --> MA["manifest (Avro)<br/>파일별 status·파티션 값·field ID 통계"]
  MA --> D["데이터 / 삭제 파일"]
  M -.-> P["Puffin 통계(NDV 스케치)"]
```

### 층별 한 줄 정의
| 층 | 담는 것 | 비유 |
|---|---|---|
| 카탈로그 | 테이블 이름 → 현재 metadata.json 위치 | 안내 데스크 |
| metadata.json | 테이블 전체 상태(스키마·spec·정렬·속성·스냅샷 목록·refs·metadata-log) | 오늘자 안내판 |
| 스냅샷 | metadata.json 안 항목: id·부모·seq·시각·manifest-list·summary.operation | 장부 한 줄 |
| manifest list | 스냅샷의 manifest 목록 + 파티션 lower/upper·파일 수·seq | 서가 배치도 |
| manifest | 파일별 status(0 EXISTING·1 ADDED·2 DELETED)·파티션 값·행 수·통계(field ID 키) | 서가별 책 카드 |
| Puffin | 통계·인덱스 blob(`apache-datasketches-theta-v1`, `deletion-vector-v1`) | 부록 |

### 커밋이 쓰는 파일
- 데이터를 바꾸는 커밋 1번 = 스냅샷 1개 = operation 1개(`append`·`replace`·`overwrite`·`delete`). MERGE도 스냅샷 1개(`overwrite`).
- 매번: metadata.json 1개 + manifest list 1개 + manifest 0~N개(바뀐 부분만, 옛 manifest 재사용). 스키마·속성 변경은 metadata.json만(스냅샷·avro 없음).
- manifest는 "파일 N개당 1개" 규칙이 없다: 커밋에서 추가된 파일을 한 manifest에 담고 `commit.manifest.target-size-bytes`(8MB)를 넘으면 나눈다. spec이 다르거나 data/delete면 따로.
- 자동 병합: `commit.manifest-merge.enabled`(true), `commit.manifest.min-count-to-merge`(100).

### sequence number 상속
- 새로 ADDED된 파일은 manifest에 seq = null → 읽을 때 manifest list의 그 manifest seq를 물려받는다(메모리에서만, 파일은 불변).
- 그 항목이 새 manifest로 옮겨 적힐 때(EXISTING·DELETED) 원래 숫자를 실제로 적는다(안 그러면 새 manifest의 seq를 잘못 물려받음).
- 효과: CAS 실패 후 재시도 때 manifest는 재사용하고 manifest list·metadata.json만 다시 쓴다.

### metadata.json 파일 이름과 동시 커밋
- Java: `<버전>-<uuid>.metadata.json`. 동시에 두 작업이 v5를 보고 둘 다 `00006-…`을 만들 수 있고, 포인터 CAS에 성공한 쪽만 테이블이 된다. 진 쪽은 재시도 때 `00007-…`을 만든다. 실패한 파일은 지워지거나(확실한 실패) 고아로 남는다.
- 정리: `write.metadata.delete-after-commit.enabled`(false) + `write.metadata.previous-versions-max`(100).

### 스키마 변경과 쓰기가 겹칠 때(Java 구현)
| 먼저 커밋 | 나중 커밋 | 결과 |
|---|---|---|
| 컬럼 추가 | INSERT | INSERT 자동 재시도(`SnapshotProducer`, `commit.retry.num-retries` 4) 성공, 그 행의 새 컬럼은 NULL |
| INSERT | 컬럼 추가 | `SchemaUpdate.commit()`은 재시도 없음 → CommitFailedException, 다시 실행 |
| DROP COLUMN | 그 컬럼에 값을 쓴 INSERT | 둘 다 성공, 결과는 "INSERT → DROP" 순서와 같다(문제 아님) |
| 스키마 변경 | 스키마 변경 | 나중 것 실패 → 다시 실행 |

### 가지치기 3단
manifest list 파티션 요약(manifest 단위) → manifest의 파티션 값·min/max(파일 단위) → Parquet footer(row group 단위).

## 실무 연결
- Kafka Connect Iceberg Sink에서 커밋 직전 재시작 → S3에 고아 Parquet이 남는다.
- Kafka Connect 5분 커밋 → 테이블당 하루 288개의 metadata.json·작은 manifest → delete-after-commit 설정 + `rewrite_manifests`.
- Spark Structured Streaming 읽기는 `replace`(컴팩션) 스냅샷을 건너뛰고, `overwrite`·`delete`는 기본 에러(`streaming-skip-*-snapshots`로 무시).
- Snowflake 외부 카탈로그 연동은 특정 metadata.json을 읽으므로 refresh가 필요하다.
- CDC(upsert) 테이블은 equality delete가 쌓여 읽기가 느려진다 → 주기적인 `rewrite_data_files`와 `rewrite_position_delete_files` 필요(I14).

## 내가 헷갈렸던 점
- drop 후 같은 이름으로 re-add해도 옛 값이 안 보이는 이유 → field ID가 새로 할당되기 때문(2026-12-16 질문).
- equality delete 예시 표 읽는 법(`1: id`는 field ID 1번 컬럼, 여러 컬럼은 AND, NULL은 IS NULL) (2026-12-16 질문).

- position delete·DV는 같은 커밋(seq 같음)에도 적용(≤), equality는 <. 같은 커밋에서 넣은 id=3까지 지우면 안 되기 때문(2026-12-16 복습 오답).
- v3에서 기존 position delete가 붙은 파일에 새 삭제 → 기존 삭제까지 합친 DV 1개. DV가 있으면 옛 position delete는 무시하므로 합치지 않으면 지운 행이 되살아남(2026-12-16 복습 오답).
- manifest status DELETED = "이 스냅샷에서 목록에서 빠짐" 기록. 파일은 남아 있고 옛 스냅샷 타임 트래블에서 보인다. 스캔에는 안 쓰지만 expire_snapshots(물리 삭제 후보)·충돌 검사·changelog가 전체 목록 비교 없이 변경분을 알게 해 준다(2026-12-16 I4 오답·질문).
- seq null이 실제 값이 되는 때: 읽을 때(메모리), 그리고 항목이 새 manifest로 옮겨 적힐 때(2026-12-16 질문).
- replace 스냅샷과 스트리밍 읽기(컴팩션이 중복을 만들지 않는 이유) (2026-12-16 질문).
- manifest를 합쳐 새로 쓸 때 예전에 추가된 살아 있는 파일은 EXISTING(0). ADDED는 **이번** 스냅샷에서 추가된 파일만. snapshot_id·seq는 처음 추가된 값을 그대로 이어받음(2026-12-26 복습 오답).
- manifest 병합으로 옮겨 적은 파일을 DELETED로 골랐다(2027-01-03). → DELETED(2)는 파일이 **테이블에서 빠질 때**만. 옛 manifest가 목록에서 빠지는 것과 데이터 파일이 지워지는 것은 다르다.
- equality <의 목적: seq 4 id=7 → seq 6 eq delete(id=7) → seq 7 새 id=7 INSERT면, 옛 행만 지워지고 새 행은 남는다. 값만 보고 지우면 CDC upsert로 다시 들어온 최신 행까지 사라진다(2026-12-17 저녁 복습 오답·변형 모름).
- S3에도 조건부 쓰기(If-None-Match 2024-08, If-Match 2024-11)가 있지만, Iceberg Hadoop 카탈로그는 FileSystem.rename으로 커밋하고 S3에는 rename이 없으므로(S3A는 복사+삭제) 여전히 S3 동시 쓰기에 안전하지 않다(2026-12-17 사용자 지적).

## 관련 노트·출처
- [1장 노트](ch01-introduction.md)
- 책 2장 *The Data Layer* · *The Metadata Layer* · *The Catalog*
- https://iceberg.apache.org/spec/ · https://iceberg.apache.org/puffin-spec/ · https://iceberg.apache.org/docs/latest/evolution/ · https://iceberg.apache.org/docs/latest/configuration/ · https://iceberg.apache.org/docs/latest/maintenance/
