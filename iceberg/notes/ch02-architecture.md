# 2장 · Iceberg 아키텍처: 데이터 레이어 → 메타데이터 레이어

> 학습: I3 (2026-12-16 완료) · 자료: [I3 학습자료](../lessons/I03-data-layer-delete-files.md)
> I4(메타데이터 레이어)를 마치면 이 노트에 이어서 정리한다.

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

## 실무 연결
- Kafka Connect Iceberg Sink에서 커밋 직전 재시작 → S3에 고아 Parquet이 남는다.
- CDC(upsert) 테이블은 equality delete가 쌓여 읽기가 느려진다 → 주기적인 `rewrite_data_files`와 `rewrite_position_delete_files` 필요(I14).

## 내가 헷갈렸던 점
- drop 후 같은 이름으로 re-add해도 옛 값이 안 보이는 이유 → field ID가 새로 할당되기 때문(2026-12-16 질문).
- equality delete 예시 표 읽는 법(`1: id`는 field ID 1번 컬럼, 여러 컬럼은 AND, NULL은 IS NULL) (2026-12-16 질문).

## 관련 노트·출처
- [1장 노트](ch01-introduction.md)
- 책 2장 *The Data Layer*
- https://iceberg.apache.org/spec/ · https://iceberg.apache.org/puffin-spec/ · https://iceberg.apache.org/docs/latest/evolution/
