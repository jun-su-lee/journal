# 3장 · 읽기 생명주기와 타임 트래블

> 학습: I6 (2026-12-28 완료) · 자료: [I6 학습자료](../lessons/I06-read-lifecycle-time-travel.md)

## 그림으로 보기

```mermaid
flowchart TD
  C["카탈로그<br/>현재 metadata.json 위치"] --> J["metadata.json<br/>스냅샷 선택: current / snapshot-log / snapshots / refs"]
  J --> L["manifest list (Avro)<br/>① manifest별 파티션 범위 요약으로 manifest 건너뛰기"]
  L --> M["manifest (Avro)<br/>② 파일별 파티션 값·lower/upper_bounds·null 수로 파일 건너뛰기"]
  M --> T["스캔 작업<br/>③ 삭제 파일 짝짓기(seq 규칙) · 128MB 단위로 묶기"]
  T --> F["데이터 파일 (Parquet)<br/>row group 통계 · 행 필터"]
```

## 개념

### 읽는 순서
- **정의**: 위에서 아래로. 카탈로그 → metadata.json → manifest list → manifest → 데이터 파일. 디렉터리 listing은 하지 않는다.
- **비유**: 도서관 배치도의 "현재 판본" 목차 → 서가 목록 → 책 목록 → 책.
- 포맷: metadata.json만 JSON, manifest list와 manifest는 Avro(행 단위로 끝까지 훑고, 스키마가 파일 헤더에 들어 있음), 데이터는 기본 Parquet.

### 가지치기 3층
| 층 | 어디의 정보 | 무엇을 건너뛰나 |
|---|---|---|
| ① | manifest list: manifest마다 파티션 필드 lower/upper·contains_null 요약 | manifest 통째로(열지도 않음) |
| ② | manifest: 파일마다 파티션 값, 컬럼 `lower_bounds`/`upper_bounds`, null 수 | 데이터 파일 |
| ③ | Parquet footer: row group 통계 | row group |

- **inclusive projection**: `days(ts)` 테이블에 `ts > '2026-12-20 15:00'` → `ts_day >= 2026-12-20`. 경계 날짜도 후보로 남긴다(확실히 없는 것만 버림). 15시 이전 행은 파일을 읽을 때 행 필터로 걸러진다.
- 파티션 진화 뒤에도 manifest마다 `partition_spec_id`가 있어서, 그 manifest를 쓴 spec으로 변환한다.

### 삭제 파일 짝짓기 · 작업 묶기
| 삭제 종류 | 적용 조건 |
|---|---|
| position delete / DV | 데이터 seq **≤** 삭제 seq |
| equality delete | 데이터 seq **<** 삭제 seq (같은 커밋의 새 행은 남음) |

- `read.split.target-size` 기본 128 MB 단위로 작업을 묶는다.

### 타임 트래블
| 질의 | 찾는 곳 | 스키마(Spark) |
|---|---|---|
| `TIMESTAMP AS OF` | `snapshot-log` (그 시각 직전에 current였던 스냅샷) | 그 스냅샷의 스키마 |
| `VERSION AS OF <id>` | `snapshots` | 그 스냅샷의 스키마 |
| 태그 | `refs`(tag) | 그 스냅샷의 스키마 |
| 브랜치 | `refs`(branch) | 테이블 현재 스키마 |

- **함정**: 만료된 스냅샷은 읽을 수 없다(오류). 기본 보존 `history.expire.max-snapshot-age-ms` 5일, `min-snapshots-to-keep` 1. 오래 볼 시점은 태그로 보호.
- **함정 2**: 숫자 이름의 태그는 스냅샷 ID로 해석된다 → `eod_` 같은 접두사를 붙인다.
- **실무 연결**: Iceberg Sink는 커밋 주기(기본 5분)마다 스냅샷을 만들어 금방 수천 개가 된다 → 보존 기간과 `expire_snapshots` 주기를 같이 설계.

### 계획은 어디서
| 방식 | 설정 |
|---|---|
| 로컬(드라이버) | `read.data-planning-mode`=`auto`(기본)/`local` |
| 분산(Spark 실행기) | `distributed` |
| 서버(REST 카탈로그) | `scan-planning-mode`=`server` (main 문서 기준) |

## 내가 헷갈렸던 점
- (I6 자료 문제는 8/8로 오답 없음)
- (질문) Avro인 건 manifest list와 manifest. 스키마·spec 전체 이력은 metadata.json(`schemas`/`current-schema-id`, `partition-specs`/`default-spec-id`)에 있고, manifest Avro 헤더에는 그 manifest를 쓸 때의 `schema`·`partition-spec(-id)`가, Parquet에는 컬럼별 field ID가 들어간다.

## 관련 노트·출처
- [3장 쓰기 생애주기·커밋](ch03-writing-commit.md) · [2장 데이터·메타데이터 레이어](ch02-architecture.md)
- 책 3장 Lifecycle of Write and Read Queries
- <https://iceberg.apache.org/spec/#scan-planning> · <https://iceberg.apache.org/spec/#manifests> · <https://iceberg.apache.org/docs/latest/spark-queries/> · <https://iceberg.apache.org/docs/latest/configuration/>
