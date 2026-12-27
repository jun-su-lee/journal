# I6 · 읽기 생명주기 — SELECT 스캔 계획과 타임 트래블

책: 3장 *Lifecycle of Write and Read Queries* — Reading Queries in Apache Iceberg(The SELECT Query · The Time-Travel Query) + 공식 문서 *Performance(Scan planning)* · 스펙 *Scan Planning · Point in Time Reads*

🎬 [영상](https://claude.ai/artifact/3ZyHYdwzDxUTzkg9jaArNH) · 🃏 [그림카드](https://claude.ai/artifact/PL5GNoKuKKSu9qiUwcLTCv) — claude.ai에서 열려요


**오늘 목표**

1. SELECT 한 번이 **카탈로그 → metadata.json → manifest list → manifest → 데이터 파일** 순서로 내려가며 무엇을 읽고 무엇을 건너뛰는지 말할 수 있다.
2. 가지치기가 **세 층**(manifest list의 파티션 범위 → manifest 안 파일별 파티션 값·컬럼 통계 → 파일 안 row group)에서 일어난다는 것을 실제 값 예시로 설명할 수 있다.
3. `TIMESTAMP AS OF`·`VERSION AS OF`가 **어떤 메타데이터로** 스냅샷을 고르는지, 그리고 스키마는 어느 것을 쓰는지 안다.

> 지난 단원과의 연결: I5는 파일을 **아래에서 위로** 쌓고 포인터를 CAS로 바꾸는 과정이었다. 오늘은 그 반대 방향 — 포인터에서 시작해 **위에서 아래로** 트리를 타고 내려가며 필요 없는 가지를 잘라 내는 과정이다.

## 큰 그림

```mermaid
sequenceDiagram
  autonumber
  participant Q as 쿼리 엔진(드라이버)
  participant C as 카탈로그
  participant S as 오브젝트 스토리지
  participant X as 실행기(익스큐터)
  Q->>C: prod.shop.orders 현재 metadata.json 위치?
  C-->>Q: …/00007-e5f.metadata.json
  Q->>S: metadata.json 읽기 → current-snapshot-id, 스키마, 파티션 spec
  Q->>S: 그 스냅샷의 manifest list 읽기
  Note over Q: ① manifest 단위 가지치기<br/>(파티션 범위 요약)
  Q->>S: 살아남은 manifest만 읽기
  Note over Q: ② 파일 단위 가지치기<br/>(파티션 값 + 컬럼 min/max·null 수)
  Q->>X: 파일 스캔 작업(+적용할 삭제 파일) 분배
  X->>S: Parquet 열기
  Note over X: ③ row group·페이지 가지치기<br/>+ 삭제 파일 적용
  X-->>Q: 결과 행
```

| 층 | 무엇을 읽나 | 무엇으로 건너뛰나 | 건너뛰는 단위 |
|---|---|---|---|
| 0 | 카탈로그 → metadata.json | (가지치기 없음) 어떤 스냅샷을 읽을지 결정 | — |
| ① | manifest list (Avro 1개) | manifest마다 저장된 **파티션 필드 범위 요약**(`partitions`: lower/upper·contains_null) | manifest 통째로 |
| ② | 살아남은 manifest들 | 파일마다 **파티션 값** + **컬럼 통계**(`lower_bounds`·`upper_bounds`·`null_value_counts`·`value_counts`) | 데이터 파일 통째로 |
| ③ | 살아남은 데이터 파일 | Parquet footer의 row group 통계(엔진·리더가 처리) | row group·페이지 |

핵심: **①②는 파일을 열기 전에, 메타데이터만 보고** 끝난다. 그래서 디렉터리를 나열(listing)하지 않고도 수백만 파일 테이블의 계획을 노드 하나에서 짤 수 있다.

---

## 1. 출발점 — 어떤 스냅샷을 읽을까

**한 줄 정의**: 카탈로그가 가리키는 metadata.json을 읽고, 특별한 지정이 없으면 `current-snapshot-id`의 스냅샷 하나를 고른다. 그 스냅샷의 `manifest-list` 경로가 다음 출발점이다.

**비유**: 도서관 안내 데스크(카탈로그)에서 "오늘자 서가 배치도(metadata.json)"를 받고, 배치도 맨 위에 적힌 "현재 판본(current snapshot)"의 목차(manifest list)를 펼친다.

```json
// 00007-e5f.metadata.json (일부, 예시)
{
  "current-snapshot-id": 7007,
  "current-schema-id": 1,
  "default-spec-id": 0,
  "snapshots": [
    {"snapshot-id": 7005, "timestamp-ms": 1766880000000, "manifest-list": "…/snap-7005.avro", "schema-id": 0},
    {"snapshot-id": 7007, "timestamp-ms": 1766966400000, "manifest-list": "…/snap-7007.avro", "schema-id": 1}
  ]
}
```

| 읽기 종류 | 고르는 스냅샷 |
|---|---|
| 그냥 `SELECT` | `current-snapshot-id`(= `main` 브랜치의 head) |
| `VERSION AS OF 7005` | 스냅샷 ID 7005 |
| `VERSION AS OF 'audit'` | 브랜치·태그 `audit`가 가리키는 스냅샷(`refs`) |
| `TIMESTAMP AS OF '…'` | 그 시각 **직전에 current였던** 스냅샷(`snapshot-log`) → 5절 |

!!! warning "함정"
    엔진은 쿼리 시작 시점에 고른 **한 스냅샷만** 끝까지 읽는다. 읽는 도중 다른 작업이 새 스냅샷을 커밋해도 이 쿼리 결과는 바뀌지 않는다(스냅샷 격리). "읽다가 새 파일이 섞여 들어오는" Hive식 문제가 없다.

---

## 2. ① manifest list로 manifest 건너뛰기

**한 줄 정의**: manifest list에는 manifest마다 **각 파티션 필드의 최솟값·최댓값·null 포함 여부**가 요약돼 있다. 쿼리 조건이 그 범위와 겹치지 않는 manifest는 열지도 않는다.

**비유**: 책장마다 붙은 "이 칸: 2026-12-01 ~ 12-10" 라벨. 12-20 책을 찾는데 그 칸 라벨이 12-10까지면 칸을 열 필요가 없다.

테이블: `orders`, `PARTITIONED BY (days(ts))` → 파티션 필드 `ts_day`.

```text
snap-7007.avro (manifest list)
┌──────────┬──────────────┬─────────────────────────────────────────┬────────────┐
│ manifest │ added/exist. │ partitions[ts_day] (lower ~ upper, null) │ 쿼리 판정   │
├──────────┼──────────────┼─────────────────────────────────────────┼────────────┤
│ m-101    │ 0 / 40 files │ 2026-11-01 ~ 2026-11-30, null 없음       │ ✂ 건너뜀    │
│ m-102    │ 0 / 35 files │ 2026-12-01 ~ 2026-12-15, null 없음       │ ✂ 건너뜀    │
│ m-103    │ 12 / 0 files │ 2026-12-16 ~ 2026-12-27, null 없음       │ ✅ 읽음     │
└──────────┴──────────────┴─────────────────────────────────────────┴────────────┘
쿼리: SELECT … FROM orders WHERE ts >= TIMESTAMP '2026-12-20 00:00'
```

```mermaid
flowchart LR
  L["manifest list<br/>snap-7007"] --> A["m-101<br/>11-01~11-30"]:::cut
  L --> B["m-102<br/>12-01~12-15"]:::cut
  L --> C["m-103<br/>12-16~12-27"]:::keep
  classDef cut fill:#eee,stroke:#999,color:#888,stroke-dasharray:4 3
  classDef keep fill:#EAF4FA,stroke:#1F6F99,stroke-width:2px
```

| manifest list 항목 필드(스펙) | 쓰임 |
|---|---|
| `manifest_path` | manifest 파일 위치 |
| `partition_spec_id` | 이 manifest를 쓴 파티션 spec — 조건 변환에 이 spec을 쓴다 |
| `content` | 0 = 데이터 manifest, 1 = 삭제 manifest |
| `added_files_count` / `existing_files_count` / `deleted_files_count` | 파일 수(살아 있는 파일이 0인 manifest는 건너뜀, 만료 작업도 빨라짐) |
| `partitions` (`field_summary` 목록) | 파티션 필드별 `contains_null`, `contains_nan`, `lower_bound`, `upper_bound` |

!!! tip "실무 연결"
    Kafka Connect Iceberg Sink는 커밋마다 작은 manifest를 하나씩 더한다. 커밋이 쌓이면 manifest list에 **범위가 넓고 겹치는** manifest가 수천 개 생겨 ① 단계의 거르는 힘이 떨어진다. 그래서 주기적인 `rewrite_manifests`(I10·I14)로 manifest를 파티션 순서대로 다시 묶는 것이 읽기 성능에 바로 효과가 있다.

---

## 3. ② manifest 안에서 데이터 파일 건너뛰기

**한 줄 정의**: 살아남은 manifest를 열면 파일마다 **파티션 값 튜플**과 **컬럼별 통계**가 있다. 먼저 파티션 값으로, 그다음 컬럼 min/max·null 수로 "이 파일에는 맞는 행이 있을 수 없다"를 판정해 버린다.

**비유**: 칸을 연 뒤, 책마다 꽂힌 쪽지("이 책: 고객번호 100~180, 금액 5~900")를 보고 펼치지 않을 책을 고른다.

```text
m-103.avro (데이터 manifest, 살아 있는 항목만)
┌──────────────┬────────────┬──────────────────────────┬──────────────────────┬───────────┐
│ file         │ ts_day     │ customer_id lower~upper  │ amount null 수 / 행 수 │ 판정       │
├──────────────┼────────────┼──────────────────────────┼──────────────────────┼───────────┤
│ f-a.parquet  │ 2026-12-18 │ 100 ~ 180                │ 0 / 50,000           │ ✂ 파티션    │
│ f-b.parquet  │ 2026-12-21 │ 100 ~ 180                │ 0 / 48,000           │ ✂ 통계      │
│ f-c.parquet  │ 2026-12-21 │ 300 ~ 420                │ 0 / 51,000           │ ✅ 읽음     │
│ f-d.parquet  │ 2026-12-26 │ 350 ~ 360                │ 0 / 20,000           │ ✅ 읽음     │
└──────────────┴────────────┴──────────────────────────┴──────────────────────┴───────────┘
쿼리: WHERE ts >= TIMESTAMP '2026-12-20 00:00' AND customer_id = 355
```

순서대로 보면:

1. **파티션 조건 변환** — 사용자는 `ts` 조건만 썼다. 엔진이 파티션 spec(`ts_day = day(ts)`)을 보고 `ts >= 12-20 00:00` → `ts_day >= 2026-12-20`으로 바꾼다. f-a(12-18) 탈락.
2. **컬럼 통계** — `customer_id = 355`. f-b의 범위 100~180에 355가 없다 → 탈락. f-c(300~420), f-d(350~360)는 "있을 수도" → 남김.
3. 결과: 4개 중 **2개만** 실행기로 보낸다.

**조건 변환은 "포함 쪽(inclusive)"으로 한다**: 행이 쿼리 조건을 만족하면, 그 행의 파티션은 반드시 변환된 조건을 만족해야 한다. 그래서 `ts > 2026-12-20 15:00`은 `ts_day >= 2026-12-20`이 되어 **12-20 하루치 파일 전체**가 후보가 된다(15시 이전 행도 섞여 있으니 실제 필터는 실행기가 다시 한다). 파티션 가지치기는 "확실히 없는 것만 버리는" 보수적인 거름망이다.

| 통계 필드(스펙, v1~v3) | 뜻 | 가지치기 예 |
|---|---|---|
| `value_counts` | 컬럼별 값 개수(null 포함) | — |
| `null_value_counts` | 컬럼별 null 개수 | `WHERE c IS NULL` 인데 0이면 버림, `IS NOT NULL`인데 행 수와 같으면 버림 |
| `nan_value_counts` | float/double NaN 수 | NaN 조건 판정 |
| `lower_bounds` / `upper_bounds` | 컬럼별 최솟값·최댓값(바이너리 직렬화) | `=`, `<`, `>`, `IN`, `BETWEEN` 판정 |

통계를 얼마나 모을지는 쓰기 때의 테이블 속성이 정한다(자세히는 I10):

| 속성 | 기본값 | 뜻 |
|---|---|---|
| `write.metadata.metrics.default` | `truncate(16)` | 모든 컬럼: 개수 + min/max(문자열은 앞 16자까지) |
| `write.metadata.metrics.column.<col>` | (없음) | 컬럼별로 `none`·`counts`·`truncate(n)`·`full` 지정 |
| `write.metadata.metrics.max-inferred-column-defaults` | `100` | 통계를 모으는 컬럼 수 상한(스키마 앞쪽부터) |

!!! warning "함정"
    min/max 통계는 **데이터가 그 컬럼 기준으로 모여 있을 때만** 힘을 쓴다. customer_id가 파일마다 1~1,000,000으로 고르게 퍼져 있으면 모든 파일의 범위가 겹쳐 아무것도 못 버린다. 정렬(sort order)·Z-order로 데이터를 모아 두는 이유가 이것이다(I7·I8).

!!! note "책(2024) → 현재"
    책은 통계를 `lower_bounds`·`upper_bounds` 맵(필드 ID → 값)으로 설명한다. 이것은 v1~v3 그대로다. apache/iceberg main 브랜치의 스펙에는 **v4(개발 중)**용으로 필드별 통계를 구조체로 담는 `content_stats`가 추가되고 있다. 1.12.0 기준 실제 테이블(v2·v3)은 여전히 맵 방식이다.

---

## 4. ③ 파일 열기 · 삭제 파일 적용 · 작업 묶기

**한 줄 정의**: 계획 단계가 고른 파일마다, 적용해야 할 삭제 파일을 짝지어 **스캔 작업(FileScanTask)**을 만들고, 크기에 맞게 묶어 실행기에 나눠 준다. 실행기는 Parquet을 열어 row group 통계로 한 번 더 거르고, 삭제를 적용한 뒤 행을 돌려준다.

**비유**: 고른 책마다 "이 책의 23쪽·41쪽은 찢어 버린 것으로 볼 것"이라는 정오표를 끼워서 사서(실행기)들에게 비슷한 분량으로 나눠 준다.

```mermaid
flowchart TB
  subgraph Plan["드라이버: 계획"]
    F1["f-c.parquet<br/>seq 12"] --- D1["pos-del-9.parquet<br/>(f-c 3·7행) seq 14"]
    F2["f-d.parquet<br/>seq 15"] --- D2["eq-del-2.parquet<br/>(customer_id=355) seq 13"]
  end
  Plan --> T1["작업 1: f-c + pos-del-9 적용"]
  Plan --> T2["작업 2: f-d (eq-del-2는 적용 안 함)"]
```

삭제 파일 짝짓기는 I3에서 본 **sequence number 규칙** 그대로다:

| 삭제 종류 | 데이터 파일에 적용되는 조건 | 위 예시 |
|---|---|---|
| position delete / DV | 같은 파일 경로 + 데이터 seq **≤** 삭제 seq + 같은 파티션 | f-c(12) ≤ 14 → 적용 |
| equality delete | 데이터 seq **<** 삭제 seq + 같은 파티션(또는 삭제 파일이 비파티션 spec이면 전역) | f-d(15) < 13 아님 → 적용 안 함 |

삭제 파일도 manifest(삭제 manifest, `content = 1`)로 관리되고 **같은 통계 가지치기**를 받는다. 삭제할 행이 쿼리 범위와 겹치지 않는 삭제 파일은 아예 무시된다.

작업 묶기(split) 관련 속성:

| 속성 | 기본값 | 뜻 |
|---|---|---|
| `read.split.target-size` | 134217728 (128 MB) | 작업 하나의 목표 크기 — 큰 파일은 쪼개고 작은 파일은 묶음 |
| `read.split.open-file-cost` | 4194304 (4 MB) | 파일 하나 여는 비용을 최소 이 크기로 셈(작은 파일 수천 개가 한 작업에 몰리지 않게) |
| `read.split.planning-lookback` | 10 | 묶을 때 살펴보는 bin 수 |
| `read.split.adaptive-size.enabled` | true | 명시 크기가 없으면 스캔 크기·병렬도에 맞춰 split 크기 자동 조정 |

```python
# 보여주기용: 이 읽기만 split 크기를 256MB로 (Spark DataFrame 읽기 옵션)
spark.read.option("split-size", "268435456").table("prod.shop.orders")
```

!!! tip "실무 연결"
    CDC 테이블(Debezium → Iceberg Sink)을 Snowflake·Spark로 읽을 때 느린 주된 원인은 ② 단계에서 살아남은 **작은 파일 + 쌓인 equality delete**다. 읽기마다 equality delete를 해당 파일들과 조인해야 하므로, 컴팩션(I7)으로 삭제를 데이터에 녹여 주면 읽기 비용이 크게 준다.

---

## 5. 타임 트래블 — 과거 스냅샷을 같은 방식으로 읽기

**한 줄 정의**: 출발 스냅샷만 과거의 것으로 바꾸고, 그 아래는 1~4절과 **똑같이** 읽는다. 옛 스냅샷의 manifest list·manifest·데이터 파일이 아직 지워지지 않았기 때문에 가능하다.

**비유**: 배치도 맨 위 "현재 판본" 대신 "12월 20일 판본"의 목차를 펼치는 것. 그 판본이 가리키던 책이 서가에 그대로 있으니 그대로 읽힌다.

```sql
-- 시각 기준
SELECT * FROM prod.shop.orders TIMESTAMP AS OF '2026-12-20 09:00:00';
-- 스냅샷 ID 기준
SELECT * FROM prod.shop.orders VERSION AS OF 7005;
-- 브랜치·태그 기준
SELECT * FROM prod.shop.orders VERSION AS OF 'eod_2026_12_20';
SELECT * FROM prod.shop.orders.`tag_eod_2026_12_20`;
```

**`TIMESTAMP AS OF`는 무엇으로 고르나** — metadata.json의 `snapshot-log`(언제 어떤 스냅샷이 current가 되었는지의 기록)에서 **그 시각 직전에 current였던 스냅샷**을 찾는다.

```text
snapshot-log (예시)
 timestamp-ms(KST)      snapshot-id
 2026-12-19 22:00   →   7003
 2026-12-20 08:30   →   7005    ← '2026-12-20 09:00' 질의는 이것
 2026-12-20 11:10   →   7006
 2026-12-27 06:00   →   7007    (현재)
```

```mermaid
flowchart LR
  TS["TIMESTAMP AS OF<br/>12-20 09:00"] -->|snapshot-log 검색| S5["스냅샷 7005"]
  V["VERSION AS OF 7005"] -->|snapshots에서 ID로| S5
  R["VERSION AS OF 'eod_…'"] -->|refs에서 이름으로| S5
  S5 --> ML["snap-7005.avro<br/>(manifest list)"] --> REST["이후는 1~4절과 같음"]
```

| 질의 형태 | 찾는 곳 | 결과 스키마(Spark) |
|---|---|---|
| `TIMESTAMP AS OF` | `snapshot-log` | 그 **스냅샷의** 스키마 |
| `VERSION AS OF <id>` | `snapshots` | 그 **스냅샷의** 스키마 |
| `VERSION AS OF '<tag>'` / `` `tag_x` `` | `refs`(type=tag) | 그 **스냅샷의** 스키마 |
| `VERSION AS OF '<branch>'` / `` `branch_x` `` | `refs`(type=branch) | 테이블의 **현재** 스키마(옛 행에 없던 컬럼은 NULL) |

!!! warning "함정"
    타임 트래블은 **옛 스냅샷이 남아 있을 때만** 된다. `expire_snapshots`로 만료된 스냅샷(그리고 그것만 쓰던 파일)은 지워지므로, 보존 기간 밖 시각을 지정하면 오류가 난다. 기본 보존: `history.expire.max-snapshot-age-ms` = 5일(432000000), `history.expire.min-snapshots-to-keep` = 1. 오래 보존할 시점은 **태그**를 붙여 두면 만료에서 보호된다(I18).

!!! warning "함정 2"
    태그·브랜치 이름이 숫자 스냅샷 ID와 같으면 `VERSION AS OF '1'`은 **스냅샷 ID 1**로 해석된다. 이름에는 `eod_`처럼 접두사를 붙인다.

!!! tip "실무 연결"
    CDC 파이프라인 장애 조사 때 "어제 06시 배치 직후 상태"를 `TIMESTAMP AS OF`로 바로 비교할 수 있다. 다만 Iceberg Sink는 커밋 주기(`iceberg.control.commit.interval-ms`, 기본 5분)마다 스냅샷을 만들므로 5일 보존이면 스냅샷이 수천 개 — 보존 기간과 `expire_snapshots` 주기를 같이 설계해야 한다(I14·I24).

---

## 6. 계획은 어디서 하나 — 로컬 · 분산 · 서버

**한 줄 정의**: 기본은 드라이버(클라이언트) 한 곳이 metadata → manifest list → manifest를 직접 읽어 계획한다. manifest가 아주 많으면 엔진이 계획 자체를 분산하거나, REST 카탈로그 서버에 계획을 맡길 수 있다.

| 방식 | 누가 manifest를 읽나 | 설정 |
|---|---|---|
| 로컬 계획(기본) | 드라이버 한 곳(스레드 풀로 manifest 병렬 읽기) | `read.data-planning-mode` / `read.delete-planning-mode` = `auto`(기본), `local`, `distributed` |
| 분산 계획(Spark) | 실행기들이 manifest를 나눠 읽음 | 위 속성 또는 `spark.sql.iceberg.data-planning-mode` |
| 서버 쪽 계획(REST) | 카탈로그 서버가 계획해 스캔 작업을 돌려줌 | 카탈로그 속성 `scan-planning-mode` = `client`(기본) / `server` |

!!! note "책(2024) → 현재"
    책은 "메타데이터 덕분에 계획이 단일 노드에 들어간다"까지를 다룬다. 이후 버전에서 Spark 분산 계획 모드와 REST 스펙의 **서버 쪽 스캔 계획**(plan 제출 → 결과 또는 plan ID 폴링 → 배치로 작업 받기)이 추가됐다. 서버 쪽 계획 설정 이름은 main 브랜치 문서 기준이며, 쓰는 버전의 문서로 확인한다.

---

## 한눈에 요약

1. 읽기 = 카탈로그 → metadata.json(스냅샷 선택) → manifest list → manifest → 데이터 파일, **위에서 아래로**.
2. 가지치기 3층: manifest list의 **파티션 범위 요약** → manifest의 **파일별 파티션 값·컬럼 min/max·null 수** → 파일 안 row group.
3. 파티션 조건은 사용자의 소스 컬럼 조건을 **포함 쪽(inclusive)으로 변환**해 만든다 — 확실히 없는 것만 버린다.
4. 남은 파일마다 seq 규칙(position ≤, equality <)으로 삭제 파일을 짝지어 스캔 작업을 만들고 128MB 단위로 묶는다.
5. 타임 트래블 = 출발 스냅샷만 바꾸기. 시각은 `snapshot-log`, ID는 `snapshots`, 이름은 `refs`. 만료된 스냅샷은 못 읽는다.

## 출처

- 책: 『Apache Iceberg: The Definitive Guide』 3장 *Lifecycle of Write and Read Queries* — Reading Queries in Apache Iceberg(The SELECT Query, The Time-Travel Query)
- Performance(Scan planning · Metadata filtering · Data filtering): <https://iceberg.apache.org/docs/latest/performance/>
- Table Spec — Scan Planning · Manifest Lists(`field_summary`) · Manifests(metrics) · Table Metadata(`snapshot-log`, `refs`) · Point in Time Reads: <https://iceberg.apache.org/spec/>
- Spark Queries(Time travel, Schema selection in time travel queries): <https://iceberg.apache.org/docs/latest/spark-queries/>
- Configuration(`read.split.*`, `read.*-planning-mode`, `write.metadata.metrics.*`, `history.expire.*`): <https://iceberg.apache.org/docs/latest/configuration/>
- Spark Configuration(`data-planning-mode`, 읽기 옵션): <https://iceberg.apache.org/docs/latest/spark-configuration/> · REST 서버 쪽 스캔 계획: <https://iceberg.apache.org/docs/latest/rest-protocol/>
- 기준 버전: 최신 릴리스 1.12.0, 문서는 apache/iceberg main 브랜치(2026-12-27). `content_stats`는 v4(개발 중) 내용이다.

---

문제는 대화에서 풀어요.
