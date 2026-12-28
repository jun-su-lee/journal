# I7 · 컴팩션 — binpack vs sort, 옵션, 자동화

책: 4장 *Optimizing the Performance of Iceberg Tables* — Compaction(Hands-on with Compaction · Compaction Strategies · Automating Compaction) + 공식 문서 *Maintenance · Spark Procedures(rewrite_data_files) · Flink Maintenance*

🎬 [영상](https://claude.ai/artifact/6GMknNWVFgrYqv3afML9nr) · 🃏 [그림카드](https://claude.ai/artifact/3rN5cViGBtoLeHkTfgcStZ) — claude.ai에서 열려요

**오늘 목표**

1. 작은 파일이 **왜 생기고**, 읽기·메타데이터에 **어떤 비용**을 만드는지 실제 숫자로 설명할 수 있다.
2. `rewrite_data_files`가 **후보 파일 고르기 → 파일 그룹 → 그룹별 재작성 → `replace` 스냅샷 커밋** 순서로 동작한다는 것을 안다.
3. **binpack**과 **sort** 전략의 차이, 그리고 대형 테이블에서 쓰는 운영 옵션(`where`, `partial-progress`, 파일 크기 기준)과 자동화 방법을 고를 수 있다.

> 지난 단원과의 연결: I6에서 읽기는 manifest의 **파일 엔트리 하나하나**를 보고 가지를 치고, 남은 파일마다 스캔 작업을 만들었다. 파일이 10만 개면 그 일도 10만 번이다. 오늘은 그 파일 수를 줄이는 정비 작업이다.

## 큰 그림

```mermaid
flowchart LR
  subgraph Before["컴팩션 전 · snapshot 41"]
    A1["8MB"]:::s
    A2["5MB"]:::s
    A3["12MB"]:::s
    A4["3MB"]:::s
    A5["… 작은 파일 60개"]:::s
    D1["pos-delete 4개"]:::d
  end
  P["① 계획<br/>후보 파일 선택<br/>(크기·삭제 기준)"] --> G["② 파일 그룹<br/>파티션별로 묶고<br/>크기로 쪼갬"]
  G --> R["③ 그룹별 재작성<br/>(병렬, 삭제 적용)"]
  R --> C["④ 커밋<br/>operation = replace"]
  Before --> P
  C --> After
  subgraph After["컴팩션 후 · snapshot 42"]
    B1["~512MB"]:::b
    B2["~512MB"]:::b
  end
  classDef s fill:#fde8c8,stroke:#c77d1a
  classDef d fill:#f6d0d0,stroke:#b03a3a
  classDef b fill:#cfe6f3,stroke:#1F6F99
```

| 단계 | 하는 일 | 결과 |
|---|---|---|
| ① 계획 | 현재 스냅샷의 파일을 스캔해 **다시 쓸 가치가 있는 파일**만 고름 | 후보 파일 목록 |
| ② 그룹 | 후보를 **파티션별로** 묶고, 너무 크면 `max-file-group-size-bytes`(100GB) 단위로 쪼갬 | 파일 그룹들 |
| ③ 재작성 | 그룹마다 Spark 작업 하나 — 읽고(삭제 파일 적용) 새 파일로 씀. 동시에 `max-concurrent-file-group-rewrites`(5)개 | 새 데이터 파일 |
| ④ 커밋 | "옛 파일 N개 삭제 + 새 파일 M개 추가"를 **한 스냅샷**으로 커밋 | `replace` 스냅샷 |

핵심: 컴팩션도 **그냥 커밋 하나**다(I5의 쓰기 생명주기 그대로). 데이터 내용은 그대로고 **파일 배치만** 바뀌므로 스냅샷 `operation`이 `replace`다.

---

## 1. 작은 파일 문제 — 왜 생기고 무엇이 느려지나

**한 줄 정의**: 목표 크기(기본 512MB)보다 훨씬 작은 데이터 파일이 쌓여서, 같은 데이터를 읽는 데 **파일 열기·메타데이터 처리 비용**이 데이터 양보다 커지는 상태.

**비유**: 책 한 권 분량의 내용을 포스트잇 1만 장에 나눠 적은 것. 글자 수는 같아도, 한 장씩 집어 드는 시간 때문에 읽는 게 훨씬 느리다.

**어떻게 생기나**

| 원인 | 예 |
|---|---|
| 짧은 주기 커밋(스트리밍) | Kafka Connect Iceberg Sink가 `iceberg.control.commit.interval-ms`(기본 300000 = 5분)마다 커밋 → 파티션마다 5분치 파일 |
| 병렬 작업 수가 많음 | Spark 태스크 200개 × 파티션 30개에 골고루 흩어 쓰면 최대 6000개 파일 |
| 행 단위 변경(MoR) | UPDATE/DELETE마다 작은 delete 파일이 붙음(I3) |

**실제 숫자 예시** — `orders` 테이블의 `dt=2026-12-27` 파티션 하루치 20GB

| | 5분 커밋 × 태스크 8개 | 컴팩션 후 |
|---|---|---|
| 파일 수 | 288 × 8 = **2304개**(평균 ~9MB) | **40개**(~512MB) |
| manifest 엔트리 | 2304 | 40(+ 옛 엔트리는 다음 manifest 병합 때 정리) |
| 스캔 계획 | 파일 2304개 통계 검사 | 40개 |
| 실행 | 파일 열기·footer 읽기 2304번 | 40번 |

!!! warning "함정"
    작은 파일 비용은 **데이터 크기에 비례하지 않는다**. 1MB 파일 1000개와 1GB 파일 1개는 같은 1GB지만, 오브젝트 스토리지 요청(GET·HEAD) 수, footer 파싱, 스캔 작업 수는 1000배다.

!!! tip "실무 연결"
    `files` 메타데이터 테이블로 파티션별 파일 수·평균 크기를 보면 어느 파티션을 컴팩션할지 정할 수 있다.
    ```sql
    SELECT partition, count(*) AS files, avg(file_size_in_bytes)/1024/1024 AS avg_mb
    FROM prod.shop.orders.files
    GROUP BY partition ORDER BY files DESC LIMIT 10;
    ```

---

## 2. `rewrite_data_files`의 동작 — 커밋 하나짜리 재작성

**한 줄 정의**: 고른 데이터 파일들을 읽어 **같은 행을 더 적고 큰 파일로 다시 쓴 뒤**, "옛 파일 삭제 + 새 파일 추가"를 원자적으로 커밋하는 Spark 프로시저(Java에서는 `SparkActions.get().rewriteDataFiles(table)`).

```sql
-- 기본: binpack, 테이블의 write.target-file-size-bytes(512MB)를 목표로
CALL prod.system.rewrite_data_files('shop.orders');

-- 어제 파티션만
CALL prod.system.rewrite_data_files(
  table => 'shop.orders',
  where => 'dt = "2026-12-27"'
);
```

**커밋 전후 메타데이터** (예시 값)

| | snapshot 41 (append) | snapshot 42 (replace) |
|---|---|---|
| `summary.operation` | `append` | `replace` |
| manifest 엔트리 | `f-001.parquet` … `f-2304.parquet` status=ADDED/EXISTING | 옛 2304개 **DELETED(2)**, 새 40개 **ADDED(1)** |
| 데이터 행 수 | 1억 2천만 | 1억 2천만(같음) |
| 옛 파일 실체 | 스토리지에 있음 | **아직 스토리지에 있음** — snapshot 41이 참조 |

**프로시저 결과 컬럼**: `rewritten_data_files_count`(2304) · `added_data_files_count`(40) · `rewritten_bytes_count` · `failed_data_files_count` · `removed_delete_files_count`

!!! warning "함정"
    컴팩션 직후 스토리지 용량은 **오히려 늘어난다**. 옛 파일은 이전 스냅샷(타임 트래블 대상)이 참조하므로 지워지지 않는다. 실제로 지우는 건 **스냅샷 만료**(`expire_snapshots`) — I9에서 다룬다.

!!! tip "실무 연결"
    Snowflake가 같은 Iceberg 테이블을 외부 카탈로그로 읽는다면, 컴팩션은 Snowflake 입장에서 **새 스냅샷 하나**일 뿐이다. 새로 고침(refresh) 후 파일 수가 줄어든 효과를 그대로 얻는다.

---

## 3. 어떤 파일을 다시 쓰나 — 후보 선택과 파일 그룹

**한 줄 정의**: 모든 파일을 다시 쓰지 않는다. 크기가 목표에서 많이 벗어났거나 삭제가 많이 붙은 파일만 **후보**가 되고, 후보를 묶은 **파일 그룹**이 충분히 "가치 있을" 때만 실제로 다시 쓴다.

```mermaid
flowchart TD
  F["파일 하나"] --> Q1{"크기 < min-file-size-bytes<br/>(목표의 75% = 384MB)?"}
  Q1 -- 예 --> Cand["후보"]
  Q1 -- 아니오 --> Q2{"크기 > max-file-size-bytes<br/>(목표의 180% ≈ 922MB)?"}
  Q2 -- 예 --> Cand
  Q2 -- 아니오 --> Q3{"붙은 삭제 수 ≥ delete-file-threshold<br/>또는 삭제 비율 ≥ delete-ratio-threshold(0.3)?"}
  Q3 -- 예 --> Cand
  Q3 -- 아니오 --> Skip["그대로 둠"]
  Cand --> Grp["파티션별로 묶어 파일 그룹<br/>(그룹당 최대 100GB)"]
  Grp --> Q4{"그룹 파일 수 ≥ min-input-files(5)<br/>또는 그룹 크기가 목표보다 큼<br/>또는 삭제가 많은 파일 포함?"}
  Q4 -- 예 --> RW["다시 씀"]
  Q4 -- 아니오 --> Skip2["이번엔 건너뜀"]
```

**파일 크기 옵션** (기본값은 공식 문서 기준)

| 옵션 | 기본값 | 뜻 |
|---|---|---|
| `target-file-size-bytes` | 536870912(512MB) — 테이블 `write.target-file-size-bytes` 값 | 만들 파일의 목표 크기 |
| `min-file-size-bytes` | 목표의 75% | 이보다 작으면 후보 |
| `max-file-size-bytes` | 목표의 180% | 이보다 크면 후보(**쪼개기** 대상) |
| `min-input-files` | 5 | 그룹 파일 수가 이 이상이면 다시 씀 |
| `rewrite-all` | false | 기준 무시하고 전부 다시 씀 |
| `max-file-group-size-bytes` | 107374182400(100GB) | 그룹 하나의 최대 크기 |
| `max-files-to-rewrite` | null(제한 없음) | 이번 실행에서 다시 쓸 파일 수 상한 |

**실제 예**: 목표 512MB인 파티션에 `[9MB × 300개, 500MB × 2개, 1.2GB × 1개]`

- 9MB 300개 → 384MB 미만 → 후보
- 500MB 2개 → 384~922MB 사이 → 그대로
- 1.2GB 1개 → 922MB 초과 → 후보(쪼개짐)
- 결과: 9MB×300(≈2.7GB) + 1.2GB를 다시 써서 ≈512MB 파일 8개 정도. 500MB 두 개는 안 건드림.

!!! warning "함정"
    binpack도 **큰 파일을 쪼갠다**. "작은 파일을 합치기만 한다"고 기억하면 틀린다 — `max-file-size-bytes`를 넘는 파일도 후보다.

---

## 4. 전략 — binpack vs sort

**한 줄 정의**: binpack은 **정렬 없이 크기만 맞춰** 담는다. sort는 다시 쓰는 김에 **행을 정렬해서** 같은 값끼리 같은 파일에 모은다.

**비유**: 이삿짐 싸기. binpack = 상자 크기만 맞춰 아무거나 꽉꽉 채움(빠름). sort = 주방용품은 주방 상자에, 책은 책 상자에(느리지만 나중에 찾기 쉬움).

```mermaid
flowchart LR
  subgraph In["입력 파일 3개 (customer_id 값)"]
    i1["[7, 2, 9, 4]"]
    i2["[1, 8, 3, 6]"]
    i3["[5, 2, 9, 1]"]
  end
  In -->|binpack| BP["파일 A: [7,2,9,4,1,8]<br/>파일 B: [3,6,5,2,9,1]<br/>min/max 둘 다 1~9"]
  In -->|sort by customer_id| SO["파일 A: [1,1,2,2,3,4]<br/>파일 B: [5,6,7,8,9,9]<br/>A: 1~4 · B: 5~9"]
```

`WHERE customer_id = 8`이면 binpack 결과는 두 파일 모두 min/max 범위(1~9)에 걸려 **둘 다 읽는다**. sort 결과는 파일 B만 읽는다 — I6의 ② 파일 단위 가지치기가 비로소 효과를 낸다.

| | binpack | sort |
|---|---|---|
| `strategy` | `'binpack'`(기본) | `'sort'` |
| 셔플 | 없음 | 있음(전체 정렬) |
| 비용·시간 | 낮음·빠름 | 높음·느림 |
| 컬럼 통계 효과 | 그대로(범위가 넓은 채) | 정렬 컬럼의 min/max가 좁아져 **가지치기가 잘 됨** |
| 정렬 기준 | — | `sort_order` 인자, 없으면 **테이블 정렬 순서**(`ALTER TABLE … WRITE ORDERED BY`) |
| 잘 맞는 상황 | 스트리밍 테이블의 잦은 작은 파일 정리, 최신 파티션 | 특정 컬럼 필터가 많은 조회용 테이블, 콜드 파티션 |
| 전용 옵션 | — | `compression-factor`(1.0), `shuffle-partitions-per-file`(1) |

```sql
CALL prod.system.rewrite_data_files(
  table => 'shop.orders',
  strategy => 'sort',
  sort_order => 'customer_id ASC NULLS LAST, order_ts DESC'
);
```

!!! warning "함정"
    sort 전략에 `sort_order`도 안 주고 테이블에 정렬 순서도 없으면 정렬 기준이 없어 실행이 거부된다. sort를 쓸 거면 둘 중 하나는 있어야 한다. 여러 컬럼을 고르게 가지치기하고 싶을 때 쓰는 `zorder(...)`는 **I8**에서 자세히 본다.

!!! tip "실무 연결"
    CDC 테이블(Debezium → Kafka Connect Sink)은 보통 **최근 파티션은 binpack으로 자주**, 하루 지나 쓰기가 끝난 파티션은 **sort로 한 번** 정리하는 2단 운영이 흔하다. 쓰기가 아직 활발한 파티션을 sort하면 비싸고, 다음 커밋들이 다시 흩뜨린다.

---

## 5. 대형 테이블을 위한 운영 옵션

**한 줄 정의**: 몇 TB짜리 컴팩션을 한 번에 커밋하면 오래 걸리고 실패 시 전부 날아간다. 범위를 좁히고, 나눠 커밋하고, 동시 쓰기와 부딪히지 않게 하는 옵션들.

| 옵션 | 기본값 | 무엇을 해결하나 |
|---|---|---|
| `where` 인자 | 없음 | 범위를 파티션 일부로 좁힘(조건에 **걸칠 수 있는** 파일은 모두 포함) |
| `max-concurrent-file-group-rewrites` | 5 | 동시에 다시 쓰는 그룹 수 — 클러스터 자원에 맞춰 조절 |
| `partial-progress.enabled` | false | 켜면 그룹 몇 개씩 **나눠 커밋** — 중간에 실패해도 앞부분은 남음 |
| `partial-progress.max-commits` | 10 | 나눠 커밋할 최대 횟수 |
| `partial-progress.max-failed-commits` | `max-commits` 값 | 실패 커밋 허용 수 |
| `rewrite-job-order` | none | `bytes-asc`·`bytes-desc`·`files-asc`·`files-desc` — 어떤 그룹부터 처리할지 |
| `use-starting-sequence-number` | true | 새 파일에 **컴팩션 시작 시점** 스냅샷의 sequence number를 씀 |
| `remove-dangling-deletes` | false | 컴팩션 뒤 어떤 살아 있는 파일에도 해당 안 되는 delete 파일 제거(추가 커밋 1번) |
| `output-spec-id` | 현재 spec | 다시 쓰면서 **다른 파티션 spec**으로 재배치(파티션 진화 후 옛 데이터 정리) |

**`use-starting-sequence-number`가 왜 기본 true인가** (I3의 seq 규칙 복습과 연결)

```mermaid
sequenceDiagram
  autonumber
  participant R as 컴팩션(시작 seq=41)
  participant W as Kafka Connect Sink
  participant T as 테이블
  R->>T: snapshot 41 기준으로 파일 읽기 시작
  W->>T: commit seq=42: equality delete (id=7)
  R->>T: commit seq=43: 새 파일 추가 (data seq = 41)
  Note over T: equality delete는 data seq < 42인 파일에 적용<br/>새 파일의 data seq가 41이라 id=7 삭제가 계속 적용됨 ✅
```

새 파일이 seq=43을 받았다면 seq 42의 equality delete가 그 파일에 적용되지 않아 **지운 행이 되살아난다**. 그래서 시작 시점 seq를 물려받는다.

!!! warning "함정"
    컴팩션도 낙관적 동시성으로 커밋한다(I5). 컴팩션이 다시 쓰는 **바로 그 파일**에 동시에 행 단위 삭제가 커밋되면 컴팩션 커밋이 검증에서 실패할 수 있다. `partial-progress`를 켜면 실패 범위가 그룹 단위로 줄어든다.

!!! tip "실무 연결 — delete 파일도 정리 대상"
    MoR 테이블은 데이터 파일 컴팩션이 붙어 있던 delete를 **적용해서** 새 파일을 쓰므로 delete 파일이 사라진다. delete 파일만 작게 많을 때는 `rewrite_position_delete_files`(작은 position delete 합치기 + 더 이상 살아 있지 않은 파일을 가리키는 레코드 버리기)를 따로 돌릴 수 있다.

---

## 6. 컴팩션 자동화

**한 줄 정의**: 컴팩션은 사람이 가끔 돌리는 작업이 아니라 **주기·이벤트에 묶인 정비 작업**이어야 한다. 방식은 크게 네 가지.

| 방식 | 어떻게 | 장점 | 주의 |
|---|---|---|---|
| ① 스케줄 | Airflow 등에서 매시간/매일 `rewrite_data_files` + `where` | 단순, 익숙함 | 필요 없을 때도 돎, 파티션 범위 관리 필요 |
| ② 이벤트·지표 기반 | 커밋 수나 `files` 테이블의 파일 수가 임계치를 넘으면 실행 | 필요할 때만 | 지표 수집·판단 로직을 만들어야 함 |
| ③ 스트리밍 잡 안에서 | Flink `TableMaintenance` API로 `RewriteDataFiles`·`ExpireSnapshots`·`DeleteOrphanFiles`를 같은 Flink 잡에 붙임 | Spark 클러스터 불필요 | 락 설정, 잡 자원 공유 |
| ④ 관리형 서비스 | 카탈로그·벤더가 백그라운드 컴팩션(예: AWS Glue Data Catalog 자동 최적화, 여러 벤더 — Iceberg *Vendors* 페이지) | 운영 부담 최소 | 전략·옵션 선택 폭이 좁을 수 있음 |

```java
// Flink TableMaintenance (보여주기용, 공식 문서 예시 형태)
.add(RewriteDataFiles.builder()
    .targetFileSizeBytes(256 * 1024 * 1024)
    .minFileSizeBytes(32 * 1024 * 1024)
    .partialProgressEnabled(true)
    .partialProgressMaxCommits(5))
```

!!! warning "함정"
    컴팩션 주기를 쓰기 주기보다 너무 짧게 잡으면 매번 **방금 컴팩션한 파일 + 새 작은 파일 몇 개**를 또 다시 쓰게 된다(쓰기 증폭). `min-input-files`·크기 기준이 이걸 막아 주지만, `where`로 "쓰기가 끝난 파티션"만 고르는 편이 확실하다.

!!! tip "실무 연결"
    Owl 스택(MSK → Kafka Connect Iceberg Sink)이라면: Sink는 5분마다 커밋하고, 별도 Spark 잡이 **한 시간 전까지 닫힌 파티션**만 binpack → 하루 지난 파티션은 sort → 이어서 스냅샷 만료(I9) 순서가 기본형이다. 컴팩션과 Sink 커밋이 같은 테이블을 동시에 건드리므로 커밋 재시도(I5)와 `partial-progress`가 같이 중요해진다.

!!! note "책(2024) → 현재(1.12)"
    - 책은 Spark 중심(그리고 Dremio `OPTIMIZE`)으로 설명한다. 이후 **Flink `TableMaintenance` API**(스트리밍 잡 안에서 정비)가 추가됐다.
    - `remove-dangling-deletes`, `max-files-to-rewrite`, `cache-delete-files` 같은 옵션이 늘었다.
    - main 브랜치 문서에는 `sort_order => 'hilbert(c1,c2)'`(Hilbert 곡선 정렬)가 보인다 — 쓰는 버전의 문서에 있는지 확인하고 쓴다.
    - v3 테이블에서는 position delete 대신 **deletion vector(DV)** 를 쓰므로 delete 파일 정리 양상이 달라진다(I23에서 다룸).

---

## 한눈에 요약

1. 작은 파일은 파일 열기·manifest 엔트리·스캔 작업 수를 늘린다 — 비용은 데이터 크기가 아니라 **파일 수**에 비례한다.
2. `rewrite_data_files` = 후보 선택 → 파티션별 파일 그룹 → 그룹별 병렬 재작성 → **`replace` 스냅샷 한 번**. 옛 파일은 만료 전까지 남는다.
3. 후보 = 목표의 75% 미만 또는 180% 초과, 또는 삭제가 많은 파일. 그룹은 파일 5개 이상 등일 때 다시 쓴다.
4. binpack은 크기만 맞춤(빠름), sort는 정렬까지(느림, min/max가 좁아져 가지치기 효과).
5. 대형 테이블은 `where`·`partial-progress`·동시 그룹 수로 나눠서, 자동화는 스케줄·지표·Flink 정비·관리형 중에서.

## 출처

- 책: 『Apache Iceberg: The Definitive Guide』 4장 *Optimizing the Performance of Iceberg Tables* — Compaction(Hands-on with Compaction, Compaction Strategies, Automating Compaction)
- Maintenance(Compact data files · Rewrite manifests): <https://iceberg.apache.org/docs/latest/maintenance/>
- Spark Procedures(`rewrite_data_files` 인자·옵션·출력, `rewrite_position_delete_files`): <https://iceberg.apache.org/docs/latest/spark-procedures/>
- Flink Maintenance(`TableMaintenance`, `RewriteDataFiles`): <https://iceberg.apache.org/docs/latest/flink-maintenance/>
- Configuration(`write.target-file-size-bytes`): <https://iceberg.apache.org/docs/latest/configuration/> · Kafka Connect(`iceberg.control.commit.interval-ms`): <https://iceberg.apache.org/docs/latest/kafka-connect/>
- Vendors(관리형 컴팩션 예): <https://iceberg.apache.org/vendors/>
- 기준 버전: 최신 릴리스 1.12.0, 문서는 apache/iceberg main 브랜치(2026-12-28).

---

문제는 대화에서 풀어요.
