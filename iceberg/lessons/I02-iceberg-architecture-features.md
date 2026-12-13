# I2 · Iceberg는 왜, 어떻게 — 3계층 아키텍처와 핵심 기능

책: 1장 *Introduction to Apache Iceberg* — What Is Apache Iceberg? · How Apache Iceberg Came to Be · The Apache Iceberg Architecture · Apache Iceberg Features(ACID 트랜잭션 · 파티션 진화 · 숨은 파티셔닝 · 행 수준 연산 · 타임 트래블 · 버전 롤백 · 스키마 진화)

**오늘 목표**

1. Iceberg가 Hive 한계를 **"테이블 = 디렉터리"에서 "테이블 = 파일 목록(canonical list of files)"으로** 바꿔서 푼다는 핵심 아이디어를 말할 수 있다.
2. **카탈로그 → 메타데이터 → 데이터** 3계층과, 그 안의 파일 4종(metadata.json · manifest list · manifest · data file)의 순서를 그림으로 그릴 수 있다.
3. 핵심 기능 7가지가 각각 **어떤 구조 덕분에** 가능한지 연결한다(예: 타임 트래블 ← 스냅샷이 남아 있어서).

> 지난 단원과의 연결: I1에서 Hive의 한계 ①~⑦은 전부 "디렉터리로 테이블을 정의"해서 생겼다. 오늘은 Iceberg가 그 정의 자체를 어떻게 바꿨는지, 그리고 그 하나의 변화에서 기능들이 어떻게 줄줄이 나오는지 본다.

## 큰 그림

```mermaid
flowchart TB
  Q["엔진 (Spark · Flink · Trino · Snowflake)"] -->|"1. db.orders 어디 있어?"| C
  subgraph CL["카탈로그 레이어"]
    C["카탈로그<br/>db.orders → 현재 metadata.json 위치"]
  end
  subgraph ML["메타데이터 레이어 (오브젝트 스토리지의 파일들)"]
    M["metadata.json<br/>스키마 · 파티션 spec · 스냅샷 목록<br/>current-snapshot-id"]
    S["manifest list (스냅샷당 1개)<br/>매니페스트 목록 + 파티션 범위 요약"]
    MF1["manifest A<br/>데이터 파일 목록 + 파일별 통계"]
    MF2["manifest B"]
  end
  subgraph DL["데이터 레이어"]
    D1["data file (Parquet)"]
    D2["data file"]
    D3["delete file"]
  end
  C -->|"2."| M
  M -->|"3. 현재 스냅샷"| S
  S -->|"4."| MF1
  S --> MF2
  MF1 -->|"5. 필요한 파일만"| D1
  MF1 --> D2
  MF2 --> D3
```

| 구조 | Hive 테이블 포맷 | Iceberg 테이블 포맷 |
|---|---|---|
| 테이블이란 | 디렉터리(와 그 아래 파일 전부) | **메타데이터에 적힌 파일 목록** |
| 파일 찾기 | 디렉터리 LIST | 매니페스트 읽기(LIST 없음) |
| 원자적 변경 단위 | 파티션 하나(Metastore 포인터) | **테이블 전체**(metadata.json 포인터 하나) |
| 과거 상태 | 남지 않음(덮어씀) | **스냅샷**으로 남음 |
| 파티션 | 사용자가 만든 별도 컬럼 | 컬럼 값의 **변환(transform)**, 사용자에게 숨김 |
| 컬럼 식별 | 이름(또는 위치) | **고유 field ID** |

---

## 1. Iceberg의 탄생 — "테이블을 파일 목록으로 다시 정의하자"

**한 줄 정의**: Iceberg는 Netflix가 Hive 테이블의 정합성·성능 문제를 풀려고 만든 **오픈 테이블 포맷**이다.

**비유**: Hive는 "이 서랍(디렉터리)에 든 서류가 전부 계약서"라고 정한 사무실이다. 서랍을 열어 봐야 뭐가 있는지 알고, 누가 서류를 넣는 중이면 반쯤 넣은 상태가 보인다. Iceberg는 **목록표(장부)**를 따로 두고 "장부에 적힌 서류만 계약서"라고 정한다. 서류가 어느 서랍에 있든 상관없고, 장부를 한 번에 바꿔 끼우면 변경이 한 번에 반영된다.

| 연도 | 사건 |
|---|---|
| 2017 | Netflix의 Ryan Blue · Dan Weeks가 개발 시작 |
| 2018 | 오픈소스로 공개, Apache Software Foundation 인큐베이터 기부 |
| 2020 | Apache **최상위 프로젝트(TLP)**로 졸업 |
| 이후 | Apple · LinkedIn · AWS · Snowflake · Dremio 등 여러 회사가 기여 → 엔진 중립 표준 |

**설계 목표**(책이 정리한 Iceberg의 목표를 내 말로):

| 목표 | 뜻 | 풀어낸 Hive 한계(I1) |
|---|---|---|
| 일관성(Consistency) | 여러 파티션 변경도 한 번에 보이거나 아예 안 보임 | ② 다중 파티션 원자성 |
| 성능(Performance) | LIST 없이 메타데이터로 계획, 파일 통계로 건너뛰기 | ④ LIST 비용, ⑥ 낡은 통계 |
| 쉬운 사용(Easy to use) | 사용자가 물리 파티션 구조를 몰라도 빠른 쿼리 | ⑤ 파티션 컬럼을 알아야 함 |
| 진화 가능(Evolvability) | 스키마·파티션을 바꿔도 데이터 재작성 없음, 부작용 없음 | 파티션 변경 = 새 테이블 |
| 규모(Scalable) | 페타바이트 테이블도 계획 비용이 커지지 않음 | ④ ⑦ |

```mermaid
flowchart LR
  A["핵심 아이디어<br/>테이블 = 파일 목록"] --> B["목록을 통째로 바꿔 끼우기<br/>→ 원자적 커밋(ACID)"]
  A --> C["목록에 통계를 함께 적기<br/>→ 파일 건너뛰기"]
  A --> D["옛 목록을 버리지 않기<br/>→ 스냅샷·타임 트래블·롤백"]
  A --> E["파일 위치가 자유<br/>→ 경로 해시 배치(S3 throttling 완화)"]
```

!!! warning "함정"
    Iceberg는 **파일 포맷이 아니다.** 데이터는 여전히 Parquet(기본)·ORC·Avro 파일에 담긴다. Iceberg가 새로 정의한 것은 "어떤 파일들이 이 테이블인가"를 적는 **메타데이터 구조와 커밋 규칙**이다. 그리고 Iceberg는 **엔진도, 서버도 아니다** — 스펙과 라이브러리다.

!!! tip "실무 연결"
    내 스택에서 Kafka Connect Iceberg Sink는 MSK에서 읽은 CDC를 Parquet로 쓰고 "이 파일들을 테이블에 추가한다"는 커밋만 하고, Snowflake는 같은 메타데이터를 읽어 조회한다. 둘 사이에 Iceberg라는 **서버는 없다** — 오브젝트 스토리지의 메타데이터 파일과 카탈로그 포인터가 약속의 전부다.

---

## 2. 3계층 아키텍처 — 카탈로그 · 메타데이터 · 데이터

**한 줄 정의**: 엔진은 **카탈로그**에서 현재 메타데이터 위치를 얻고, **메타데이터 트리**(metadata.json → manifest list → manifest)를 따라 내려가 필요한 **데이터 파일**만 읽는다.

**비유**: 도서관. 카탈로그 = 안내 데스크("소설은 3층 목록 참고"), metadata.json = 그 층의 **최신 목록판**, manifest list = 서가별 목차, manifest = 서가 안 책 목록(책마다 쪽수·주제 요약), data file = 책.

| 계층 | 파일/구성 | 무엇을 담나 | 언제 새로 생기나 |
|---|---|---|---|
| 카탈로그 | (Hive Metastore · Glue · REST · JDBC · Nessie …) | 테이블 이름 → **현재 metadata.json 경로** | 커밋마다 포인터만 바뀜 |
| 메타데이터 | `vN.metadata.json`(JSON) | 스키마들, 파티션 spec들, 정렬 순서, 속성, **스냅샷 목록**, current-snapshot-id | **커밋마다 새 파일** |
| 메타데이터 | manifest list (`snap-….avro`) | 이 스냅샷을 이루는 매니페스트 목록 + 매니페스트별 파티션 값 범위·파일 수 | **스냅샷마다 1개** |
| 메타데이터 | manifest (`….avro`) | 데이터·삭제 파일 경로, 파티션 값, **컬럼별 min/max·null 수** 등 통계, 추가/삭제 상태 | 새 파일을 쓸 때(재사용도 함) |
| 데이터 | data file / delete file | 실제 행(Parquet 등) / 삭제된 행 표시 | 쓰기 작업마다 |

**읽기 순서**(번호 목록):

1. 엔진이 카탈로그에 `db.orders`를 물어 `s3://…/metadata/00042-….metadata.json` 위치를 받는다.
2. metadata.json에서 **현재 스냅샷**과 그 manifest list 경로를 찾는다.
3. manifest list의 **파티션 범위 요약**으로, 조건에 안 맞는 매니페스트를 통째로 건너뛴다.
4. 남은 manifest의 **파일별 통계**로, 조건에 안 맞는 데이터 파일을 건너뛴다.
5. 남은 데이터 파일만 연다.

```sql
-- 보여주기용: 메타데이터 계층은 메타데이터 테이블로 직접 들여다볼 수 있다(I17에서 자세히)
SELECT snapshot_id, manifest_list FROM db.orders.snapshots;
SELECT path, added_data_files_count FROM db.orders.manifests;
SELECT file_path, record_count, lower_bounds FROM db.orders.files;
```

!!! warning "함정"
    "카탈로그에 파일 목록·스키마가 있다"가 아니다. 카탈로그가 들고 있는 핵심은 **현재 metadata.json의 위치(포인터) 하나**다. 스키마·스냅샷은 metadata.json에, 파일 목록·통계는 manifest에 있다. 그래서 같은 카탈로그를 보는 엔진은 모두 같은 테이블 상태를 본다.

!!! tip "실무 연결"
    Snowflake에서 외부 카탈로그(Glue·REST 등) 연동 Iceberg 테이블을 쓰면, Snowflake는 카탈로그가 가리키는 metadata.json을 따라가 읽는다. Sink가 커밋해서 포인터가 바뀌어도 Snowflake 쪽에서 메타데이터를 새로 읽기(refresh) 전까지는 이전 metadata.json을 보고 있을 수 있다 — "카탈로그 포인터"를 이해하면 이 지연이 왜 생기는지 바로 보인다.

---

## 3. ACID 트랜잭션 — 포인터 하나를 원자적으로 바꾼다

**한 줄 정의**: 커밋 = "새 metadata.json을 쓰고, 카탈로그 포인터를 **예전 값일 때만** 새 값으로 바꾸기(compare-and-swap)". 이 한 번의 원자적 교체가 ACID의 기반이다.

**비유**: 공유 문서의 "최신본" 링크. 각자 사본을 고쳐 두고, 링크를 바꾸는 순간 모두가 새 버전을 본다. 링크를 바꾸려는데 이미 누가 바꿔 놨으면(내가 본 버전이 최신이 아니면) 실패 → 최신본을 다시 받아 내 변경을 얹어 재시도.

```mermaid
sequenceDiagram
  participant W1 as Writer 1
  participant W2 as Writer 2
  participant Cat as 카탈로그
  W1->>Cat: 현재 = v5 읽음
  W2->>Cat: 현재 = v5 읽음
  W1->>W1: 데이터 파일 · manifest · v6.metadata.json 작성
  W2->>W2: 데이터 파일 · manifest · v6'.metadata.json 작성
  W1->>Cat: v5 → v6 교체 (현재가 v5일 때만)
  Cat-->>W1: 성공
  W2->>Cat: v5 → v6' 교체 (현재가 v5일 때만)
  Cat-->>W2: 실패 (현재는 v6)
  W2->>W2: v6 기준으로 충돌 검사 후 metadata 다시 작성(데이터 파일은 재사용)
  W2->>Cat: v6 → v7 교체
  Cat-->>W2: 성공
```

| ACID | Iceberg에서 어떻게 |
|---|---|
| Atomicity | 포인터 교체 한 번 — 성공하면 전부, 실패하면 아무것도 안 보임 |
| Consistency | 스키마·spec이 metadata.json과 함께 바뀌어 항상 일관된 상태 |
| Isolation | 읽기는 시작 시점 스냅샷에 고정 → 쓰는 중인 파일은 안 보임. 쓰기는 **낙관적 동시성**(나중 커밋이 충돌 검사) |
| Durability | 데이터·메타데이터 모두 내구성 있는 스토리지의 불변(immutable) 파일 |

| 속성 | 기본값 | 의미 |
|---|---|---|
| `commit.retry.num-retries` | 4 | 포인터 교체 실패 시 재시도 횟수 |
| `write.delete/update/merge.isolation-level` | `serializable` | 행 수준 연산의 격리 수준(`serializable` 또는 `snapshot`) |

!!! warning "함정"
    낙관적 동시성은 "충돌이 나면 무조건 실패"가 아니다. 서로 다른 파일을 **추가만 하는** 두 커밋처럼 호환되는 변경은 재시도로 둘 다 성공한다. 같은 파일을 지우거나 고친 경우처럼 **실제로 겹치는** 변경일 때만 커밋이 실패한다(I5에서 자세히).

!!! tip "실무 연결"
    Kafka Connect Iceberg Sink가 **커밋 코디네이터**로 여러 태스크의 결과를 모아 한 번에 커밋하는 이유가 여기 있다. 태스크마다 따로 커밋하면 같은 테이블 포인터를 두고 계속 경쟁해 재시도가 폭증한다. 동시에 컴팩션(rewrite_data_files)이 돌면 Sink 커밋과 충돌할 수 있다는 것도 같은 원리다.

---

## 4. 숨은 파티셔닝과 파티션 진화

**한 줄 정의**: 파티션 값을 사용자가 만든 컬럼이 아니라 **기존 컬럼의 변환**(`day(event_ts)`, `bucket(16, id)` …)으로 정의하고, Iceberg가 그 관계를 기억한다. 그래서 쿼리는 원래 컬럼 조건만 써도 가지치기되고, 파티션 방식도 나중에 바꿀 수 있다.

**비유**: Hive는 손님에게 "몇 월 서랍인지"를 직접 말하라고 한다(`event_month = '2026-12'`). Iceberg는 손님이 날짜만 말하면 사서가 알아서 해당 서랍을 찾는다.

| | Hive | Iceberg 숨은 파티셔닝 |
|---|---|---|
| 파티션 정의 | `PARTITIONED BY (event_month STRING)` 별도 컬럼 | `PARTITIONED BY (months(event_ts))` 변환 |
| 쓰기 | 사용자가 event_month 값을 계산해 넣음(실수 가능) | Iceberg가 event_ts에서 자동 계산 |
| 읽기 | `event_month` 조건을 직접 붙여야 가지치기 | `event_ts` 조건만으로 가지치기 |
| 방식 변경 | 새 테이블 + 데이터 이동 + 쿼리 수정 | `ALTER TABLE … ADD/DROP PARTITION FIELD`(메타데이터만) |

주요 변환: `identity` · `year` · `month` · `day` · `hour` · `bucket[N]` · `truncate[W]` (전체 목록·규칙은 I8).

```mermaid
flowchart LR
  subgraph S1["spec 0 (2025년): months(event_ts)"]
    A1["2025-11/"] --- A2["2025-12/"]
  end
  subgraph S2["spec 1 (2026년~): days(event_ts)"]
    B1["2026-01-01/"] --- B2["2026-01-02/ ..."]
  end
  Q["WHERE event_ts BETWEEN '2025-12-15' AND '2026-01-05'"] --> P["split planning:<br/>spec마다 따로 필터를 만들어 가지치기"]
  P --> S1
  P --> S2
```

```sql
-- 보여주기용
CREATE TABLE db.events (id BIGINT, event_ts TIMESTAMP, level STRING)
USING iceberg PARTITIONED BY (days(event_ts), level);

SELECT * FROM db.events WHERE event_ts >= TIMESTAMP '2026-12-01';  -- 자동 가지치기

ALTER TABLE db.events ADD PARTITION FIELD bucket(16, id);  -- 파티션 진화: 기존 파일은 그대로
```

!!! warning "함정"
    파티션 진화는 **기존 데이터를 다시 쓰지 않는다.** 옛 파일은 옛 spec 그대로 남고 새로 쓰는 파일만 새 spec을 따른다. 옛 데이터까지 새 레이아웃으로 바꾸고 싶으면 별도로 재작성(컴팩션)해야 한다.

!!! tip "실무 연결"
    CDC 테이블을 처음에 `days(updated_at)`으로 만들었다가 트래픽이 커져 `hours`로 바꾸고 싶을 때, Hive였다면 테이블을 새로 만들고 Sink 설정·Snowflake 쿼리를 전부 바꿔야 했다. Iceberg는 ALTER 한 줄이고, 쿼리는 `updated_at` 조건 그대로 둔다.

---

## 5. 스키마 진화 — 이름이 아니라 field ID로 추적

**한 줄 정의**: 컬럼마다 **고유 ID**를 붙여 추적하므로 add · drop · rename · reorder · 타입 넓히기가 **메타데이터 변경만으로**, 부작용 없이 된다.

**비유**: 사람을 이름이 아니라 주민번호로 관리하면 개명해도 기록이 섞이지 않고, 퇴사자 이름을 새 입사자가 써도 옛 기록이 새 사람에게 붙지 않는다.

| 변경 | 데이터 재작성 | 왜 안전한가 |
|---|---|---|
| add | 없음 | 새 ID를 받으므로 옛 파일에서 엉뚱한 값을 읽지 않음(옛 파일엔 null) |
| drop | 없음 | 다른 컬럼 ID는 그대로라 값이 안 밀림 |
| rename | 없음 | 파일은 ID로 읽으므로 이름만 바뀜 |
| reorder | 없음 | 위치가 아니라 ID로 매칭 |
| update(타입 넓히기) | 없음 | `int→long`, `float→double`, `decimal(P,S)→decimal(P',S)` (P'>P)처럼 안전한 승격만 허용 |

```mermaid
flowchart LR
  subgraph Before["스키마 v1"]
    a["id=1 user_id"] --- b["id=2 email"]
  end
  subgraph After["drop email → add email (다시)"]
    c["id=1 user_id"] --- d["id=3 email"]
  end
  Before --> After
  note["옛 파일의 id=2 값은 새 email(id=3)로 읽히지 않음 → null<br/>(이름 기준 포맷이면 지운 데이터가 '되살아남')"]
  After --- note
```

!!! warning "함정"
    이름으로 컬럼을 추적하는 포맷에서는 지운 컬럼과 **같은 이름**을 다시 추가하면 옛 파일의 값이 되살아난다(un-delete). 위치로 추적하는 포맷에서는 중간 컬럼을 지우면 뒤 컬럼 값이 밀린다. Iceberg 공식 문서가 "부작용 없음(Correctness)"으로 강조하는 지점이다.

!!! tip "실무 연결"
    MySQL 원본에 컬럼이 추가되면 Debezium 이벤트 스키마가 바뀐다. Kafka Connect Iceberg Sink의 스키마 자동 진화 옵션(`iceberg.tables.evolve-schema-enabled`)을 켜면 Sink가 Iceberg 테이블에 컬럼을 add하는데, 이것도 메타데이터 커밋일 뿐이라 기존 Parquet는 손대지 않는다.

!!! note "책(2024) → 현재(1.12)"
    스펙 **v3**부터 타입 승격이 늘었다: `date → timestamp / timestamp_ns`, 그리고 새 `unknown` 타입은 어떤 타입으로든 승격 가능. 또 v3는 컬럼 **기본값**(initial-default · write-default)을 지원해, 필수(required) 컬럼도 추가할 수 있게 됐다(I23에서 자세히). 출처: 스펙 *Schema Evolution*.

---

## 6. 타임 트래블 · 버전 롤백 · 행 수준 연산

**한 줄 정의**: 커밋마다 새 **스냅샷**이 생기고 옛 스냅샷도 (만료 전까지) 남으므로, 과거 시점을 조회(타임 트래블)하거나 테이블을 과거 스냅샷으로 되돌릴(롤백) 수 있다. 행 단위 수정은 **Copy-on-Write / Merge-on-Read** 중 골라서 한다.

**비유**: 커밋마다 찍는 사진첩. 옛 사진을 꺼내 보는 게 타임 트래블, "이 사진을 현재로" 하는 게 롤백. 사진은 지우기 전(expire_snapshots)까지 남는다.

```mermaid
flowchart LR
  s1["스냅샷 101<br/>INSERT"] --> s2["스냅샷 102<br/>MERGE"] --> s3["스냅샷 103<br/>잘못된 DELETE"]
  s3 -.->|"rollback_to_snapshot(102)"| s2
  T["SELECT … VERSION AS OF 101"] -.-> s1
```

| 기능 | 무엇 덕분에 | 예시 |
|---|---|---|
| 타임 트래블 | metadata.json의 스냅샷 목록 | `SELECT * FROM db.t TIMESTAMP AS OF '2026-12-12 09:00:00'` / `VERSION AS OF 102` |
| 버전 롤백 | current-snapshot-id를 옛 스냅샷으로 바꾸는 커밋 | `CALL cat.system.rollback_to_snapshot('db.t', 102)` |
| 행 수준 연산 | delete file(MOR) 또는 파일 재작성(COW) | `UPDATE`, `DELETE`, `MERGE INTO` |

| 행 수준 전략 | 쓰기 | 읽기 | 잘 맞는 곳 |
|---|---|---|---|
| Copy-on-Write(COW) | 바뀐 행이 든 파일을 **통째로 다시 씀**(느림) | 그냥 읽음(빠름) | 수정 드물고 조회 많음 |
| Merge-on-Read(MOR) | 바뀐 행만 **delete file**로 표시(빠름) | 읽을 때 삭제 반영(느림) | 수정 잦음(CDC·스트리밍) |

!!! warning "함정"
    롤백은 스냅샷을 **지우지 않는다** — current-snapshot-id 포인터만 옛 스냅샷으로 옮기는 새 커밋이다. 반대로 `expire_snapshots`로 스냅샷을 만료하면 그 시점으로는 더 이상 타임 트래블·롤백이 안 된다.

!!! tip "실무 연결"
    CDC upsert를 계속 받는 Sink 테이블은 사실상 MOR(equality delete 등)로 쌓인다 → delete file이 늘수록 Snowflake·Spark 읽기가 느려지므로 주기적 컴팩션이 필요하다(I7·I9). 잘못된 백필을 돌렸을 때는 `rollback_to_snapshot`으로 몇 초 만에 되돌리는 게 1차 대응이다.

!!! note "책(2024) → 현재(1.12)"
    `VERSION AS OF`에는 스냅샷 ID뿐 아니라 **브랜치·태그 이름**도 쓸 수 있다(I18). 스펙 v3에서는 위치 삭제를 파일당 비트맵으로 담는 **deletion vector**(Puffin 파일)가 추가돼 MOR 읽기 비용이 줄었다(I3).

---

## 한눈에 요약

1. Iceberg의 핵심 = **테이블을 디렉터리가 아닌 "메타데이터에 적힌 파일 목록"으로 정의**. Netflix 2017 → ASF TLP 2020.
2. 3계층: **카탈로그**(현재 metadata.json 포인터) → **메타데이터**(metadata.json → manifest list → manifest) → **데이터**(data · delete file).
3. **ACID** = 새 metadata.json 작성 + 카탈로그 포인터 원자적 교체(CAS), 충돌은 낙관적 동시성으로 재시도.
4. **숨은 파티셔닝**(변환으로 파티션 정의) → 원래 컬럼 조건으로 가지치기, **파티션 진화**는 메타데이터만 바꾸고 옛 파일은 그대로.
5. **스키마 진화**는 field ID 덕에 부작용 없음, **스냅샷**이 있어 타임 트래블·롤백, 행 수정은 **COW vs MOR**.

## 출처

- 책: 『Apache Iceberg: The Definitive Guide』 1장 *Introduction to Apache Iceberg* (What Is Apache Iceberg? · How Apache Iceberg Came to Be · The Apache Iceberg Architecture · Apache Iceberg Features)
- Introduction: <https://iceberg.apache.org/docs/latest/>
- Evolution(스키마·파티션·정렬 진화, Correctness): <https://iceberg.apache.org/docs/latest/evolution/>
- Partitioning(숨은 파티셔닝): <https://iceberg.apache.org/docs/latest/partitioning/>
- Reliability(원자적 커밋·직렬화 격리·동시 쓰기): <https://iceberg.apache.org/docs/latest/reliability/>
- Configuration(`commit.retry.num-retries`, isolation-level): <https://iceberg.apache.org/docs/latest/configuration/>
- Spark Queries(타임 트래블): <https://iceberg.apache.org/docs/latest/spark-queries/>
- Table Spec — Schema Evolution(v3 타입 승격): <https://iceberg.apache.org/spec/>

---

문제는 대화에서 풀어요.
