# I5 · 쓰기 생명주기 — CREATE → INSERT → MERGE, 그리고 낙관적 동시성

책: 3장 *Lifecycle of Write and Read Queries* — Writing Queries in Apache Iceberg(Create the Table · Insert the Query · Merge Query) + 공식 스펙 *Optimistic Concurrency · Commit Conflict Resolution and Retry*

🎬 [영상](https://claude.ai/artifact/AEmWv7aPg8xWTZVwjhLzgg) · 🃏 [그림카드](https://claude.ai/artifact/EKtVFw8daEq2ANHusTKX6s) — claude.ai에서 열려요

**오늘 목표**

1. 모든 쓰기가 따르는 **5단계 골격**(엔진 → 카탈로그 조회 → 데이터 파일 → 메타데이터 파일 → 카탈로그 CAS)을 순서대로 말할 수 있다.
2. CREATE·INSERT·MERGE가 각각 **어떤 파일을 새로 만들고, 스냅샷이 생기는지/안 생기는지** 실제 파일 예시로 설명할 수 있다.
3. 두 작성자가 동시에 커밋할 때 **누가 이기고, 진 쪽은 무엇을 다시 하고(재시도), 언제 포기하는지(검증 실패)** 안다.

> 지난 단원과의 연결: I4에서 본 메타데이터 트리(metadata.json → manifest list → manifest → 데이터 파일)가 **"한 장씩 아래에서 위로 쌓이는 과정"**이 오늘 주제다. I4 끝의 "카탈로그 포인터 CAS"가 오늘 동시성의 핵심 장치가 된다.

## 큰 그림

```mermaid
sequenceDiagram
  autonumber
  participant U as 사용자/잡
  participant E as 엔진(Spark·Flink·KC Sink)
  participant C as 카탈로그
  participant S as 오브젝트 스토리지
  U->>E: SQL / 레코드
  E->>C: 현재 metadata.json 위치는? (base 버전)
  C-->>E: s3://…/00005-aaa.metadata.json
  E->>S: base metadata.json 읽기 (스키마·파티션 spec·현재 스냅샷)
  E->>S: ① 데이터 파일 쓰기 (Parquet)
  E->>S: ② manifest 쓰기 (새 파일 목록 + 통계)
  E->>S: ③ manifest list 쓰기 (새 manifest + 재사용 manifest)
  E->>S: ④ 새 metadata.json 쓰기 (새 스냅샷 추가)
  E->>C: ⑤ "포인터가 아직 00005면 00006으로" (CAS)
  C-->>E: 성공 → 이제부터 모두가 새 스냅샷을 본다
```

| 단계 | 쓰는 것 | 이 시점에 다른 사람에게 보이나? |
|---|---|---|
| ① 데이터 파일 | Parquet(+삭제 파일) | ❌ 아무 manifest도 안 가리킴 → 테이블 아님 |
| ② manifest | Avro | ❌ |
| ③ manifest list | Avro | ❌ |
| ④ metadata.json | JSON | ❌ 카탈로그가 아직 옛 파일을 가리킴 |
| ⑤ 카탈로그 CAS | 포인터 1개 교체 | ✅ **이 순간 한 번에** 전부 보임(원자성) |

핵심: **파일은 아래(데이터)부터 위(metadata.json)로 쓰고, 마지막에 포인터 하나만 바꾼다.** 중간에 잡이 죽으면 고아 파일만 남고 테이블은 멀쩡하다(`remove_orphan_files`가 나중에 청소).

---

## 1. CREATE TABLE — 스냅샷 없는 첫 metadata.json

**한 줄 정의**: 테이블의 "틀"(스키마·파티션 spec·정렬·속성)만 담은 첫 metadata.json을 쓰고, 카탈로그에 이름 → 그 파일 위치를 등록한다.

**비유**: 빈 서가를 들여놓고 안내판 1호를 붙이는 것. 책(데이터)은 아직 없다.

```sql
CREATE TABLE prod.shop.orders (
  order_id BIGINT, customer_id BIGINT, amount DECIMAL(10,2), ts TIMESTAMP)
USING iceberg
PARTITIONED BY (days(ts));
```

생기는 것(예시):

```text
s3://lake/shop/orders/metadata/00000-1a2b.metadata.json   ← 이것 하나뿐
카탈로그: prod.shop.orders → 위 파일
```

| metadata.json 필드 | 값(예) | 뜻 |
|---|---|---|
| `format-version` | 2 | 테이블 스펙 버전 (1.x 기본 2, `format-version`=3으로 생성 가능) |
| `schemas` / `current-schema-id` | [스키마 0] / 0 | 컬럼에 **필드 ID** 부여(1~4) |
| `partition-specs` | `ts_day = day(ts, 필드 4)` | 숨은 파티셔닝: 사용자는 `ts`로만 필터 |
| `current-snapshot-id` | 없음(`-1` 또는 null) | **아직 스냅샷 없음** |
| `snapshots` | [] | 데이터 커밋이 없으니 비어 있음 |

!!! warning "함정"
    "CREATE도 커밋이니까 스냅샷 S0가 생긴다" — 아니다. 스냅샷은 **데이터 파일 집합이 생길 때** 만들어진다. CREATE는 metadata.json만 쓴다. (CTAS `CREATE TABLE … AS SELECT`는 데이터를 함께 쓰므로 첫 스냅샷까지 만든다.)

---

## 2. INSERT — 데이터 → manifest → manifest list → metadata.json

**한 줄 정의**: 새 데이터 파일을 쓰고, 그 파일들을 `ADDED`로 적은 **새 manifest**와 이전 manifest를 재사용하는 **새 manifest list**를 만든 뒤, 새 스냅샷을 추가한 metadata.json으로 포인터를 옮긴다. `summary.operation = append`.

```sql
INSERT INTO prod.shop.orders VALUES
  (1, 10, 30.00, TIMESTAMP '2026-12-16 09:00'),
  (2, 11, 12.50, TIMESTAMP '2026-12-17 08:00');
```

실제로 생기는 파일(예시):

```text
data/ts_day=2026-12-16/00000-0-aaa.parquet     (행 1)
data/ts_day=2026-12-17/00000-1-bbb.parquet     (행 2)
metadata/m-111.avro          ← manifest: 위 두 파일 ADDED + 컬럼 통계
metadata/snap-S1-…avro       ← manifest list: [m-111]
metadata/00001-3c4d.metadata.json  ← snapshots=[S1], current-snapshot-id=S1
카탈로그: 00000-1a2b → 00001-3c4d (CAS)
```

두 번째 INSERT(12-17 행 하나)를 하면:

```mermaid
flowchart LR
  M2["00002 metadata.json<br/>snapshots: S1, S2<br/>current = S2"] --> L2["snap-S2 manifest list"]
  L2 --> NEW["m-222 (새)<br/>ccc.parquet ADDED"]
  L2 --> OLD["m-111 (재사용)<br/>aaa·bbb 그대로"]
  M1["00001 metadata.json"] -.-> L1["snap-S1"] --> OLD
```

| 무엇을 | 새로 쓰나? |
|---|---|
| 새 데이터 파일 ccc.parquet | ✅ |
| manifest m-222 (ccc만 담음) | ✅ |
| m-111 (aaa·bbb) | ❌ **재사용** — 다시 쓰지 않음 |
| manifest list snap-S2 | ✅ (m-222 + m-111) |
| metadata.json 00002 | ✅ |

!!! tip "실무 연결"
    Kafka Connect Iceberg Sink는 `iceberg.control.commit.interval-ms`(기본 5분)마다 이 INSERT 흐름(append, 또는 upsert면 삭제 파일 포함 row delta)을 한 번 커밋한다. 5분마다 manifest가 하나씩 늘어나는 이유가 이것이고, `commit.manifest.min-count-to-merge`(기본 100)·`commit.manifest-merge.enabled`(기본 true)로 커밋 때 자동 병합되고, 그래도 쌓이면 `rewrite_manifests`로 정리한다(I10).

---

## 3. MERGE INTO — 기존 파일을 "바꿔 끼우는" 쓰기

**한 줄 정의**: 소스와 타깃을 `ON` 조건으로 조인해 **바뀌는 행이 들어 있는 파일만** 찾아 다시 쓰고(기본 Copy-on-Write), manifest에 옛 파일은 `DELETED`, 새 파일은 `ADDED`로 적는다. `summary.operation = overwrite`.

```sql
MERGE INTO prod.shop.orders t
USING updates s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET t.amount = s.amount
WHEN NOT MATCHED THEN INSERT *;
-- updates: (2, 11, 15.00, 12-17 08:00) ← 기존 행 수정, (4, 12, 9.00, 12-17 10:00) ← 신규
```

**CoW(기본, `write.merge.mode=copy-on-write`)일 때** 무슨 일이 생기나:

| 파일 | 내용 전 | 커밋 후 manifest 항목 |
|---|---|---|
| bbb.parquet (12-17, 행 2) | 2 → 12.50 | **DELETED** (스캔에서 빠짐, 파일은 S2가 참조하므로 남음) |
| ddd.parquet (새) | 2 → **15.00**, 4 → 9.00 | **ADDED** |
| aaa.parquet (12-16) | 1 | 그대로(EXISTING / 재사용) — 조인에 안 걸렸으니 손대지 않음 |
| ccc.parquet (12-17) | 3 | ON에 안 걸렸으면 그대로 |

```mermaid
flowchart LR
  subgraph S2["S2 (전)"]
    a1[aaa] & b1[bbb: 2→12.50] & c1[ccc]
  end
  subgraph S3["S3 (MERGE 후, overwrite)"]
    a2[aaa] & c2[ccc] & d2["ddd: 2→15.00, 4"]
  end
  b1 -. "DELETED" .-> d2
```

| 모드 | MERGE가 쓰는 것 | 쓰기 비용 | 읽기 비용 |
|---|---|---|---|
| copy-on-write (기본) | 영향받는 데이터 파일 **전체 재작성** | 큼 | 작음 |
| merge-on-read | 새 데이터 파일 + **삭제 파일**(v2 position delete / v3 DV) | 작음 | 읽을 때 삭제 적용 |

(모드 비교는 I9에서 자세히.)

!!! warning "함정"
    MERGE도 결국 **스냅샷 1개**다. "UPDATE 부분 커밋 + INSERT 부분 커밋" 두 번이 아니다. 또 CoW에서 행 1개만 바뀌어도 그 행이 든 **파일 전체**가 다시 쓰인다(512MB 파일이면 512MB 재작성).

!!! note "책(2024) → 현재"
    책은 MERGE의 CoW 흐름을 중심으로 설명한다. 현재(1.12)는 v3 테이블에서 MoR로 두면 position delete 파일 대신 **deletion vector(DV, Puffin)**를 쓴다. 또 Spark 4.1+에서는 MERGE 스냅샷 summary에 `spark.merge-into.num-target-rows-updated` 같은 행 수 필드가 붙는다.

---

## 4. 커밋 = 포인터 CAS, 그리고 낙관적 동시성

**한 줄 정의**: 작성자는 "아무도 안 끼어들 것"이라 **낙관**하고 락 없이 파일을 다 쓴 뒤, 마지막에 카탈로그에 "포인터가 **아직 내가 본 base(v5)**일 때만 내 것(v6)으로 바꿔"라고 요청한다. 누가 먼저 바꿨으면 실패 → 재시도.

**비유**: 공유 문서의 "최신본 번호표". 내가 5번을 보고 고쳤는데, 제출하려니 이미 6번이 걸려 있다 → 6번을 다시 받아 내 수정을 얹어 7번으로 제출.

```mermaid
sequenceDiagram
  participant A as 작성자 A (INSERT)
  participant B as 작성자 B (INSERT)
  participant C as 카탈로그
  A->>C: base 확인 → v5
  B->>C: base 확인 → v5
  A->>A: 데이터·manifest m-A·list·v6(A) 쓰기
  B->>B: 데이터·manifest m-B·list·v6(B) 쓰기
  A->>C: v5면 → v6(A)
  C-->>A: ✅ 성공
  B->>C: v5면 → v6(B)
  C-->>B: ❌ 실패 (이미 v6(A))
  B->>C: 새 base → v6(A)
  B->>B: m-B는 재사용, manifest list·v7만 다시 쓰기
  B->>C: v6(A)면 → v7(B)
  C-->>B: ✅ 성공
```

| 재시도 때 B가 | 다시 하나? | 이유 |
|---|---|---|
| 데이터 파일 쓰기 | ❌ | 이미 스토리지에 있음 |
| manifest m-B | ❌ **재사용** | 항목의 seq를 `null`로 써 두고 읽을 때 manifest list 값을 상속하기 때문(I4) |
| manifest list | ✅ | 새 base의 manifest 목록(m-A 포함)으로 다시 + **새 sequence number** |
| metadata.json | ✅ | 새 base(v6) 기반으로 |

카탈로그별 CAS 구현:

| 카탈로그 | "포인터가 아직 v5일 때만" 을 어떻게 보장? |
|---|---|
| Hive Metastore | 테이블 파라미터 `metadata_location` 갱신 + 락 |
| AWS Glue | 테이블 버전 낙관적 잠금(VersionId) |
| JDBC | `UPDATE … WHERE metadata_location = 'v5'` (영향 행 수 1이면 성공) |
| REST | 서버가 `requirements`(예: `assert-ref-snapshot-id`) 검사 후 커밋, 충돌이면 409 |
| Hadoop(파일시스템) | `v6.metadata.json`으로 **rename** — HDFS만 안전, **S3 등에서는 위험** |

!!! note "책(2024) → 현재"
    현재 스펙(main)은 파일시스템(Hadoop) 테이블 커밋 방식을 **deprecated**로 표시하고 "v4 스펙에서 제거 예정, 오브젝트 스토리지와 로컬 파일시스템에서 unsafe"라고 적고 있다(v4는 개발 중).

---

## 5. 재시도 검증 — "가정이 아직 맞으면 다시 얹는다"

**한 줄 정의**: 커밋은 **가정(assumptions) + 동작(actions)**으로 이뤄진다. 충돌 후 새 base에서 가정이 여전히 맞으면 동작을 다시 얹어 커밋하고, 틀리면 **실패(ValidationException)**한다.

| 작업 종류 | 재시도 때 검사하는 것 | 예 |
|---|---|---|
| append (INSERT) | 없음 → **항상** 다시 얹을 수 있음 | 스트리밍 append 둘이 겹쳐도 둘 다 성공 |
| replace (컴팩션·포맷 변경) | 지울 원본 파일이 **아직 테이블에 있나** | a·b → merged 커밋 전, 누가 a를 지웠으면 실패 |
| delete — 특정 파일 지정 | 그 파일이 **아직 있나** | |
| delete — 식(expression) 기반 | 없음 → 항상 가능 | `WHERE ts < X` |
| 스키마·파티션 spec 변경 | base와 현재 사이에 **스키마가 바뀌었나** | 바뀌었으면 실패 |
| row-level(MERGE·UPDATE·DELETE) | 격리 수준에 따라: 내가 읽은 파일에 그사이 **새 삭제/새 데이터**가 붙었나 | 아래 표 |

row-level 명령의 격리 수준(테이블 속성):

| 속성 | 기본값 | `serializable` | `snapshot` |
|---|---|---|---|
| `write.merge.isolation-level` | serializable | 내가 읽은 범위에 **새로 추가된 데이터 파일**까지 충돌로 봄 → 더 자주 실패 | 내가 건드린 파일에 대한 **삭제/교체**만 충돌로 봄 → 덜 실패 |
| `write.update.isolation-level` | serializable | 〃 | 〃 |
| `write.delete.isolation-level` | serializable | 〃 | 〃 |

재시도 횟수·대기 시간(테이블 속성, 현재 기본값):

| 속성 | 기본값 | 뜻 |
|---|---|---|
| `commit.retry.num-retries` | 4 | 실패 전 재시도 횟수 |
| `commit.retry.min-wait-ms` | 100 | 재시도 최소 대기(지수 백오프 시작) |
| `commit.retry.max-wait-ms` | 60000 (1분) | 재시도 최대 대기 |
| `commit.retry.total-timeout-ms` | 1800000 (30분) | 재시도 전체 제한 |
| `commit.status-check.num-retries` | 3 | 연결이 끊겨 **성공했는지 모를 때** 상태 확인 횟수 |

!!! warning "함정 — 커밋 결과를 모를 때"
    CAS 요청 뒤 응답 전에 네트워크가 끊기면 "성공했는지 모름" 상태가 된다(Java: `CommitStateUnknownException`). 이때 방금 쓴 파일을 지우면 **실제로는 커밋된 테이블이 깨진다**. 그래서 Iceberg는 상태 확인(`commit.status-check.*`)을 먼저 하고, 끝내 모르면 파일을 지우지 않고 예외를 던진다.

!!! tip "실무 연결"
    - **Kafka Connect Sink + 컴팩션 동시 실행**: Sink 커밋은 append/row delta라 대부분 재시도로 통과한다. 반대로 `rewrite_data_files`는 원본 파일이 그사이 바뀌면 실패할 수 있다 → `partial-progress.enabled=true`(기본 false)로 파일 그룹 단위 커밋해 실패 범위를 줄인다. upsert(equality delete)와 겹칠 때는 `use-starting-sequence-number`(기본 true)가 컴팩션 결과에 **시작 시점 seq**를 줘서, 그사이 커밋된 equality delete가 새 파일에도 계속 적용되게 한다(I3의 "equality는 데이터 seq < 삭제 seq").
    - **같은 테이블에 Sink 커넥터 2개**: 커밋 코디네이터가 커넥터마다 따로라 서로 CAS 경쟁을 한다. 재시도로 버티지만 커밋 주기가 짧을수록 충돌↑ → 테이블당 커넥터 하나가 원칙. `iceberg.control.commit.max-consecutive-failures`(기본 1)를 넘기면 코디네이터가 종료된다.
    - **Snowflake 외부 카탈로그 테이블**: 읽기 쪽은 커밋이 끝난 metadata.json만 보므로 커밋 중간 상태를 절대 보지 않는다(⑤ 전까지 안 보임). 다만 refresh 전까지는 옛 스냅샷.

---

## 6. sequence number — 재시도해도 순서가 맞는 이유

**한 줄 정의**: 성공한 커밋마다 1씩 늘어나는 번호. 스냅샷에 적히고, 그 스냅샷의 manifest·데이터 파일·삭제 파일이 **상속**받는다. 재시도하면 **새 번호를 다시 받는다**.

| 시점 | B의 스냅샷 seq | B의 manifest m-B 안 항목 seq |
|---|---|---|
| 첫 시도 (base v5, 마지막 seq 5) | 6으로 낙관적 배정 | `null` (상속 예정) |
| 실패 후 재시도 (A가 6을 가져감) | **7**로 재배정 → manifest list에 7 기록 | 여전히 `null` → 읽을 때 7 상속 |

→ m-B를 다시 쓰지 않아도 B의 파일은 올바르게 7번이 된다. 이것이 I3에서 본 "삭제 파일 seq vs 데이터 파일 seq" 비교가 재시도 후에도 틀어지지 않는 이유다.

!!! tip "Java 구현으로 한 단계 더"
    `SnapshotProducer.commit()`이 `Tasks.foreach(ops).retry(num-retries).exponentialBackoff(min, max, total, 2.0).onlyRetryOn(CommitFailedException.class)`로 감싸져 있고, 매 시도마다 `ops.refresh()` → `apply()`(새 base로 manifest list 재구성, `validate()`로 가정 검사) → `ops.commit(base, updated)`를 부른다. `MergingSnapshotProducer` 계열(`MergeAppend`, `BaseOverwriteFiles`, `BaseRowDelta`, `BaseRewriteFiles`)이 작업별 `validate()`를 구현한다.

---

## 한눈에 요약

1. 쓰기 골격: **카탈로그 조회 → 데이터 파일 → manifest → manifest list → metadata.json → 포인터 CAS**. CAS 전에는 아무도 못 본다.
2. CREATE는 **스냅샷 없는** 첫 metadata.json만, INSERT는 `append` 스냅샷(새 manifest + 옛 manifest 재사용), MERGE는 `overwrite` 스냅샷(CoW면 영향 파일 DELETED+ADDED).
3. 동시성은 **낙관적**: 락 없이 쓰고, CAS에 진 쪽은 새 base 위에 다시 얹는다(manifest는 재사용, manifest list·metadata.json·seq는 새로).
4. 재시도 가능 여부는 **가정 검증**: append는 항상 OK, 컴팩션·특정 파일 삭제는 원본이 남아 있어야, 스키마 변경은 스키마가 그대로여야.
5. `commit.retry.num-retries`=4, row-level 격리 기본 `serializable`, 결과를 모르면 파일을 지우지 않는다.

## 출처

- 책: 『Apache Iceberg: The Definitive Guide』 3장 *Lifecycle of Write and Read Queries* — Writing Queries in Apache Iceberg(Create the Table, Insert the Query, Merge Query)
- Table Spec — Optimistic Concurrency · Sequence Numbers · Commit Conflict Resolution and Retry · File System Tables · Metastore Tables: <https://iceberg.apache.org/spec/>
- Reliability(Concurrent write operations, Cost of retries, Retry validation): <https://iceberg.apache.org/docs/latest/reliability/>
- Configuration(`commit.retry.*`, `commit.status-check.*`, `commit.manifest*`, `write.*.isolation-level`, `write.*.mode`): <https://iceberg.apache.org/docs/latest/configuration/>
- Spark Writes(INSERT INTO, MERGE INTO, snapshot summary): <https://iceberg.apache.org/docs/latest/spark-writes/> · Spark DDL(CREATE TABLE, CTAS): <https://iceberg.apache.org/docs/latest/spark-ddl/>
- Spark Procedures(`rewrite_data_files` 옵션): <https://iceberg.apache.org/docs/latest/spark-procedures/> · Kafka Connect(`iceberg.control.commit.*`): <https://iceberg.apache.org/docs/latest/kafka-connect/>
- 기준 버전: 최신 릴리스 1.12.0, 문서는 apache/iceberg main 브랜치(2026-12-17). 스펙의 파일시스템 테이블 제거·constraints는 v4(개발 중) 내용이다.

---

문제는 대화에서 풀어요.
