# I3 · 데이터 레이어 — 데이터 파일 포맷과 삭제 파일

책: 2장 *The Architecture of Apache Iceberg* — The Data Layer(Datafiles · Delete Files: Positional Delete Files · Equality Delete Files)

**오늘 목표**

1. 데이터 레이어가 **불변 파일 두 종류(데이터 파일 · 삭제 파일)**로 이루어진다는 것과, Iceberg가 Parquet·ORC·Avro를 어떻게 쓰는지 말할 수 있다.
2. **position delete**와 **equality delete**가 "무엇으로 행을 가리키는지", 그래서 쓰기·읽기 비용이 어떻게 갈리는지 표로 비교할 수 있다.
3. 삭제 파일이 **어느 데이터 파일에 적용되는지**를 sequence number로 판단하고, v3의 **deletion vector**가 무엇을 바꿨는지 안다.

> 지난 단원과의 연결: I2의 3계층 그림에서 맨 아래 "data file / delete file" 칸만 확대한다. I2에서 "MOR은 바뀐 행을 delete file로 표시한다"고 한 줄로 넘어간 그 delete file의 정체가 오늘 주제다.

## 큰 그림

```mermaid
flowchart TB
  MF["manifest (메타데이터 레이어)<br/>content = DATA / POSITION_DELETES / EQUALITY_DELETES"]
  subgraph DL["데이터 레이어 — 모두 불변(immutable) 파일"]
    direction TB
    D1["data file A.parquet<br/>id 1~1000"]
    D2["data file B.parquet<br/>id 1001~2000"]
    PD["position delete file<br/>(A.parquet, pos 7)<br/>(A.parquet, pos 42)"]
    ED["equality delete file<br/>equality_ids=[id]<br/>id = 1500"]
    DV["deletion vector (v3)<br/>Puffin 안 비트맵<br/>B.parquet → {3, 9, 120}"]
  end
  MF --> D1
  MF --> D2
  MF --> PD
  MF --> ED
  MF --> DV
  PD -. "파일 경로 + 행 번호" .-> D1
  ED -. "컬럼 값이 같으면 삭제" .-> D2
  DV -. "파일 하나의 삭제 위치" .-> D2
```

| 파일 | 무엇을 담나 | 스펙 버전 |
|---|---|---|
| 데이터 파일 | 실제 행(Parquet · ORC · Avro) | v1~ |
| position delete file | "어느 파일의 몇 번째 행이 지워졌다" | v2 (v3부터 **새로 쓰기 금지**) |
| equality delete file | "이 컬럼 값과 같은 행은 지워졌다" | v2 · v3 (v4에서 금지 예정 — 개발 중) |
| deletion vector | 데이터 파일 하나의 삭제 위치 **비트맵**(Puffin 파일 안) | v3~ |

---

## 1. 데이터 레이어 — "불변 파일 + 메타데이터가 가리킬 때만 테이블"

**한 줄 정의**: 데이터 레이어는 테이블의 실제 행을 담은 파일들이고, 한 번 쓰면 **절대 고치지 않는다**(in-place write 없음). 변경은 항상 **새 파일 추가 + 메타데이터에서 옛 파일 빼기**로 표현한다.

**비유**: 장부(메타데이터)에 붙여 둔 영수증 묶음. 영수증을 고쳐 쓰지 않는다. 틀렸으면 "3번 영수증 취소"라는 **정정 쪽지**(삭제 파일)를 붙이거나, 아예 새 영수증으로 바꿔 끼우고 장부를 고친다.

| 스펙이 파일 시스템에 요구하는 것 | 뜻 |
|---|---|
| In-place write 없음 | 쓴 파일을 옮기거나 고치지 않는다 |
| Seekable read | 파일 중간(footer, row group)으로 바로 점프해 읽을 수 있어야 한다 |
| Delete | 더 이상 안 쓰는 파일을 지울 수 있어야 한다(만료·정리 때) |

→ rename·LIST가 필요 없다. 그래서 S3 같은 오브젝트 스토리지에 잘 맞는다.

```mermaid
flowchart LR
  S1["스냅샷 1<br/>A, B"] -->|"UPDATE (COW)"| S2["스냅샷 2<br/>A', B<br/>(A는 목록에서 빠짐)"]
  S2 -->|"DELETE (MOR)"| S3["스냅샷 3<br/>A', B + delete file"]
  A0["A.parquet<br/>디스크엔 그대로 남음"] -.-> S1
```

!!! warning "함정"
    오브젝트 스토리지의 테이블 폴더에 파일이 있다고 테이블의 일부인 것은 **아니다**. 현재 스냅샷의 매니페스트가 가리켜야 테이블이다. 커밋에 실패한 쓰기가 남긴 파일, 만료된 스냅샷만 참조하던 파일은 **고아 파일(orphan file)**이 되고, `remove_orphan_files`로 따로 치워야 한다(I14).

!!! tip "실무 연결"
    Kafka Connect Iceberg Sink 워커가 파일을 다 쓰고 커밋 직전에 재시작되면, S3에는 Parquet이 남지만 테이블에는 없다(커밋 코디네이터가 다시 처리). "S3 용량은 늘었는데 행 수는 그대로"라면 고아 파일을 의심한다.

---

## 2. 데이터 파일 포맷 — Parquet · ORC · Avro

**한 줄 정의**: Iceberg는 파일 포맷을 새로 만들지 않고, 스펙이 허용하는 **Parquet · ORC · Avro** 중 하나로 데이터 파일을 쓴다. 기본은 Parquet.

**비유**: Iceberg는 "장부 양식"만 정하고, 영수증 용지(파일 포맷)는 기존 표준 용지 세 종류 중 골라 쓴다.

| 포맷 | 저장 방식 | 강점 | Iceberg에서 주로 쓰는 곳 |
|---|---|---|---|
| **Parquet** | 컬럼형 | 분석 쿼리(일부 컬럼만 읽기), 압축률, 풍부한 통계 | **데이터 파일 기본값** |
| ORC | 컬럼형 | Hive 생태계, 자체 인덱스·통계 | Hive 쪽에서 넘어온 테이블 |
| Avro | 행형 | 빠른 쓰기, 스키마 포함, 스트리밍 | **매니페스트·manifest list 자체가 Avro** |

| 속성 | 기본값(현재 문서) | 뜻 |
|---|---|---|
| `write.format.default` | `parquet` | 데이터 파일 포맷: parquet · avro · orc |
| `write.delete.format.default` | 데이터 파일 포맷과 같음 | 삭제 파일 포맷 |
| `write.parquet.compression-codec` | `zstd` | Parquet 압축 코덱 |
| `write.target-file-size-bytes` | 512 MB | 데이터 파일 목표 크기 |
| `write.delete.target-file-size-bytes` | 64 MB | 삭제 파일 목표 크기 |

**Iceberg가 데이터 파일에 거는 규칙 두 가지**

1. **모든 컬럼을 파일에 쓴다** — identity 파티션 컬럼처럼 메타데이터에 이미 값이 있어도 파일에 다시 쓴다. 메타데이터가 깨졌을 때의 백업이다. (Hive는 파티션 값을 디렉터리 이름에만 두는 것과 대조)
2. **컬럼은 field ID로 매칭한다** — Parquet 컬럼에 Iceberg field ID를 함께 기록하고, 읽을 때 이름이 아니라 ID로 찾는다. 그래서 I2의 스키마 진화(이름 바꾸기·drop 후 re-add)가 파일 재작성 없이 안전하다.

```sql
-- 보여주기용
CREATE TABLE db.events (id bigint, ts timestamp, payload string)
USING iceberg
PARTITIONED BY (days(ts))
TBLPROPERTIES ('write.format.default'='parquet',
               'write.parquet.compression-codec'='zstd');
```

!!! note "책(2024) → 현재"
    Parquet 기본 압축은 1.4.0에서 gzip → **zstd**로 바뀌었다. 책 예제·옛 블로그에서 gzip이 보이면 그 이전 기본값이다.

!!! tip "실무 연결"
    Snowflake는 Iceberg 테이블의 데이터 파일로 **Parquet만** 읽는다. Spark·Flink·Sink에서 ORC/Avro로 쓰면 Snowflake 연동이 깨지므로 `write.format.default=parquet`을 유지한다.

---

## 3. Parquet 내부 — 통계가 두 번 쓰인다

**한 줄 정의**: Parquet 파일은 **row group → column chunk → page**로 나뉘고, 파일 끝 **footer**에 스키마와 row group별 컬럼 통계(min/max·null 수)가 모여 있다.

**비유**: 두꺼운 책의 맨 뒤 색인. 본문을 넘기지 않고 색인(footer)만 보고 "이 장에는 내가 찾는 게 없다"를 판단한다.

```mermaid
flowchart TB
  subgraph P["A.parquet"]
    direction TB
    RG1["Row group 1 (≈128 MB)<br/>col id chunk · col ts chunk · col payload chunk"]
    RG2["Row group 2<br/>col id chunk · …"]
    F["Footer<br/>스키마(+field ID) · row group별 min/max · null 수"]
  end
  RG1 --> PG["Column chunk = 여러 page<br/>(인코딩·압축 단위)"]
```

**가지치기는 두 단계로 일어난다**

| 단계 | 어디의 통계 | 무엇을 건너뛰나 | 누가 |
|---|---|---|---|
| ① 계획(planning) | **manifest**에 적힌 파일 단위 min/max·null 수 | 데이터 **파일** 통째로 | Iceberg 스캔 계획 |
| ② 실행(execution) | Parquet **footer**의 row group 단위 통계 | 파일 안 **row group** | Parquet 리더 |

①은 파일을 열지도 않고, ②는 파일을 열되 footer만 읽는다. I6(읽기 생명주기)에서 다시 본다.

| 속성 | 기본값 | 뜻 |
|---|---|---|
| `write.parquet.row-group-size-bytes` | 128 MB | row group 크기 |
| `write.metadata.metrics.default` | `truncate(16)` | manifest에 남길 컬럼 통계 수준(I10) |

!!! warning "함정"
    min/max 통계로 건너뛰기가 잘 되려면 **값이 파일·row group마다 몰려 있어야** 한다. 무작위로 섞여 들어오면 모든 파일의 범위가 1~∞가 되어 하나도 못 건너뛴다. 그래서 정렬(sort order)·클러스터링이 중요하다(I8).

---

## 4. 삭제 파일은 왜 필요한가 — 불변 파일에서 행 지우기

**한 줄 정의**: 삭제 파일(v2~)은 "기존 데이터 파일의 이 행들은 지워졌다"를 **별도 파일로 표시**해서, 데이터 파일을 다시 쓰지 않고도 행 수준 삭제·수정을 가능하게 한다.

**비유**: 1000줄짜리 명부에서 한 명을 빼려고 명부를 통째로 다시 인쇄(Copy-on-Write)하는 대신, "7번 줄 삭제"라는 **포스트잇**(Merge-on-Read)을 붙인다. 읽는 사람이 명부와 포스트잇을 같이 본다.

```mermaid
flowchart LR
  Q["DELETE FROM t WHERE id = 7"] --> COW["Copy-on-Write<br/>id=7이 든 파일을 통째로 재작성<br/>쓰기 ↑ 읽기 ↓"]
  Q --> MOR["Merge-on-Read<br/>삭제 파일 하나 추가<br/>쓰기 ↓ 읽기 ↑ (읽을 때 병합)"]
  MOR --> K["삭제 파일 종류<br/>position · equality · (v3) deletion vector"]
```

- UPDATE = 옛 행 삭제 표시 + 새 행 추가(새 데이터 파일). 즉 MOR의 UPDATE도 삭제 파일을 만든다.
- COW vs MOR을 고르는 설정(`write.delete.mode` 등)은 I9에서 본다. 오늘은 **MOR이 쓰는 삭제 파일의 종류**에 집중한다.

!!! note "책(2024) → 현재"
    v1 테이블은 삭제 파일이 없다(COW만 가능). `format-version` 기본값은 1.4.0부터 **2**다. v3는 지원 엔진이 늘고 있지만 기본값은 아직 2이므로 `'format-version'='3'`을 명시해야 한다.

---

## 5. Position delete file — "파일 경로 + 행 번호"

**한 줄 정의**: 지울 행을 **데이터 파일 경로(`file_path`)와 그 파일 안 행 순번(`pos`, 0부터)**으로 가리키는 삭제 파일.

**비유**: "A 명부 7번째 줄 삭제"라는 쪽지. 정확한 주소라서 읽을 때 찾기 쉽다. 대신 **쓰는 사람이 그 행이 어느 파일 몇 번째 줄에 있는지 알아야** 한다.

| 필드(예약 field ID) | 타입 | 뜻 |
|---|---|---|
| `file_path` (2147483546) | string | 대상 데이터 파일의 전체 경로 |
| `pos` (2147483545) | long | 그 파일 안 행 위치(0부터) |
| `row` (2147483544) | struct, 선택 | 지운 행의 값(변경 스트림 재구성용, 보통 생략) |

```text
-- position delete file 내용 예시 (file_path, pos 순으로 정렬해 저장)
s3://lake/db/events/data/ts_day=2026-12-13/A.parquet | 7
s3://lake/db/events/data/ts_day=2026-12-13/A.parquet | 42
s3://lake/db/events/data/ts_day=2026-12-13/C.parquet | 0
```

**동작 순서**

1. 쓰기: 엔진이 먼저 `WHERE id = 7`로 **스캔해서** 행이 있는 파일과 위치를 찾는다(쓰기 전에 읽기가 필요).
2. `(file_path, pos)`를 정렬해 delete file로 쓰고 커밋한다.
3. 읽기: A.parquet을 읽을 때 해당 delete file의 pos 목록을 함께 읽어 7·42번 행을 걸러낸다. 정렬돼 있어서 **스트리밍으로 거르기**가 쉽다.

!!! warning "함정"
    "position delete는 쓰기가 싸다"가 아니다. 지울 행의 위치를 알아내려면 **기존 데이터를 읽어야** 한다. Spark의 MOR DELETE/UPDATE/MERGE가 이 방식이다(스캔 후 위치 기록). 읽기 비용은 equality보다 훨씬 작다.

!!! tip "실무 연결"
    Spark `MERGE INTO`를 MOR로 돌리는 dbt/Spark 배치는 position delete(또는 v3면 deletion vector)를 만든다. 작은 delete file이 커밋마다 쌓이면 읽기가 느려지므로 `rewrite_position_delete_files`나 컴팩션으로 정리한다(I7·I14).

---

## 6. Equality delete file — "이 값과 같은 행은 삭제"

**한 줄 정의**: 지울 행을 **하나 이상의 컬럼 값**(예: `id = 1500`)으로 가리키는 삭제 파일. 어떤 컬럼으로 비교하는지는 매니페스트의 `equality_ids`(field ID 목록)에 적는다.

**비유**: "회원번호 1500번은 모든 명부에서 삭제"라는 공지. 쓰는 사람은 그 회원이 어느 명부 몇 번째 줄에 있는지 **몰라도 된다**. 대신 읽는 사람이 **모든 해당 명부의 모든 줄**을 공지와 대조해야 한다.

```text
-- 테이블:  1: id | 2: category | 3: name
--           3   | NULL        | Grizzly
--           4   | NULL        | Polar

-- "id = 3 삭제" → equality_ids=[1]
 1: id
 3

-- "id = 4 AND category IS NULL 삭제" → equality_ids=[1, 2]
 1: id | 2: category
 4     | NULL          ← 여러 컬럼은 AND, NULL은 IS NULL로 매칭
```

| 비교 | position delete | equality delete |
|---|---|---|
| 행을 가리키는 방법 | 파일 경로 + 행 번호 | 컬럼 값(`equality_ids`) |
| 쓰기 전에 기존 데이터 읽기 | **필요**(위치 찾기) | **불필요** |
| 쓰기 비용 | 중간 | **매우 작음** |
| 읽기 비용 | 작음(해당 파일·위치만) | **큼**(적용 범위의 모든 데이터 행과 값 비교, 해시 세트를 메모리에) |
| 주로 쓰는 쪽 | Spark MOR DML | **Flink upsert / CDC 스트리밍** |
| v3 이후 | 새로 쓰기 금지 → deletion vector | 허용(v4에서 금지 예정, 개발 중) |

```sql
-- 보여주기용: Flink upsert 테이블은 identifier(PK) 컬럼으로 equality delete를 쓴다
CREATE TABLE db.users (id BIGINT, name STRING, PRIMARY KEY (id) NOT ENFORCED)
WITH ('format-version'='2', 'write.upsert.enabled'='true');
```

!!! warning "함정"
    equality delete는 **쓰기는 거의 공짜, 읽기는 비싸다.** 컴팩션 없이 몇 주 쌓이면 모든 읽기가 수많은 equality delete를 메모리에 올려 대조하느라 느려진다. 또 delete 컬럼을 나중에 테이블에서 drop해도 그 delete file을 적용할 때는 **그 컬럼을 계속 써야** 한다.

!!! tip "실무 연결"
    내 스택의 Apache Kafka Connect Iceberg Sink는 현재 문서 기준 **CDC 연산을 적용하지 않고 모든 레코드를 append**한다(`_cdc.op` 등을 컬럼으로 남김). 즉 equality delete를 만들지 않는다 — 최신 상태로 만드는 merge는 그 뒤 단계(Snowflake·dbt 등)의 몫이다. 반대로 Flink CDC로 바로 upsert하면 equality delete가 쌓이므로 주기적 컴팩션이 필수다.

---

## 7. 언제 적용되나 — sequence number 규칙

**한 줄 정의**: 커밋마다 테이블 전체에서 증가하는 **sequence number**가 붙고, 삭제 파일은 **자기보다 오래된(번호가 작은) 같은 파티션의 데이터 파일**에만 적용된다.

**비유**: "오늘 오전 9시 공지: 1500번 삭제". 오전 10시에 새로 가입한 1500번(다시 들어온 행)에는 이 공지가 적용되지 않는다.

```mermaid
sequenceDiagram
  participant T as 테이블
  Note over T: seq 1 — data file F1 (id=1500 포함)
  Note over T: seq 2 — equality delete "id=1500"
  Note over T: seq 3 — data file F3 (id=1500 다시 insert)
  T->>T: F1(seq1) < delete(seq2) → F1의 1500 삭제됨
  T->>T: F3(seq3) > delete(seq2) → F3의 1500 살아 있음
```

| 삭제 종류 | 적용 조건(데이터 파일 seq 기준) | 파티션 |
|---|---|---|
| equality delete | 데이터 seq **<** 삭제 seq (엄격히 작음) | 같은 파티션, 단 **unpartitioned spec으로 쓴 equality delete는 전역 적용** |
| position delete | 데이터 seq **≤** 삭제 seq (같은 커밋의 파일도 지울 수 있음) | 같은 파티션 + `file_path` 일치 |
| deletion vector | 데이터 seq **≤** 삭제 seq | `referenced_data_file` 일치 |

- 덕분에 Flink upsert가 한 커밋 안에서 "옛 값 equality delete + 새 값 insert"를 같이 써도, 같은 seq라 새 값은 안 지워진다.
- 삭제 파일도 매니페스트에 **통계(min/max)**를 갖는다 — 지운 값의 범위다. 스캔 조건과 겹치지 않으면 그 삭제 파일은 건너뛴다.

!!! warning "함정"
    sequence number는 **스냅샷 ID와 다르다.** 스냅샷 ID는 무작위 long, sequence number는 커밋 순서대로 증가하는 번호다. 커밋이 재시도되면 sequence number는 다시 배정된다(매니페스트는 null로 써 두고 읽을 때 상속).

---

## 8. Deletion vector (v3) — 파일당 비트맵 하나

**한 줄 정의**: 데이터 파일 하나에서 지워진 행 위치를 **Roaring 비트맵**으로 담은 것. **Puffin** 파일 안에 `deletion-vector-v1` blob으로 저장하고, 데이터 파일당 **최대 하나**만 둔다.

**비유**: 포스트잇이 수십 장 쌓이는 대신, 명부마다 **체크 표시 한 장**을 두고 계속 갱신한다.

| 비교 | position delete file (v2) | deletion vector (v3) |
|---|---|---|
| 표현 | (file_path, pos) 행들의 Parquet/Avro 파일 | 위치 비트맵(Roaring, 64비트 위치 지원) |
| 데이터 파일당 개수 | 여러 개 가능(커밋마다 쌓임) | **최대 1개**(새 삭제는 기존 DV와 병합해 교체) |
| 저장 | 독립 delete file | Puffin 파일의 blob(offset·length로 가리킴, 한 Puffin에 여러 DV) |
| 읽기 | 여러 파일을 열어 병합 | 비트맵 하나 로드 → 빠름 |
| v3에서 | **새로 쓰기 금지**, 기존 것은 DV를 쓸 때 흡수 | 표준 표현 |

```mermaid
flowchart LR
  subgraph V2["v2"]
    A2["A.parquet"] --- P1["pos-delete #1"]
    A2 --- P2["pos-delete #2"]
    A2 --- P3["pos-delete #3"]
  end
  subgraph V3["v3"]
    A3["A.parquet"] --- DV1["DV(A) = {7, 42, 99}<br/>in puffin"]
  end
  V2 -->|"업그레이드 후 다음 삭제 때<br/>기존 pos-delete를 DV로 병합"| V3
```

!!! note "책(2024) → 현재"
    책은 v2 기준이라 삭제 파일을 position·equality 두 종류로 설명한다. **v3(스펙 확정, 1.8 무렵부터 구현)**에서 deletion vector가 추가되고 position delete file은 새로 쓸 수 없게 됐다. main 브랜치의 **v4 스펙(개발 중)**은 equality delete와 delete manifest도 금지하고 DV를 데이터 파일의 매니페스트 항목에 함께 두는(colocate) 방향이다. Flink에는 equality delete를 DV로 바꾸는 유지보수 작업(`convertEqualityDeletes`, v3 필요)도 생겼다.

!!! tip "실무 연결"
    v3로 올리기 전에 **읽는 모든 엔진이 v3를 지원하는지**(Snowflake·Trino·Spark 버전) 먼저 확인한다. 한 엔진이라도 v3를 못 읽으면 테이블 전체를 못 읽게 된다.

---

## 한눈에 요약

1. 데이터 레이어 = **불변 파일**(데이터 파일 + 삭제 파일). 매니페스트가 가리킬 때만 테이블의 일부, 나머지는 고아 파일.
2. 데이터 파일은 **Parquet(기본)·ORC·Avro**, 모든 컬럼을 쓰고 **field ID**로 매칭. 통계는 manifest(파일 단위)와 Parquet footer(row group 단위)에서 두 번 쓰인다.
3. **position delete** = 파일 경로 + 행 번호 → 쓰기 전 스캔 필요, 읽기 쌈(Spark MOR).
4. **equality delete** = 컬럼 값 → 쓰기 거의 공짜, 읽기 비쌈(Flink upsert/CDC). 둘 다 **sequence number가 더 작은(오래된) 같은 파티션 데이터**에만 적용.
5. v3 **deletion vector** = Puffin 안 비트맵, 데이터 파일당 1개, position delete file을 대체.

## 출처

- 책: 『Apache Iceberg: The Definitive Guide』 2장 *The Architecture of Apache Iceberg* — The Data Layer(Datafiles, Delete Files)
- Table Spec — Format Versioning · Sequence Numbers · Row-level Deletes · File System Operations · Writing data files · Scan Planning · Delete Formats(Deletion Vectors, Position/Equality Delete Files, Delete File Stats): <https://iceberg.apache.org/spec/>
- Puffin Spec(`deletion-vector-v1` blob): <https://iceberg.apache.org/puffin-spec/>
- Configuration(`write.format.default`, `write.parquet.compression-codec`, `write.delete.*`, `format-version`): <https://iceberg.apache.org/docs/latest/configuration/>
- Flink Writes(UPSERT) · Flink Maintenance(convertEqualityDeletes): <https://iceberg.apache.org/docs/latest/flink-writes/> · <https://iceberg.apache.org/docs/latest/flink-maintenance/>
- Kafka Connect(CDC 레코드는 append): <https://iceberg.apache.org/docs/latest/kafka-connect/>
- 기준 버전: 최신 릴리스 1.12.0, 문서는 apache/iceberg main 브랜치(2026-12-14)

---

문제는 대화에서 풀어요.
