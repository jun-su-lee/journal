---
title: StarRocks 파티셔닝·버킷팅·정렬 키 개념 노트
unit: S4
learned: 2026-11-23
updated: 2026-12-05
---

# S4 파티셔닝·버킷팅·정렬 키

## 개요

파티션은 데이터를 **관리·가지치기** 단위로 자르고(보통 날짜), 버킷은 한 파티션 안을 **분산·병렬** 단위로 다시 자른다(해시 또는 random). 파티션 × 버킷 = tablet이고, tablet이 복제(shared-nothing)·캐시/스캔(shared-data)의 물리 단위다. 정렬 키는 tablet 안 데이터의 정렬 순서이고, 앞부분으로 prefix index가 만들어진다. 문서 기준 Latest-4.1.

## 그림으로 보기

```mermaid
flowchart TB
  T["테이블 orders"] --> P1["파티션 p20261122<br/>date_trunc day"]
  T --> P2["파티션 p20261123"]
  P1 --> B1["버킷 0 = tablet"]
  P1 --> B2["버킷 1 = tablet"]
  P2 --> B3["버킷 0 = tablet"]
  P2 --> B4["버킷 1 = tablet"]
  B1 --> S["tablet 안: 정렬 키 순 저장<br/>1024행 블록마다 prefix index 엔트리"]
```

## 1. 파티션 × 버킷 = tablet

**한 줄 정의**: 파티션 하나 × 버킷 N개 = tablet N개. "버킷 안 데이터 = tablet".

**비유**: 파티션 = 월별 서랍, 버킷 = 서랍 안 칸막이(손님 ID 해시).

**동작 원리**
- 파티션 30개 × 버킷 8개 = 240 tablet(복제본 제외).
- 파티션 = 삭제·TTL·교체 단위 + 조건으로 통째로 건너뛰기(pruning).
- 버킷 = 여러 노드/코어 병렬 처리 + 해시 키 등치 조건이면 bucket pruning + colocate join.

**함정**
- 38(=30+8)이 아니라 240.

**실무 연결**
- Iceberg partition spec(파티션) + Kafka 토픽 파티션(키 해시 분산 = 버킷). 파티션 pruning ≈ Iceberg manifest 파티션 필터 / Snowflake micro-partition pruning.

**내가 헷갈렸던 점**
- (없음) — "tablet이 뭔가?"는 S2 저녁에 질문(파티션×버킷 조각, Kafka 파티션 비유).

## 2. Expression partitioning (권장)

**한 줄 정의**: `PARTITION BY date_trunc('day', dt)` 같은 식으로 적재 때 행 값에서 파티션 이름을 계산하고, 없으면 자동 생성한다.

**비유**: 11/24 첫 행이 오면 "11/24 서랍"을 그 자리에서 만들어 넣는다.

**동작 원리**
- v3.0+(구 automatic partitioning). 문서: 대부분 권장, 향후 다른 방식 대체.
- 시간 함수식(date_trunc, time_slice) / 컬럼식(`PARTITION BY city`, v3.1+) / 복합 시간 함수·혼합(v3.4+).
- 적재가 실패해도 자동 생성된 파티션은 남는다.
- 쿼리는 원 컬럼(dt) 필터로 pruning.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `auto_partition_max_creation_number_per_load` | 4096 | 적재 1회당 자동 생성 최대 |

**함정**
- 처음 보는 날짜 → 에러가 아니라 자동 생성(에러는 range/dynamic).
- PK 테이블 지원 여부는 이 페이지에 명시 없음(PK + date_trunc 예시는 S3에서 다룸) — 문서 재확인 필요.

**실무 연결**
- Iceberg hidden partitioning(`days(ts)`)과 같은 감각. 늦게 도착한 CDC 이벤트도 파티션이 자동으로 생긴다.

**내가 헷갈렸던 점**
- "자동 생성" 문장 이해 못해 재설명 2회(11/23 첫 행 적재 장면 / 세 가지 식 = 파티션 이름 계산식 차이) → 이해. 이후 연속 정답으로 해제.

## 3. Range / List / Dynamic partitioning (Legacy)

**한 줄 정의**: 직접 범위나 값 목록을 정의하는 예전 방식. dynamic은 속성으로 미래 파티션을 미리 만들고 오래된 것을 지운다.

**비유**: 달력에 미리 칸을 그려 두는 방식 — 칸이 없는 날짜는 못 적는다.

**동작 원리**
- 문서 내비에 "(Legacy)" 표기. list는 v3.1+(국가·채널 등 다중 값).
- dynamic(`dynamic_partition.*`)은 주기적으로 미리 만들 뿐 → 파티션 없는 날짜 데이터는 적재 에러.

**함정**
- dynamic도 보존 기간 안 과거 파티션은 존재. 문제는 "파티션 없는 날짜"(늦은 CDC 등).
- 버킷엔 dynamic 개념이 없다.

**실무 연결**
- 신규 설계는 expression. 기존 테이블에서 늦게 온 Debezium 이벤트 적재 실패가 나면 이걸 의심.

**내가 헷갈렸던 점**
- "dynamic partitioning이 있는 건 아니지?" → 존재(Legacy), 신규는 expression.

## 4. 보관 기간 = 파티션 통째로 지우기

**한 줄 정의**: 날짜 파티션 + `partition_live_number = N`으로 최근 N개 파티션만 유지하고 오래된 것은 파티션 단위로 삭제한다.

**비유**: 오래된 서랍을 통째로 빼서 버린다(종이 한 장씩 지우지 않는다).

**동작 원리**
- 수동: `ALTER TABLE t DROP PARTITION p20260801;`
- `DELETE WHERE dt < ...`는 행 단위 삭제 흔적(Duplicate/Aggregate/Unique = delete 조건, PK = DelVector) → compaction이 치워야 함. 파티션 DROP은 메타데이터 수준이라 빠르고 깔끔.

**핵심 설정·기본값**

| 설정 | 버전 | 메모 |
|---|---|---|
| `partition_live_number` | (기록 없음) | 최근 N개 파티션 유지 |
| `partition_retention_condition` | v3.5+ | 조건식으로 보존 |

**함정**
- 보기의 `partition_ttl_days`, `dynamic_partition.keep` 같은 이름은 함정.

**실무 연결**
- Iceberg에서 파티션 경계에 딱 맞는 delete가 metadata-only delete인 것과 같은 원리. Snowflake에선 DELETE + 재클러스터링 비용이 드는 작업을 메타 작업으로 끝낸다.

**내가 헷갈렸던 점**
- 90일 보관 설계에서 수명 관리(파티션 통째 삭제) 누락 🔺.
- DROP PARTITION 이점은 맞혔으나 자동화 키 `partition_live_number` 누락 🔺(2회) → 11-24·11-27 정답으로 해제.

## 5. Hash bucketing과 버킷 수

**한 줄 정의**: `DISTRIBUTED BY HASH(col) BUCKETS n` — 같은 키는 같은 버킷. 키는 카디널리티 높고 고르게 분포해야 한다.

**비유**: Kafka 파티션 키 선택과 같은 고민.

**동작 원리**
- 등치 조건 bucket pruning, colocate join·bucket shuffle join 가능(S15).
- hash 버킷 수는 정적 → `ALTER TABLE ... BUCKETS n`으로 수동 변경.
- BUCKETS 생략 시 자동 버킷 수(v2.5.7+, 기능표는 v3.0+로 표기 — 문서 불일치).

**핵심 설정·기본값**

| 항목 | 권장 | 메모 |
|---|---|---|
| tablet(버킷) 크기 | 1~10GB | shared-data v4.1+는 10~50GB, 100GB 이하 |
| 버킷 수 | 파티션 원본 ÷ 약 10GB | 하루 100GB → 10 |
| 버킷 키 카디널리티 | BE 수 × 1000 이상 | |
| 버킷 컬럼 수 | 3개 이하 | |

**함정**
- 일 파티션에 `HASH(dt)` → 파티션 안 모든 행이 같은 dt → 한 버킷에 몰림.

**실무 연결**
- MSK 토픽에서 hot key가 한 파티션을 과부하시키는 것과 같은 병.

**내가 헷갈렸던 점**
- (없음)

## 6. Random bucketing

**한 줄 정의**: `DISTRIBUTED BY RANDOM` — 키 없이 고르게 분산. Duplicate Key 전용(v3.1+).

**비유**: 칸막이에 번호 없이 빈 칸부터 채운다.

**동작 원리**
- 잃는 것: bucket pruning, colocate join, bucket shuffle join, Colocation Group.
- `bucket_size` 속성(v3.2+)으로 파티션이 커지면 tablet 자동 분할.
- 좋은 hash 키가 없을 때 skew 없음·키 고민 불필요·자동 확장. 넓게 훑는 로그용.

**함정**
- PK + RANDOM → 생성 실패(PK는 같은 키가 같은 tablet에 있어야 대체 가능).

**실무 연결**
- 앱 이벤트 로그처럼 특정 키 등치 조회가 적고 전체 스캔 위주면 후보.

**내가 헷갈렸던 점**
- "random bucketing 이점 없지 않음?" → 조회 최적화 이점은 없고, 분산·운영 편의가 이점.
- PK + RANDOM 결과 모름 ❌ → 변형(random 가능 타입 = Duplicate) ✅.

## 7. 함정: small tablet 폭증과 버킷 skew

**한 줄 정의**: 너무 잘게 자르면 작은 tablet이 폭증하고, 분포가 쏠린 키로 나누면 몇 tablet만 거대해진다.

**비유**: 서랍을 너무 많이 만들면 서랍 관리가 일이 되고, 한 칸에만 몰아 넣으면 그 칸만 터진다.

**동작 원리**
- `date_trunc('hour', ts)` × BUCKETS 32 = 하루 768 tablet. 하루 500MB면 tablet당 1MB 미만 → 메타·스케줄·compaction 부담. 대안: 일 파티션 + 버킷 1~2(또는 자동).
- skew 증상: 같은 파티션 몇 tablet만 10배 → 그 스캔이 long tail. 확인 `SHOW TABLET FROM t PARTITION(p)`.
- 대응: 고르게 분포하는 고카디널리티 키 / 복합 키(최대 3) / Duplicate면 random(+`bucket_size`).

**함정**
- 같은 hot key로 BUCKETS만 늘리기 → 효과 없음(hot key는 여전히 한 버킷).

**실무 연결**
- Iceberg small files·snapshot 폭증과 같은 계열 문제.

**내가 헷갈렸던 점**
- (없음)

## 8. 정렬 키와 prefix index

**한 줄 정의**: tablet 안 데이터는 정렬 키 순으로 저장되고, 앞부분 최대 36바이트로 희소 인덱스(prefix/short key index)를 만든다.

**비유**: 사전의 각 페이지 상단 첫 단어 — 앞 글자를 알아야 페이지로 점프한다.

**동작 원리**
- `ORDER BY`: PK v3.0+, Duplicate/Aggregate/Unique v3.3+. ORDER BY와 DUPLICATE KEY를 같이 쓰면 DUPLICATE KEY 무시.
- 1024행마다 블록 하나, 블록 첫 행으로 인덱스 엔트리.
- 최대 36바이트·3필드, CHAR/VARCHAR/STRING은 한 번만·맨 끝에만(거기서 끊김).
- 컬럼 선택: 자주 거는 **등치 필터** 앞, 다음은 낮은 카디널리티 앞(압축). 첫 컬럼을 건너뛴 조건은 효과 없음.
- 확인: Query Profile `ShortKeyFilterRows`.

**함정**
- `(event_type VARCHAR(64), dt, user_id)` → event_type에서 끊겨 dt 조건 효과 적음.
- 일 파티션인데 `(dt, store_id)` → dt는 파티션 안에서 거의 상수라 블록을 못 좁힘. `(store_id, ts)`가 맞다.
- 정렬 키 `(event_time, user_id)`에서 `WHERE user_id = 123`만 → 거의 전체 스캔.

**실무 연결**
- Snowflake clustering key, Iceberg sort order(write.sort-order) + 파일 min/max 통계와 같은 역할.

**내가 헷갈렸던 점**
- 90일 주문 테이블 설계에서 정렬 키를 (날짜, store_id)로 답함 🔺 → 파티션이 날짜를 해결하므로 (store_id, ts). 이후 연속 정답으로 해제.

## 9. 보충: 임시 파티션과 데이터 압축 (12-05 저녁)

```mermaid
sequenceDiagram
    participant U as 사용자
    participant T as 테이블
    U->>T: ADD TEMPORARY PARTITION tp1 (p1과 같은 범위, 새 버킷 수 가능)
    U->>T: INSERT INTO ... TEMPORARY PARTITION (tp1) (쿼리는 계속 p1을 봄)
    U->>T: REPLACE PARTITION (p1) WITH TEMPORARY PARTITION (tp1)
    Note over T: 원자적 교체, 기존 p1은 삭제·복구 불가
```

| 항목 | 내용 |
|---|---|
| 임시 파티션 용도 | 파티션 원자적 덮어쓰기, 버킷 수 변경, 파티션 병합·분할 |
| 임시 파티션 규칙 | 파티션 컬럼은 원본과 같아야 함, 임시끼리 범위 겹치면 안 됨(정식과는 겹쳐도 됨) |
| REPLACE 옵션 | `strict_range`(기본 true: 범위 합집합이 같아야 함), `use_temp_partition_name`(기본 false: 1:1이면 원래 이름 유지) |
| 압축 알고리즘 | LZ4(기본)·ZSTD·zlib·Snappy, 압축률 zlib > ZSTD > LZ4 > Snappy, 권장 LZ4/ZSTD |
| 압축 변경 | `compression` 속성은 CREATE TABLE 때만 → 바꾸려면 새 테이블로 옮김 |

!!! tip "실무 비교"
    Iceberg는 `write.parquet.compression-codec`을 테이블 속성으로 바꾸면 이후 쓰는 파일부터 적용되지만, StarRocks 내부 테이블은 생성 시 고정. 임시 파티션 REPLACE는 Iceberg의 `overwrite`(파티션 단위 원자적 교체)와 비슷한 효과.

**내가 헷갈렸던 점**
- 12-05 저녁 Q11 모름: 기본 압축(LZ4)·변경 불가 → 변형(새 테이블로 옮김) ✅.
- 12-09 아침 Q12 ❌: ALTER로 바꾸면 "다음 compaction부터 적용"을 고름 — Iceberg(이후 쓰는 파일부터 적용) 감각과 혼동. StarRocks 문서: "only when creating the table, and you cannot change it afterwards". 변형 V3(새 테이블 + INSERT SELECT) ✅.

## 관련 노트

- [S3 테이블 타입](s03-table-types.md)
- [S5 데이터 타입과 인덱스](s05-types-indexes.md)
- [S6 테이블 설계 종합](s06-table-design.md)
- [S7 적재 개요](s07-loading.md)

## 출처
- https://docs.starrocks.io/docs/table_design/data_distribution/Temporary_partition/
- https://docs.starrocks.io/docs/table_design/data_compression/

- Data distribution: https://docs.starrocks.io/docs/table_design/data_distribution/
- Expression partitioning: https://docs.starrocks.io/docs/table_design/data_distribution/expression_partitioning/
- Bucketing best practices: https://docs.starrocks.io/docs/best_practices/bucketing/
- Prefix index·sort key: https://docs.starrocks.io/docs/table_design/indexes/Prefix_index_sort_key/
- Feature support (data distribution): https://docs.starrocks.io/docs/table_design/data_distribution/feature-support-data-distribution/
