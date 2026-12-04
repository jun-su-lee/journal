---
title: StarRocks 테이블 설계 종합 개념 노트
unit: S6
learned: 2026-11-25
updated: 2026-12-05
---

# S6 테이블 설계 종합

## 개요

S3~S5를 하나의 질문 순서로 엮는다: 데이터가 어떻게 바뀌나(타입) → 얼마나 보관하고 어떤 시간 범위로 읽나(파티션) → 어떻게 나눠 병렬 처리하나(버킷) → 가장 자주 거는 필터(정렬 키) → 그래도 남는 필터(인덱스). 앞 단계일수록 바꾸기 어렵다(타입·PK는 재생성, 단 PK 테이블 정렬 키는 ALTER 가능). 수치는 11-25 점심에 4.1 문서로 확인한 값만 적는다.

## 그림으로 보기

```mermaid
flowchart LR
  S1["1. 데이터 변화<br/>append / 집계 / 갱신"] --> T["테이블 타입"]
  S2["2. 보관·시간 범위"] --> P["파티션<br/>날짜 expression"]
  S3["3. 분산·병렬"] --> B["버킷<br/>hash 또는 random"]
  S4["4. 가장 잦은 필터"] --> K["정렬 키<br/>등치 컬럼 먼저"]
  S5["5. 남는 필터"] --> I["인덱스<br/>bloom / bitmap / N-gram"]
  T --> P --> B --> K --> I
```

## 1. 설계 5단계 질문 순서

**한 줄 정의**: 타입 → 파티션 → 버킷 → 정렬 키 → 인덱스. 앞일수록 되돌리기 어렵다.

**비유**: 집 짓기 — 용도(주거/상가) → 층 나누기 → 방 나누기 → 가구 배치 → 표지판.

**동작 원리**

| 단계 | 질문 | 결정 | 나중에 바꾸기 |
|---|---|---|---|
| 1 | 데이터가 어떻게 바뀌나 | 테이블 타입 | 불가(새 테이블 + INSERT SELECT) |
| 2 | 보관 기간·읽는 시간 범위 | 파티션 | 어려움 |
| 3 | 병렬·분산 | 버킷 | hash 버킷 수는 `ALTER ... BUCKETS` |
| 4 | 가장 잦은 필터 | 정렬 키 | PK 테이블은 `ALTER TABLE ... ORDER BY` 가능 |
| 5 | 남는 필터 | 인덱스 | 추가·삭제 가능(비용 있음) |

**함정**
- "정렬 키는 사실상 재생성" → PK 테이블은 v3.0+ ORDER BY 분리로 ALTER 가능(PK 자체는 불가).

**실무 연결**
- Iceberg는 partition spec·sort order를 나중에 진화시킬 수 있지만, StarRocks 내부 테이블은 타입·키가 생성 시 고정에 가깝다.

**내가 헷갈렸던 점**
- 11-25 아침 노트의 "타입·키는 사실상 재생성" 설명이 점심에 문서로 정정됨 → PK 정렬 키는 ALTER 가능.

## 2. 문서로 확인한 설계 수치 (11-25 점심, 4.1)

**한 줄 정의**: 설계 판단에 쓰는 숫자 모음.

**비유**: 건축 법규표.

**핵심 설정·기본값**

| 항목 | 값 |
|---|---|
| 버킷(tablet) 크기 | 1~10GB (shared-data v4.1+ 10~50GB, 최대 100GB) |
| 버킷 수 | 파티션 원본 ÷ 약 10GB |
| 버킷 키 카디널리티 | BE 수 × 1000 이상 |
| random 버킷 | v3.1+, Duplicate Key만 |
| 자동 BUCKETS | v2.5.7(기능표는 v3.0+ — 문서 불일치) |
| PK 정렬 키 분리 | v3.0+, ALTER ORDER BY 가능 |
| PK 길이·타입 | 최대 128바이트, DECIMAL 불가 |
| PK 포함 필수 | 파티션·버킷 컬럼 |
| `__op` | 0 = upsert, 1 = delete |
| persistent index | 기본 true, shared-data 로컬 v3.1.4+ / CLOUD_NATIVE v3.3.2+ |
| 보관 | `partition_live_number`, v3.5+ `partition_retention_condition` |

**함정**
- 하루 200MB 테이블에 일 파티션 + BUCKETS 64 → tablet이 매우 작고 많음.

**실무 연결**
- 하루 Debezium 이벤트 볼륨을 먼저 재고 버킷 수를 정한다.

**내가 헷갈렸던 점**
- (없음)

## 3. 케이스 A: CDC 예약 테이블

**한 줄 정의**: MySQL 예약 테이블(Debezium CDC, 상태 UPDATE·DELETE 잦음, 병원별 조회) → Primary Key 테이블.

**비유**: 항상 최신 상태만 보여 주는 예약판.

**동작 원리**
- 흐름: MySQL → Debezium → MSK → Routine Load([S8](s08-routine-load.md)) → PK 테이블.
- PK = reservation_id. 작은 dimension성 테이블이면 파티션 불필요. 버킷 HASH(reservation_id).
- `WHERE hospital_id = ?` 조회가 대부분 → `ORDER BY (hospital_id)`로 정렬 키를 PK와 별도 지정.
- 무거운 PK(긴 문자열 여러 개) → PK index 메모리 부담(`enable_persistent_index`).

**함정**
- PK를 hospital_id로 바꾸기(불가·의미 오류), hospital_id로 파티션 수천 개(small tablet) → 둘 다 오답.
- 날짜 파티션을 쓰면 dt가 PK에 들어가야 한다.

**실무 연결**
- Snowflake에선 스트림 + MERGE로 최신화하던 테이블을 PK 테이블이 적재 시점에 해결.

**내가 헷갈렸던 점**
- (없음)

## 4. 케이스 B: 앱 이벤트 로그

**한 줄 정의**: 하루 수억 행·90일 보관·`dt + user_id` 조회·request_id 단건 조회 → Duplicate Key + 일 파티션.

**비유**: 날짜별 서랍에 쌓이는 영수증, 오래된 서랍은 통째로 폐기.

**동작 원리**
- 타입: Duplicate Key.
- 파티션: `date_trunc('day', event_time)` + `partition_live_number`로 보관.
- 버킷: HASH(user_id)(분포가 고르면) 또는 random.
- 정렬 키: (user_id, event_time) — 등치 컬럼 먼저.
- request_id 단건 → bloom filter.

**함정**
- `DISTRIBUTED BY HASH(dt)` + 일 파티션 → 한 버킷에 몰림.
- 정렬 키 (dt, store_id) + `WHERE user_id = ?` → user_id가 흩어져 ZoneMap skip 불가.

**실무 연결**
- 주문 로그(일 1억, 최근 7일, `WHERE shop_id = ?`) → 일 파티션(order_date) + 정렬 키 앞 shop_id. Iceberg에서 `days(ts)` 파티션 + sort order(shop_id)를 주는 것과 같은 설계.

**내가 헷갈렸던 점**
- ZoneMap 처방(bloom)은 맞혔지만 "user_id 흩어짐 → min~max 넓음" 메커니즘 누락 🔺 → 블록별 min~max 표로 재설명.

## 5. 설계 확인 방법

**한 줄 정의**: 만든 뒤 의도대로 됐는지 SHOW·EXPLAIN으로 확인한다.

**비유**: 준공 검사.

**동작 원리**

| 명령 | 보는 것 |
|---|---|
| `SHOW CREATE TABLE t` | 타입·키·속성 |
| `SHOW PARTITIONS FROM t` | 파티션 수·행 수·크기 |
| `SHOW TABLET FROM t` | tablet 수·크기 → small tablet / skew |
| `EXPLAIN SELECT ... WHERE dt = ...` | `partitions=1/90` 같은 pruning 표시 |
| Query Profile | `ShortKeyFilterRows` 등 인덱스 효과 |

**함정**
- 결과가 맞는다고 설계가 맞는 건 아니다 — pruning 여부는 EXPLAIN으로 본다.

**실무 연결**
- Snowflake Query Profile의 partitions scanned/total과 같은 확인.

**내가 헷갈렸던 점**
- (없음)

## 6. 함정 모음

**한 줄 정의**: 설계 리뷰 체크리스트.

**비유**: 건축 하자 목록.

**동작 원리**

| 함정 | 결과 | 대응 |
|---|---|---|
| 시간 파티션 × 큰 버킷 수 | small tablet 폭증 | 일 파티션, 버킷 줄이기/자동 |
| 버킷 키에 dt·저카디널리티 | skew | 고카디널리티 키, random |
| 무거운 PK | PK index 메모리 | 짧은 키, `enable_persistent_index` |
| 날짜를 VARCHAR로 | 파티션 식·ZoneMap 의미 상실 | DATE/DATETIME |
| PK에 파티션·버킷 컬럼 누락 | 생성 실패 | 같은 키 → 같은 tablet 보장 |

**함정**
- PK에 파티션·버킷 컬럼이 필요한 이유는 "저장 공간"·"정렬 키 때문"이 아니라 **키 유일성 확인이 tablet 단위**라서.

**실무 연결**
- Kafka에서 같은 key가 같은 partition에 가야 compaction·순서가 보장되는 것과 같은 이유.

**내가 헷갈렸던 점**
- 11-25 저녁 `__op` delete를 0으로 골라 ❌ → 1(12-05 해제).
- 보관 키 이름 까먹음 🔺(이점은 DelVector 대신 메타 drop으로 정답).
- 같은 회차에 Stream Load `--location-trusted` 이유(curl이 리다이렉트된 호스트에 인증을 떼는 것) 누락 🔺 → [S2](s02-deployment.md) 7절.

## 관련 노트

- [S3 테이블 타입](s03-table-types.md)
- [S4 파티셔닝·버킷팅·정렬 키](s04-partition-bucket-sortkey.md)
- [S5 데이터 타입과 인덱스](s05-types-indexes.md)
- [S8 Routine Load](s08-routine-load.md)
- [S10 PK 테이블로 CDC](s10-pk-cdc-transform.md)

## 출처

- Primary Key table: https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- Table capabilities: https://docs.starrocks.io/docs/table_design/table_types/table_capabilities/
- Data distribution: https://docs.starrocks.io/docs/table_design/data_distribution/Data_distribution/
- Expression partitioning: https://docs.starrocks.io/docs/table_design/data_distribution/expression_partitioning/
- Feature support (data distribution): https://docs.starrocks.io/docs/table_design/data_distribution/feature-support-data-distribution/
- Bucketing best practices: https://docs.starrocks.io/docs/best_practices/bucketing/
- Prefix index·sort key: https://docs.starrocks.io/docs/table_design/indexes/Prefix_index_sort_key/
- Bloom filter index: https://docs.starrocks.io/docs/table_design/indexes/Bloomfilter_index/
- Bitmap index: https://docs.starrocks.io/docs/table_design/indexes/Bitmap_index.md
- Stream Load: https://docs.starrocks.io/docs/loading/StreamLoad/
