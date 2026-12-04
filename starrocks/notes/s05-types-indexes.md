---
title: StarRocks 데이터 타입과 인덱스 개념 노트
unit: S5
learned: 2026-11-24
updated: 2026-12-05
---

# S5 데이터 타입과 인덱스

## 개요

인덱스는 "읽지 않아도 되는 블록을 미리 걸러내는 장치"다. 자동으로 만들어지는 것(prefix index, ZoneMap)과 수동으로 거는 것(Bloom filter, Bitmap, N-gram bloom filter, 전문 역인덱스 GIN)이 있다. 어떤 인덱스든 적재 시 생성 비용·저장 공간이 대가이므로 실제 쿼리 패턴 기준으로만 건다. 타입 선택(날짜를 DATE로 등)이 인덱스·파티션 효과를 좌우한다. 일부 세부(Bloom filter 기본값·지원 범위, GIN의 shared-data 지원)는 문서 조회 실패로 재확인이 필요하다.

## 그림으로 보기

```mermaid
flowchart TB
  Q["필터 조건"] --> A{"어떤 조건?"}
  A -- "정렬 키 앞 컬럼" --> PFX["prefix index<br/>자동"]
  A -- "범위, 값이 모여 있는 컬럼" --> ZM["ZoneMap<br/>자동 min/max"]
  A -- "고카디널리티 = / IN" --> BF["Bloom filter<br/>bloom_filter_columns"]
  A -- "다중 조건 결합, 999/1000 이상 걸러냄" --> BM["Bitmap<br/>USING BITMAP"]
  A -- "LIKE '%kw%'" --> NG["N-gram BF<br/>USING NGRAMBF"]
  A -- "전문 검색 MATCH" --> GIN["역인덱스<br/>USING GIN"]
```

## 1. 설계에 영향 주는 데이터 타입

**한 줄 정의**: 날짜는 DATE/DATETIME, 자주 쓰는 JSON 필드는 컬럼으로 펼친다.

**비유**: 날짜를 글자로 적으면 달력 기능을 못 쓴다.

**동작 원리**
- 날짜를 VARCHAR로 → 범위 pruning·ZoneMap이 날짜 의미로 못 쓰이고, 파티션 식에 변환이 필요.
- VARCHAR 최대 1048576 bytes(v2.1+), STRING = VARCHAR(65533) 별칭.
- JSON(v2.2+) vs 자주 쓰는 필드는 컬럼으로(정렬 키·인덱스·통계 활용). ARRAY/MAP/STRUCT는 S19.
- BITMAP/HLL: Aggregate 테이블에서 정확/근사 distinct용(S20).

**함정**
- "VARCHAR 날짜는 저장 공간만 조금 늘어날 뿐" → 틀림.

**실무 연결**
- MongoDB → Debezium 문서는 JSON 덩어리로 오기 쉽다. 필터 컬럼은 적재 시 펼친다([S10](s10-pk-cdc-transform.md) 변환).

**내가 헷갈렸던 점**
- (없음)

## 2. ZoneMap (자동)

**한 줄 정의**: 세그먼트/페이지마다 컬럼 min/max를 자동 기록 → 조건이 [min, max] 밖이면 블록 skip.

**비유**: 상자 겉면에 "1번~100번" 라벨. 값이 흩어져 있으면 모든 상자 라벨이 "1~10000"이 돼 쓸모없다.

**동작 원리**
- 데이터가 그 컬럼 기준으로 **모여 있어야**(정렬 키, 시간순 적재) 효과.
- 시간순 적재된 `created_at` 범위 → 블록별 범위가 좁아 잘 걸러짐.
- `user_id`가 블록마다 흩어짐 → 각 블록 min~max가 넓어 거의 모든 블록에 값이 포함 → skip 불가.
- 처방: 정렬 키 앞쪽에 두기, 단건 등치면 bloom filter 보조.
- 정렬 키 앞자리 컬럼은 ZoneMap 범위가 좁아지고 prefix index도 쓸 수 있어 둘 다 살아난다.
- Profile: `ZoneMapIndexFilterRows`.

**함정**
- 원인은 **카디널리티가 아니라 정렬·분포**. "고카디널리티면 ZoneMap이 안 만들어짐"·"등치 미지원"은 틀림.

**실무 연결**
- Parquet row group 통계·Iceberg 파일 min/max·Snowflake micro-partition pruning과 같은 원리.

**내가 헷갈렸던 점**
- "군집화 안 되면 pruning 불가"는 맞혔지만 원인을 카디널리티로 말하고 min~max가 넓어지는 메커니즘·처방 누락 🔺(2회) → 블록별 min~max 표로 재설명 1회 → 11-25·11-27 정답으로 해제.
- "ZoneMap과 prefix index가 둘 다 살아난다?" → 정렬 키 앞자리면 둘 다 효과.

## 3. Bloom filter index (수동)

**한 줄 정의**: 블록마다 "이 값이 없다"를 확실히 말해 주는 확률적 인덱스. 고카디널리티 `=`/`IN`용.

**비유**: 출입 명단 — "명단에 없음"은 확실, "있을 수도"는 직접 확인해야 한다.

**동작 원리**
- false negative 없음. 오탐이면 블록을 읽고 실제 조건으로 다시 걸러 **결과는 정확**, 읽기 비용만.
- 범위 조건엔 무용. Profile `BloomFilterFilterRows`.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `bloom_filter_columns` | - | 테이블 속성, 예 `"user_id,request_id"` |
| `bloom_filter_fpp` | 0.05 (수업 설명 기준) | 기본값·지원 테이블·연산자는 문서 재확인 필요 |

**함정**
- "오탐이면 결과에 틀린 행이 섞인다" → 틀림.

**실무 연결**
- 로그에서 `request_id = 'uuid'` 단건 조회. Iceberg/Parquet bloom filter(`write.parquet.bloom-filter-enabled.column.*`)와 같은 개념.

**내가 헷갈렸던 점**
- (없음)

## 4. Bitmap index (수동)

**한 줄 정의**: 값마다 "이 값이 있는 행 번호" 비트맵 → 비트 연산으로 필터·조건 결합.

**비유**: 도서관 색인 카드 — 카드끼리 겹쳐(AND) 대면 해당 책만 남는다.

**동작 원리** (11-24 문서 확인으로 정정된 내용)
- 적합: 고카디널리티 컬럼, 또는 저카디널리티 컬럼 **여러 개 조합** 필터. 데이터의 999/1000 이상을 걸러낼 때 효과. 저카디널리티 단일 컬럼은 부적합.
- 가속: `=`, `[NOT] IN`, `>`, `>=`, `<`, `<=`, `IS NULL`. 가속 안 됨: `!=`, `[NOT] LIKE`.
- 적응형: (필터 값 개수 / 컬럼 카디널리티) < `bitmap_max_filter_ratio`/1000일 때만 사용.
- PK·Duplicate Key 테이블은 모든 컬럼, Aggregate·Unique Key는 key 컬럼만.
- 생성은 비동기(`SHOW ALTER TABLE COLUMN`), Profile `BitmapIndexFilterRows`.

**핵심 설정·기본값**

| 설정 | 위치 | 기본값 | 범위 |
|---|---|---|---|
| `bitmap_max_filter_ratio` | be.conf | 1 | 1~1000 |

**함정**
- `LIKE '%seoul%'`, `!=`는 가속 안 됨.
- shared-data 지원·버전은 페이지에 없음 → 문서 재확인 필요.

**실무 연결**
- `status = 'REFUND' AND app = ?`처럼 걸러내는 비율이 매우 큰 다중 조건.

**내가 헷갈렸던 점**
- 처음 수업에서 "등치/IN 위주, 저카디널리티용"으로 설명 → 문서로 정정(범위·IS NULL도 가속, 고카디널리티 또는 조합).
- "다시 쉽게" 재설명 2회(도서관 카드, 창고 비유). "1/1000 이하일 때만 이득? 아니라매" → 999/1000 걸러냄 = 1/1000 이하만 통과, 같은 말.

## 5. N-gram bloom filter (수동)

**한 줄 정의**: 문자열을 n글자 조각으로 쪼개 bloom에 넣어 `LIKE '%kw%'` 중간 일치를 가속(v3.2+).

**비유**: 책마다 "들어 있는 4글자 조각 목록" — 검색어 조각이 없는 책은 펼치지 않는다.

**동작 원리**
- `USING NGRAMBF ("gram_num"="4", "bloom_filter_fpp"="0.05")`.
- 검색어 길이 ≥ gram_num이어야 함. `ngram_search`(유사도)도 가속.
- 중간 일치는 prefix·ZoneMap·일반 bloom 모두 무력.

**함정**
- `LIKE '%무선 이어폰%'`에 name을 정렬 키 앞에 두는 것은 효과 없음.

**실무 연결**
- Snowflake Search Optimization Service의 substring 검색과 비슷한 자리.

**내가 헷갈렸던 점**
- (없음)

## 6. 전문 역인덱스 GIN (수동)

**한 줄 정의**: 토큰 → 행 목록 역인덱스로 MATCH 검색(`USING GIN`, v3.3+).

**비유**: 책 뒤의 찾아보기(색인).

**동작 원리**
- Elasticsearch 역인덱스와 같은 구조.
- shared-data 지원 버전은 문서 재확인 필요.

**함정**
- 세부 제약은 수업에서 깊게 다루지 않았다(저녁 보충 목록).

**실무 연결**
- 로그 메시지 검색을 ES 대신 StarRocks에서 일부 처리할 때 후보.

**내가 헷갈렸던 점**
- (없음)

## 7. 인덱스 비용과 확인 방법

**한 줄 정의**: 인덱스마다 적재 시 생성 비용 + 저장 공간. "다 걸자"는 답이 아니다.

**비유**: 색인 카드를 모든 단어에 만들면 책보다 카드가 두꺼워진다.

**동작 원리**
- 확인: `SHOW INDEX FROM t;`, `SHOW CREATE TABLE`(bloom 속성).
- Query Profile 지표: `ShortKeyFilterRows`, `ZoneMapIndexFilterRows`, `BloomFilterFilterRows`, `BitmapIndexFilterRows`.

**함정**
- 범위 조건이나 대부분 행이 통과하는 필터엔 bloom·bitmap 효과 없음.

**실무 연결**
- 대시보드 쿼리 상위 N개 패턴을 먼저 뽑고 그 필터에만 건다.

**내가 헷갈렸던 점**
- (없음)

## 관련 노트

- [S4 파티셔닝·버킷팅·정렬 키](s04-partition-bucket-sortkey.md)
- [S6 테이블 설계 종합](s06-table-design.md)
- [S3 테이블 타입](s03-table-types.md)

## 출처

- Indexes overview: https://docs.starrocks.io/docs/table_design/indexes/indexes_overview/
- Bloom filter index: https://docs.starrocks.io/docs/table_design/indexes/Bloomfilter_index/
- Bitmap index: https://docs.starrocks.io/docs/table_design/indexes/Bitmap_index.md
- N-gram bloom filter: https://docs.starrocks.io/docs/table_design/indexes/Ngram_Bloom_Filter_Index/
- Inverted index: https://docs.starrocks.io/docs/table_design/indexes/inverted_index/
- Data types: https://docs.starrocks.io/docs/sql-reference/data-types/
- Prefix index·sort key: https://docs.starrocks.io/docs/table_design/indexes/Prefix_index_sort_key/
