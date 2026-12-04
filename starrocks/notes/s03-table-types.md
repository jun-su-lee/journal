---
title: StarRocks 테이블 타입 개념 노트
unit: S3
learned: 2026-11-22
updated: 2026-12-05
---

# S3 테이블 타입

## 개요

테이블 타입은 "같은 키로 행이 또 들어오면 어떻게 되나"에 대한 답이다. Duplicate Key는 둘 다 보관, Aggregate는 합쳐서 한 행, Unique Key·Primary Key는 최신 행으로 대체한다. Unique는 **읽을 때** 병합(merge-on-read), PK는 **쓸 때** 정리(delete+insert)라서 PK가 읽기는 빠르고 쓰기·index 자원을 더 쓴다. 생성 후 타입 변경 불가(새 테이블 + INSERT INTO SELECT). 문서 기준 Latest-4.1.

## 그림으로 보기

```mermaid
flowchart TB
  IN["같은 키 k=1 두 번 적재<br/>값 10, 20"] --> D["Duplicate Key<br/>2행: 10, 20"]
  IN --> A["Aggregate SUM<br/>1행: 30"]
  IN --> U["Unique Key<br/>1행: 20<br/>읽을 때 최신 버전 선택"]
  IN --> P["Primary Key<br/>1행: 20<br/>쓸 때 옛 행 DelVector 표시"]
  P --> IDX["PK index<br/>키 → 행 위치"]
```

## 1. 큰 그림과 공통 규칙

**한 줄 정의**: 타입 = 같은 키 중복 처리 방식. 생성 시 지정 필수, 생성 후 변경 불가.

**비유**: Duplicate = Kafka 일반 토픽(append-only), Aggregate = 카운터판, Unique·PK = compacted topic(키별 최신값).

**동작 원리**
- 키(정렬 키) 컬럼은 다른 컬럼보다 앞에 정의.
- prefix index는 36바이트까지([S4](s04-partition-bucket-sortkey.md)).
- 타입 변경 = 새 테이블 + `INSERT INTO SELECT`. 중복 키 중 어느 행이 남을지는 보장 안 됨(INSERT SELECT 순서 비결정) → 미리 ROW_NUMBER로 정리.

**함정**
- "ALTER로 Duplicate → PK 변경" → 불가.

**실무 연결**
- Iceberg는 테이블 포맷 하나에 append/upsert를 다 하지만, StarRocks 내부 테이블은 생성 시 방식을 고정한다.

**내가 헷갈렸던 점**
- (없음)

## 2. Duplicate Key

**한 줄 정의**: 모든 행을 그대로 보관하는 append-only 테이블. 로그·이벤트 분석용.

**비유**: 영수증 상자 — 같은 손님 영수증도 다 넣어 둔다.

**동작 원리**
- `DUPLICATE KEY`는 중복 제거 키가 아니라 **정렬 키**. ORDER BY와 같이 쓰면 ORDER BY 우선(DUPLICATE KEY 무시).
- UNIQUE 제약 없음. random bucketing은 Duplicate Key만(v3.1+).
- 생략 시 기본(11-23 저녁 문서 확인): DISTRIBUTED BY 생략 → random(v3.1.0+), BUCKETS 생략 → 자동(v2.5.7+), ORDER BY/DUPLICATE KEY 생략 → 앞 3컬럼이 정렬 키.

**함정**
- 같은 키 두 번 적재 → 1행이 아니라 **2행**.

**실무 연결**
- Iceberg append 테이블 / Snowflake 일반 테이블과 같은 용도. 앱 이벤트 로그 → Duplicate.

**내가 헷갈렸던 점**
- (없음)

## 3. Aggregate

**한 줄 정의**: 키가 같으면 value 컬럼마다 지정한 집계 함수로 합쳐 한 행만 남긴다. 원본 상세 행은 사라진다.

**비유**: 가계부 월합계만 남기고 영수증은 버린다.

**동작 원리**
- 집계 함수: SUM, MAX, MIN, REPLACE, REPLACE_IF_NOT_NULL, HLL_UNION, BITMAP_UNION, PERCENTILE_UNION(v3.4+ generic aggregate states Beta).
- 집계 3단계: ① 적재 배치 안 ② 백그라운드 compaction ③ **쿼리 시 남은 모든 버전**에 각 컬럼의 집계 함수 적용.
- 예: cnt SUM, last_page REPLACE_IF_NOT_NULL. 배치1 (3,'A'), 배치2 (2,NULL) → compaction 전에도 쿼리 결과 (5,'A').
- REPLACE_IF_NOT_NULL로 일부 컬럼만 갱신하는 효과.
- DML DELETE는 **키 컬럼 조건만**(값 컬럼은 버전 합산 전이라 조건이 모호).

**함정**
- "쿼리 때는 최신 버전만 읽는다" → 그건 Unique. Aggregate는 전 버전 집계.
- `DELETE WHERE clicks > 100`(값 컬럼) → 실패.
- 원본 복원 불가 → "특정 유저 개별 클릭 시각 목록" 요청엔 못 답한다.

**실무 연결**
- dbt incremental로 미리 집계한 mart를 엔진이 자동 유지하는 것, Kafka Streams aggregate의 KTable과 비슷.
- 원본도 필요하면 Duplicate + MV(S16)가 정석.

**내가 헷갈렸던 점**
- "쿼리 때 집계하는 이유?" → "최신 버전을 쿼리?"라고 답해 ❌(Unique와 혼동). 재설명 후 변형·점심·저녁 연속 정답으로 해제.
- "전 버전"을 "이전/직전 버전"으로 읽음 → 全 버전(남은 모든 버전).
- Aggregate DELETE를 값 컬럼 조건으로 "정상 삭제" 선택 ❌ → 키 컬럼만.

## 4. Unique Key

**한 줄 정의**: value가 모두 REPLACE인 Aggregate의 특수형. 같은 키는 최신 행만 보인다(merge-on-read).

**비유**: 메모를 계속 덧붙여 두고, 읽을 때마다 가장 최근 메모를 찾아본다.

**동작 원리**
- 적재 배치마다 버전 생성 → 쿼리 때 키별 최대 버전 행 선택.
- 버전이 많으면 쿼리 느림 → 적재 주기 1초보다 1분.
- 부분 컬럼 업데이트 불가(전 컬럼). 문서: "Primary Key 테이블로 점차 대체 중".
- 값 컬럼 조건은 병합 전에 미리 걸기 어려워 pushdown 제약.

**함정**
- 1초마다 소량 적재 → 점점 느려짐. 원인은 PK index 메모리가 아니라 버전 병합 비용.

**실무 연결**
- Iceberg MoR(equality delete)과 같은 트레이드오프: 쓰기는 싸고 읽기가 비싸다.

**내가 헷갈렸던 점**
- (없음)

## 5. Primary Key

**한 줄 정의**: 커밋 시 PK index로 옛 행을 DelVector에 삭제 표시하고 새 행을 insert(delete+insert, merge-on-write) → 읽을 때 병합이 없다.

**비유**: 장부를 고칠 때 바로 옛 줄에 줄을 긋고 새 줄을 쓴다. 읽는 사람은 줄 안 그어진 줄만 본다.

**동작 원리**
- 읽기 때 merge 불필요 → 조건·인덱스 pushdown, 문서상 Unique 대비 3~10배 쿼리 성능.
- 대가: 쓰기(커밋)마다 PK index 조회·갱신 + DelVector 기록, index의 메모리/디스크 사용(키 수·길이에 비례).
- 적재 시 `__op`: **0 = upsert, 1 = delete**. partial update 지원, DML UPDATE는 PK만([S10](s10-pk-cdc-transform.md)).
- 정렬 키는 v3.0부터 `ORDER BY`로 PK와 분리 → `ALTER TABLE ... ORDER BY`로 변경 가능(PK 자체는 변경 불가).
- shared-data PK 지원은 v3.1부터.

**핵심 설정·기본값**

| 항목 | 값 | 메모 |
|---|---|---|
| PK 제약 | UNIQUE + NOT NULL, 다른 컬럼보다 앞 | |
| 파티션·버킷 컬럼 | **PK에 포함 필수** | 같은 키 → 같은 tablet |
| PK 타입 | 정수/BOOLEAN/문자열/DATE/DATETIME | DECIMAL 불가 |
| PK 인코딩 길이 | 기본 최대 128바이트 | |
| 버킷팅 | HASH만 | RANDOM 불가 |
| `enable_persistent_index` | 기본 true | index 대부분을 디스크에 |
| `persistent_index_type` | shared-data: `CLOUD_NATIVE`(v3.3.2+) | shared-data 로컬은 v3.1.4+ |

**함정**
- `PRIMARY KEY(order_id)` + `PARTITION BY date_trunc('day', dt)` → 생성 실패(dt 미포함). 버킷 컬럼 user_id 미포함도 실패.
- `PRIMARY KEY` + `DISTRIBUTED BY RANDOM` → 생성 실패.
- "삭제 마커 행을 insert" → 아니라 DelVector에 표시.

**실무 연결**
- MySQL/MongoDB → Debezium → MSK CDC로 최신 상태 테이블을 만들면 PK가 정석. Debezium op c/u → `__op=0`, d → `__op=1`.
- 초당 수만 upsert·키 수억이면 PK index 크기·메모리·쓰기 지연을 모니터링.

**내가 헷갈렸던 점**
- PK의 대가에서 index 자원(메모리/디스크)을 두 번 연속 누락 🔺, 설정 이름 누락 🔺, `enable_persistence_index`로 철자 틀림 → 정답 `enable_persistent_index`. 이후 객관식 연속 정답으로 해제.
- "파티션·버킷 컬럼은 PK 포함" 재설명 1회(compacted topic 비유) → 이해.
- PK + RANDOM 모름 ❌ → random은 Duplicate 전용.
- `__op` delete 값을 0으로 골라 ❌(11-25) → 1. 12-05 연속 정답으로 해제.
- PK index 저장 위치: 메모리 + 로컬 디스크(persistent), shared-data는 CLOUD_NATIVE. 커밋 때 index도 갱신(위치 갱신·신규 추가·삭제 시 제거).

## 6. 선택 기준

**한 줄 정의**: 원본 필요·append → Duplicate, 합계만 → Aggregate, 갱신·삭제·CDC → Primary Key.

**비유**: 영수증 상자 / 합계판 / 최신 장부.

**동작 원리**

| 요구 | 선택 | 메모 |
|---|---|---|
| 원본 다 필요, append-only | Duplicate | 합계 속도는 MV로 |
| 지표 합계만, 원본 불필요 | Aggregate | 원본 복원 불가 |
| upsert·delete·CDC·부분 업데이트 | Primary Key | Unique보다 PK 우선 |
| 신규 설계에서 Unique | 비권장 | PK로 대체 중 |

**함정**
- 대시보드는 일별 합계만 보지만 분기마다 감사팀이 원본 요구 → Aggregate가 아니라 Duplicate + MV.

**실무 연결**
- 이벤트 → Duplicate, Debezium CDC 테이블 → PK. Snowflake에선 MERGE로 처리하던 일을 PK가 적재 시점에 한다.

**내가 헷갈렸던 점**
- (없음)

## 관련 노트

- [S4 파티셔닝·버킷팅·정렬 키](s04-partition-bucket-sortkey.md)
- [S6 테이블 설계 종합](s06-table-design.md)
- [S10 PK 테이블로 CDC](s10-pk-cdc-transform.md)
- [S11 CDC 생태계·트랜잭션](s11-cdc-ecosystem-transaction.md)

## 출처

- Table types: https://docs.starrocks.io/docs/table_design/table_types/
- Aggregate table: https://docs.starrocks.io/docs/table_design/table_types/aggregate_table/
- Unique Key table: https://docs.starrocks.io/docs/table_design/table_types/unique_key_table.md
- Primary Key table: https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- Table capabilities: https://docs.starrocks.io/docs/table_design/table_types/table_capabilities/
- Load to Primary Key tables: https://docs.starrocks.io/docs/loading/Load_to_Primary_Key_tables.md
