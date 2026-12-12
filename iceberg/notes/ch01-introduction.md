# 1장 · 웨어하우스 → 레이크 → 레이크하우스, 테이블 포맷, Hive 한계

> 학습: I1 (2026-12-12 완료) · 자료: [I1 학습자료](../lessons/I01-warehouse-lake-lakehouse-table-format.md)

## 그림으로 보기

```mermaid
flowchart TB
  E["⑤ 컴퓨트 엔진<br/>Spark · Flink · Trino · Snowflake"]
  C["④ 카탈로그<br/>테이블 이름 → 현재 메타데이터 위치"]
  T["③ 테이블 포맷<br/>파일 목록 + 통계 + 스냅샷"]
  F["② 파일 포맷<br/>Parquet · ORC · Avro"]
  S["① 스토리지<br/>S3 · GCS · ADLS · HDFS"]
  E --> C --> T --> F --> S
```

## 개념

### 웨어하우스 · 레이크 · 레이크하우스
- **정의**: 웨어하우스 = OLAP용으로 정리한 닫힌 시스템 / 레이크 = 오브젝트 스토리지 + 오픈 파일 / 레이크하우스 = 레이크 위에 오픈 테이블 포맷으로 ACID·성능.
- **비유**: 호텔 뷔페 / 정리 안 된 창고 / 재고 장부를 들인 창고.

| | 웨어하우스 | 레이크 | 레이크하우스 |
|---|---|---|---|
| 비용·개방성 | 비쌈·닫힘(lock-in) | 쌈·열림 | 쌈·열림 |
| ACID | 있음 | 없음 | 있음(테이블 포맷) |
| 엔진 | 벤더 엔진만 | 여러 엔진 | 여러 엔진이 같은 테이블 공유 |

- **함정**: 웨어하우스의 문제는 성능이 아니라 비용·폐쇄성. 레이크에 ACID가 없는 건 Parquet 탓이 아니라 "현재 파일 목록을 원자적으로 바꾸는 장치(테이블 포맷)"가 없어서.

### OLAP 5가지 부품
| 부품 | 역할 |
|---|---|
| 스토리지 | 바이트 저장 |
| 파일 포맷 | 파일 하나의 내부 구조(열 배치·압축·파일 내 통계) |
| 테이블 포맷 | 여러 파일을 하나의 테이블로: 파일 목록·스키마·파티션·통계·스냅샷 |
| 카탈로그 | 테이블 이름 → 현재 메타데이터 위치(포인터만) |
| 컴퓨트 엔진 | 쿼리 계획·실행 |

- **함정**: Parquet footer 통계는 파일을 열어야 보임. 테이블 포맷은 파일별 통계를 메타데이터에 모아 **파일을 열지 않고** 건너뜀.

### Hive 테이블 포맷의 한계
- **정의**: 디렉터리 = 테이블, 하위 디렉터리 = 파티션, 위치는 Hive Metastore.
- **한계**: 원자적 교체 단위가 파티션뿐(파일 단위 원자 교체 불가 → 일반 테이블에서 행 수정은 보통 파티션 `INSERT OVERWRITE`; Hive ACID 테이블은 delta 디렉터리로 행 수준 변경 가능하나 ORC·Hive에 묶임), 여러 파티션 원자 갱신 불가, 동시 쓰기 불안전, 파일 목록 LIST O(n), 사용자가 파티션 컬럼을 알아야 함(`event_ts` 조건만으론 `event_month` 가지치기 안 됨), 낡은 통계, S3 prefix throttling.
- **함정**: 엔진(Hive) 문제가 아니라 테이블 포맷(디렉터리 기반 추적) 문제.

## 책(2024) → 현재
- 최신 릴리스 1.12.0, 스펙 v1~v3 완성·v4 개발 중. 스펙 Goals(O(1) 스캔 계획, 커밋된 스냅샷만 읽기, 숨은 파티셔닝)가 Hive 한계와 1:1 대응.

## 실무 연결
- 내 스택: S3(스토리지) · Parquet(파일) · Iceberg(테이블 포맷) · Glue/REST(카탈로그) · Snowflake·Spark·Flink(엔진). Kafka Connect Iceberg Sink의 분 단위 커밋 + 동시 조회는 파일 단위 추적·원자적 커밋이 전제.

## 내가 헷갈렸던 점
- (I1 자료 문제 8/8, 첫 복습 8/8 — 틀린 개념 없음)

## 복습 때 질문해서 더 본 것 (2026-12-12 저녁)
- **Hive 격리 수준**: 일반 Hive 테이블엔 트랜잭션이 없어 ANSI 격리 수준이 딱 맞지 않음. 실행 중 태스크 출력은 숨김 경로(`.hive-staging`·`_temporary`)라 대체로 안 보이지만, 커밋(삭제+이동, S3는 copy+delete)이 비원자적이라 반쯤 커밋된 상태·빈 파티션이 보이고, 파티션 간 일관성 없음, 긴 쿼리 중 파일 삭제로 실패 가능. 예외: 포인터 교체(`SET LOCATION`)는 파티션 하나만 원자적, `hive.support.concurrency` 락(기본 꺼짐, Spark·Trino 무시), Hive ACID는 스냅샷 격리. Iceberg: 읽기는 스냅샷 고정, 쓰기는 CAS + `write.*.isolation-level`(기본 serializable).
- **정정 — "행 몇 개 수정에도 파티션 전체 재작성"은 과장**: 파일만 직접 바꿀 수는 있지만 원자성이 없음, Hive ACID(transactional, ORC)는 delta/delete_delta로 행 수준 변경 가능. 정확한 요지는 "포맷이 보장하는 원자적 교체 단위가 파티션뿐".
- **계획 단계 LIST 비용**: Hive는 파일 목록이 어디에도 적혀 있지 않음 → 파티션마다 S3 LIST(한 번에 최대 1,000개) → 계획 비용 O(파티션 + 파일). 통계는 footer를 또 열어야 함. Iceberg는 manifest에 경로·파일별 통계가 있어 LIST 없이 manifest list 요약 → manifest 순으로 건너뜀(스펙 Goals "O(1) 원격 호출").
- **다중 파티션 원자성**: Hive Metastore는 파티션마다 위치 포인터가 따로 있음 → 하나는 원자적이지만 여러 개를 한 단위로 바꿀 장치가 없음 → 중간 상태가 보이고 실패하면 그대로 남음. Iceberg는 테이블당 포인터 하나(현재 metadata.json)를 CAS로 바꿔 스냅샷 단위로 커밋.
- **S3 throttling**: S3 한도는 접두사별(대략 PUT 3,500/s, GET 5,500/s, 초과 시 503 SlowDown). Hive는 "경로 = 파티션"이라 핫 파티션이 곧 핫 접두사. Iceberg는 경로를 manifest에 적으므로 `write.object-storage.enabled=true`로 해시 디렉터리를 앞에 붙여 분산(I10).

## 관련 노트 · 출처
- 다음: I2 Iceberg 아키텍처(파일 단위 추적)
- 책 1장 · <https://iceberg.apache.org/spec/> · <https://iceberg.apache.org/terms/>
