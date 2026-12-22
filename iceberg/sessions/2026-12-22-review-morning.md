# 2026-12-22 아침 · 복습만 (밀린 복습 4개) + I5 미완료 자료 문제

- 0-1 복습 판정(build_site.schedule 기준, 12-22): 밀린 복습 4개 — I1 +7(12-19), I2 +7(12-20), I3 +3(12-19, 약점 겹침), I4 +3(12-19). 4개 이상 → 새 학습자료 없음, next_unit=I5 유지.
- 0-2: pending_lesson = I5(문항 8개, answered 없음, 12-17부터 미참여) → 새 자료 없이 같은 링크 재전송, 복습 블록 뒤에 남은 자료 문제.
- 학습자료: https://jun-su-lee.github.io/journal/iceberg/lessons/I05-write-lifecycle-commit/
- 12-21 아침·저녁 회차 미참여(12-17부터 연속 미참여) → 12-21 아침 문제를 그대로 다시 냄. 새 학습자료가 없는 날이라 영상·그림카드(tutor_rules 2026-12-22) 대상 아님.
- 사용자 요청(12-22 아침 "둘 다 만들어")으로 I5 영상·그림카드를 만듦: 🎬 https://claude.ai/artifact/AEmWv7aPg8xWTZVwjhLzgg (44초, 8장면) · 🃏 https://claude.ai/artifact/EKtVFw8daEq2ANHusTKX6s (11장). 학습자료 맨 위에 링크.
- 팝업 묶음: [Q1~Q4 복습] → [Q5~Q8 복습] → 채점·변형 → [Q9~Q12 자료] → [Q13~Q16 자료] → 채점·변형

## 문제 (팝업 question 본문에 보기 전문 포함, label은 "기호) 요약")

### 묶음 ① 복습 (8문제, 밀린 것·약점 우선)



| # | 구분·난이도 근거 | 문제 | 보기 | 정답 |
|---|---|---|---|---|
| Q1 | 복습 I3 · 약점(≤/<)·밀림 · 객관식 | seq 5에 data-p(id=3 행 포함) 커밋. seq 6 한 커밋에서 equality delete(id=3)와 새 data-q(id=3 새 행)를 함께 커밋(upsert). 현재 스냅샷을 읽으면? | A) data-p의 id=3만 지워지고 data-q의 id=3은 남음 B) 두 id=3 모두 지워짐 C) 두 id=3 모두 남음 | A |
| Q2 | 복습 I3 · 약점(≤/<)·밀림 · 객관식 | seq 7 한 커밋에서 data-r.parquet를 쓰고, 같은 커밋에 data-r의 3번 행을 가리키는 position delete(또는 DV)도 썼다. 읽을 때 3번 행은? | A) 지워짐 — position/DV는 데이터 seq ≤ 삭제 seq면 적용 B) 남음 — 같은 커밋 삭제는 적용 안 됨 C) 다음 커밋부터 지워짐 | A |
| Q3 | 복습 I3 · 밀림(복습 2회) · 객관식 | Kafka Connect Iceberg Sink가 CDC upsert를 할 때, 기존 행의 파일·위치를 모른 채 "id=7인 행은 지워라"만 기록한다. 이때 쓰는 삭제 파일은? | A) position delete B) equality delete C) deletion vector(DV) | B |
| Q4 | 복습 I1 · 밀림(+7, 12-19), 복습 3회·연속 정답 · 면접형(고르거나 직접 입력) | Hive 테이블의 한 파티션에 두 잡이 동시에 INSERT OVERWRITE를 하자 읽는 쪽이 일부 파일만 보이거나 결과가 섞였다. 근본 원인은? | A) 테이블 상태를 "디렉터리 안 파일들"로 정의해서, 파일 집합을 한 번에 바꾸는 원자적 단위가 없다(디렉터리 listing·메타스토어 갱신이 따로 논다) B) Parquet 압축 코덱 문제 C) 메타스토어 DB 성능 부족 | A |
| Q5 | 복습 I4 · 밀림(복습 1회) · 객관식 | metadata.json의 `current-snapshot-id`가 가리키는 스냅샷 항목에 적힌 파일 경로는? | A) manifest list 경로 하나(`manifest-list`) B) 그 스냅샷의 모든 데이터 파일 경로 C) 매니페스트 경로 목록 | A |
| Q6 | 복습 I4 · 밀림(복습 1회) · 객관식 | S1에서 a.parquet가 ADDED로 들어간 manifest를, S3 커밋이 다른 manifest와 합쳐(merge) 새로 썼다. a.parquet는 아직 테이블에 있다. 새 manifest에서 a.parquet의 status는? | A) ADDED(1) B) EXISTING(0) C) DELETED(2) | B |
| Q7 | 복습 I2 · 밀림(+7, 12-20)(복습 1회) · 객관식 | `days(ts)`로 파티션된 Iceberg 테이블에 `WHERE ts >= '2026-12-01'` 쿼리. Hive였다면 파티션 컬럼 조건을 따로 적어야 했다. Iceberg에서 사용자가 할 일은? | A) 없음 — 엔진이 ts 조건을 파티션 변환(days)으로 바꿔 파일을 가지치기 B) WHERE에 ts_day 파티션 컬럼 조건도 함께 적어야 함 C) 쿼리 전에 MSCK REPAIR TABLE로 파티션을 등록 | A |
| Q8 | 복습 I2 · 밀림(+7, 12-20)(복습 1회) · 객관식 | `price` 컬럼 이름을 `amount`로 RENAME 했다. 옛 Parquet 파일 안의 컬럼 이름은 여전히 `price`다. Iceberg가 옛 파일을 읽어도 값이 맞게 나오는 이유는? | A) 컬럼을 이름이 아니라 고유 field ID로 찾기 때문 B) RENAME 때 모든 옛 파일을 다시 써서 C) 읽을 때 컬럼 순서(위치)로 맞추기 때문 | A |



### 묶음 ② 자료 I5 (신규 이해 확인 객관식, pending_lesson 문항 1~8 = Q9~Q16)


| # | 구분·난이도 근거 | 문제 | 보기 | 정답 |
|---|---|---|---|---|
| Q9 | 자료 I5 문항1 · 신규 | INSERT 한 번이 스토리지·카탈로그에 쓰는 순서는? | A) metadata.json → 데이터 파일 → manifest → manifest list → 카탈로그 CAS B) 데이터 파일 → manifest → manifest list → metadata.json → 카탈로그 CAS C) 카탈로그 CAS → metadata.json → manifest list → manifest → 데이터 파일 | B |
| Q10 | 자료 I5 문항2 · 신규 | `CREATE TABLE … PARTITIONED BY (days(ts))`(CTAS 아님) 직후 테이블 상태는? | A) metadata.json + 빈 manifest list로 스냅샷 S0가 생김 B) 빈 Parquet 파일 1개와 manifest가 생김 C) metadata.json 1개만 생기고 snapshots 목록은 비어 있음 | C |
| Q11 | 자료 I5 문항3 · 신규 | S1: manifest m-111 = {aaa, bbb ADDED}. 두 번째 INSERT로 ccc.parquet 추가(S2). S2에서 m-111은? | A) 새 manifest list가 m-111을 그대로 다시 가리킴(재사용) B) aaa·bbb·ccc를 합친 새 manifest로 다시 씀 C) m-111 안의 aaa·bbb가 DELETED로 바뀜 | A |
| Q12 | 자료 I5 문항4 · 신규 | Copy-on-Write MERGE가 bbb.parquet 안 order_id=2의 amount만 고쳐 새 파일 ddd.parquet를 썼다. 커밋 후 manifest와 summary.operation은? | A) bbb 그대로, ddd ADDED, operation=append B) bbb DELETED, ddd ADDED, operation=replace C) bbb DELETED, ddd ADDED, operation=overwrite | C |
| Q13 | 자료 I5 문항5 · 신규 | 작성자 A·B가 모두 v5를 base로 커밋 준비. A가 먼저 v6(A)로 CAS 성공. 이어서 B가 "v5면 v6(B)로" 요청하면? | A) 성공 — B의 v6이 A의 v6을 덮어씀 B) 실패 — B가 새 base v6(A)을 읽고 자기 변경을 다시 얹어 v7로 재시도 C) 충돌 없음 — B는 A가 끝날 때까지 테이블 락을 기다렸음 | B |
| Q14 | 자료 I5 문항6 · 신규 | Q13의 B(INSERT)가 재시도할 때 **다시 쓰지 않는** 것은? | A) manifest list B) metadata.json C) B가 처음 쓴 manifest m-B | C |
| Q15 | 자료 I5 문항7 · 신규 | 컴팩션이 a.parquet·b.parquet → merged.parquet로 커밋하려는데, 그사이 다른 커밋이 a.parquet를 테이블에서 뺐다(DELETED). 컴팩션 커밋은? | A) 검증 실패로 커밋 실패(원본 a가 이미 없음) B) 검증 없이 다시 얹어 성공 C) b만 merged로 바꿔 부분 커밋 | A |
| Q16 | 자료 I5 문항8 · 신규 | 카탈로그에 CAS 요청을 보낸 뒤 응답 전에 연결이 끊겼다. Iceberg(Java)의 동작은? | A) 실패로 보고 방금 쓴 파일을 지운 뒤 재시도 B) 무조건 성공으로 간주 C) 상태 확인(commit.status-check.*)을 하고, 끝내 모르면 파일을 지우지 않고 CommitStateUnknownException | C |



## 해설 메모

(번호 대응: 아래 메모의 Q9~Q16 → 이번 Q1~Q8, Q1~Q8 → 이번 Q9~Q16. 12-20 저녁 노트와 같은 해설.)



- Q9: equality는 데이터 seq < 삭제 seq일 때만 → 같은 커밋의 새 id=3(seq 6)은 남고 seq 5 행만 지움. 그래서 upsert가 가능.
- Q10: position·DV는 특정 파일의 특정 행을 가리키므로 같은 커밋 파일에도 적용(≤).
- Q11: 스트리밍 writer는 기존 행 위치를 찾으려면 스캔이 필요 → 키 값만 적는 equality delete. 위치를 아는 경우(같은 커밋 안에서 방금 쓴 행)는 position delete를 쓰기도 함.
- Q12: Hive는 상태 = 디렉터리 listing → 파일 집합 원자 교체 불가. Iceberg는 상태 = 메타데이터 트리, 포인터 CAS 한 번.
- Q13: snapshot 항목의 `manifest-list` 필드 = manifest list(Avro) 경로 하나(v1의 `manifests` 필드는 옛 방식).
- Q14: EXISTING = 이전 스냅샷에서 추가돼 계속 살아 있는 파일을 새 manifest에 옮겨 적을 때.
- Q15: 숨은 파티셔닝 — 파티션 값은 소스 컬럼의 변환으로 정의, 쿼리는 소스 컬럼 조건만.
- Q16: 스키마 진화 — 컬럼은 field ID로 추적(Parquet field_id). RENAME은 메타데이터만 바뀜, 파일 재작성 없음.
- Q1~Q8: 12-17 아침 노트(2026-12-17-I5-morning.md) Q7~Q14 해설과 같음. Q6의 "Q5의 B"가 그 노트의 "Q11의 B".


## 출처


- 책 1장(Hive 한계), 2장(숨은 파티셔닝·스키마 진화·삭제 파일·메타데이터 레이어), 3장 Writing Queries in Apache Iceberg
- https://iceberg.apache.org/spec/ (Snapshots, Manifests, Optimistic Concurrency, Sequence Numbers, Scan Planning, Schema Evolution) · https://iceberg.apache.org/docs/latest/partitioning/ · https://iceberg.apache.org/docs/latest/evolution/ · https://iceberg.apache.org/docs/latest/reliability/



## 결과
