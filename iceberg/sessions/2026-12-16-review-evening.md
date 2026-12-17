# 2026-12-16 저녁 · 복습(I4 +0 + 약점 3개)

- 0-2: pending_lesson 없음(I4 아침에 완료) → 저녁은 전부 복습.
- 0-1 복습 판정(build_site.schedule 기준): 밀린 복습 없음. 오늘 예정 = I4-metadata-layer(+0, 복습 0회). I1(+3 완료, 다음 12-19)·I2(+3 완료, 다음 12-20)·I3(+0 완료, 다음 12-17)은 오늘 대상 아님.
- 약점: ① I3 position·DV ≤ / equality < ② I3 v3 DV 병합 ③ I4 status DELETED.
- 난이도: I4는 복습 0회, 약점 3개는 오늘 틀림 → 모두 객관식 핵심 재확인(아침과 다른 각도, 데이터 예시 위주).
- 참고 자료: https://jun-su-lee.github.io/journal/iceberg/lessons/I04-metadata-layer/ · https://jun-su-lee.github.io/journal/iceberg/lessons/I03-data-layer-delete-files/
- 팝업 묶음: [Q1~Q4] → [Q5~Q8] → 채점 → 틀린 개념 변형

## 문제 (팝업 question 본문에 보기 전문 포함, label은 "기호) 요약")

| # | 구분·난이도 근거 | 문제 | 보기 | 정답 |
|---|---|---|---|---|
| Q1 | 복습 I3 · 약점① · 객관식 | 세 경우 중 삭제가 데이터 파일에 **적용되지 않는** 것은? | A) data-a(seq 3) + position delete(seq 5, data-a 2번 행) B) data-b(seq 5) + DV(seq 5, data-b 1번 행) — 같은 커밋 C) data-c(seq 5) + equality delete(seq 5, id=7) — 같은 커밋 | C |
| Q2 | 복습 I3 · 약점② · 객관식 | v3로 올린 테이블. data-a.parquet에 v2 시절 position delete 파일 pd-1(2·4번 행)이 붙어 있다. 새 DELETE가 data-a의 9번 행을 지운다. 커밋 후 data-a에 대해 읽는 쪽이 적용할 삭제 정보는? | A) pd-1 + 새 DV(9번 행) 두 개를 모두 적용 B) 2·4·9번 행을 담은 DV 하나 — pd-1은 무시해도 됨 C) 9번 행만 담은 DV 하나, pd-1은 그대로 따로 적용 | B |
| Q3 | 복습 I4 · 약점③ · 객관식 | S1: manifest m1 = {a.parquet ADDED}. S2(DELETE로 a의 행이 전부 지워져 파일째 제거): m2 = {a.parquet DELETED}. 현재 스냅샷 S2에서 SELECT 할 때 a.parquet와 스토리지 상태는? | A) 스캔에 안 씀, 파일은 S1이 만료(expire_snapshots)될 때까지 스토리지에 남음 B) 스캔에 안 씀, 커밋과 동시에 스토리지에서 지워짐 C) 스캔에 쓰되 삭제 표시된 행만 거름 | A |
| Q4 | 복습 I4 · 객관식 | 데이터 파일마다 컬럼별 `lower_bounds`/`upper_bounds`·`null_value_counts`가 적힌 곳은? | A) manifest list B) manifest C) metadata.json | B |
| Q5 | 복습 I4 · 객관식 | `rewrite_data_files`(컴팩션) 커밋으로 생긴 스냅샷의 `summary.operation`은? | A) append B) replace C) overwrite | B |
| Q6 | 복습 I4 · 객관식 | 카탈로그가 Iceberg 테이블에 대해 맡는 일은? | A) 현재 metadata.json 위치 포인터를 들고, 커밋 때 "옛 값일 때만 새 값으로" 원자적으로 바꾼다 B) 모든 스냅샷의 manifest 목록을 저장한다 C) 데이터 파일별 컬럼 통계를 저장한다 | A |
| Q7 | 복습 I4 · 객관식(실무) | Kafka Connect Iceberg Sink가 커밋을 마쳤는데, 외부 카탈로그(오브젝트 스토리지)로 붙인 Snowflake Iceberg 테이블에서 새 행이 안 보인다. 먼저 확인할 것은? | A) Snowflake가 어느 metadata.json을 보고 있는지 — 새 metadata.json으로 refresh 했나 B) Parquet row group 크기 C) 파티션 spec 변경 여부 | A |
| Q8 | 복습 I4 · 객관식 | S3에서 Hadoop(파일시스템) 카탈로그로 여러 작성자가 동시에 커밋하면 위험한 이유는? | A) S3에는 원자적 rename이 없어 두 커밋이 같은 버전 파일을 덮어쓸 수 있다 B) Hadoop 카탈로그는 manifest list를 만들지 않는다 C) S3는 Parquet을 저장할 수 없다 | A |

## 해설 메모

- Q1: position delete·DV는 데이터 seq ≤ 삭제 seq면 적용(같은 커밋도 적용), equality는 데이터 seq < 삭제 seq일 때만 → 같은 커밋 equality는 안 지움.
- Q2: spec "If a DV is written for a data file, it must replace all previously written position delete files so that when a DV is present, readers can safely ignore matching position delete files." DV는 파일당 최대 1개.
- Q3: DELETED는 "이 스냅샷부터 목록에서 빠짐" 기록. S1이 a를 참조하므로 타임 트래블로 보임. 물리 삭제는 expire_snapshots가 어떤 스냅샷도 참조 안 할 때.
- Q4: manifest = 파일 목록 카드(파티션 값, 통계). manifest list = 매니페스트별 파티션 요약, metadata.json = 테이블 상태.
- Q5: replace = 파일만 바뀌고 데이터 내용 그대로 → 스트리밍 읽기는 건너뜀.
- Q6: 카탈로그 = 포인터 + CAS. 나머지는 트리 안 파일들 몫.
- Q7: 외부 카탈로그 Snowflake 테이블은 특정 metadata.json을 읽음 → refresh(자동 refresh 설정 여부)부터.
- Q8: Hadoop 카탈로그는 v<N>.metadata.json rename 원자성에 기댐. S3 등은 운영에 Glue·REST·JDBC.

## 출처

- 책 2장 The Data Layer · The Metadata Layer · The Catalog
- https://iceberg.apache.org/spec/ (Scan Planning, Deletion Vectors, Manifests, Snapshots) · https://iceberg.apache.org/docs/latest/maintenance/ · https://iceberg.apache.org/docs/latest/spark-structured-streaming/

## 결과

(실제 풀이: 2026-12-17 00시대 KST — reviews_done은 2026-12-17로 기록, I3·I4 +1 단계에 해당)

| Q | 구분 | 유형·난이도 근거 | 답 | 정오 |
|---|---|---|---|---|
| Q1 | 복습 I3 · 약점① | 객관식 | A | ❌ (정답 C) |
| Q2 | 복습 I3 · 약점② | 객관식 | B | ✅ |
| Q3 | 복습 I4 · 약점③ | 객관식 | A | ✅ |
| Q4 | 복습 I4 | 객관식 | B | ✅ |
| Q5 | 복습 I4 | 객관식 | B | ✅ |
| Q6 | 복습 I4 | 객관식 | A | ✅ |
| Q7 | 복습 I4 | 객관식(실무) | A | ✅ |
| Q8 | 복습 I4 | 객관식 | A | ✅ |
| 변형 1 | 복습 I3 | Q1 변형: seq 4 id=7 → seq 6 eq delete → seq 7 새 id=7 INSERT → 옛 행만 삭제(A) | 모름 | ❌ |

- 점수: 7/8(변형 0/1 별도).
- 약점: ① ≤/< 유지(오늘도 오답). ② DV 병합, ③ DELETED는 아침 변형 + 오늘 연속 2번 정답 → 제거.
- 사용자 지적: Q8 — S3에 If-None-Match(조건부 쓰기)가 있다. → 정정: S3는 2024-08 If-None-Match, 2024-11 If-Match를 지원한다. 하지만 Iceberg Hadoop 카탈로그는 FileSystem.rename으로 커밋하고(S3A rename = 복사+삭제), 공식 문서도 "not safe with … S3"라고 적고 있으므로 정답 A는 유지. 보기 문장이 "S3로는 덮어쓰기를 막을 수 없다"로 읽힐 여지가 있었다. I4 자료 7절 함정에 보충, ch02 노트에 추가.
- 변형 2 (사용자 요청 "변형 ㄱ"): Kafka Connect upsert — 한 커밋(seq 8)에 eq delete(id=5) + 새 data-z(id=5), 옛 행은 data-w(seq 3) → 새 행만 보임(A). 답 A ✅. ≤/< 약점은 변형 첫 정답이라 유지(다음 복습에서 한 번 더 맞히면 제거).
