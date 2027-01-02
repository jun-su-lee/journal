# 2027-01-01 아침 · 복습만 (밀린 복습 4개)

- 12-30 아침 회차는 사용자가 들어오지 않아 미채점(그 뒤 회차 없음). pending_lesson(I7, 7문항, answered 없음) 그대로 → 새 자료 없음, next_unit I7 유지.
- 0-1 복습 판정(build_site.schedule, TODAY=2027-01-01, 단원당 가장 최근 놓친 단계 하나):
  - 밀린 복습 4개 — I5 +3(12-29, 약점 num-retries), I3 +14(12-30), I4 +14(12-30, 약점 EXISTING), I6 +3(12-31, 복습 0회)
  - 오늘 예정 없음, 약점 I4·I5
  - **밀린 4개 이상 → 오늘 아침은 복습만(10문제)**. I7 자료 문제(7문항)는 저녁 회차 맨 앞(0-2). 사용자가 아침에 원하면 이어서 낼 수 있게 아래에 그대로 둔다(12-30 노트의 Q9~Q15 = 자료 문항 1~7).
- 학습자료(미완료): https://jun-su-lee.github.io/journal/iceberg/lessons/I07-compaction-binpack-sort/ (영상 https://claude.ai/artifact/6GMknNWVFgrYqv3afML9nr · 그림카드 https://claude.ai/artifact/3rN5cViGBtoLeHkTfgcStZ)
- Q1~Q8은 12-30 아침에 냈으나 답을 못 받은 문제를 그대로 다시 낸다(보기 순서 동일). Q9·Q10 추가.
- **2027-01-02로 이어짐**: 1월 1일에 풀지 않아 새 문제를 만들지 않고 같은 10문제를 낸다(I5는 1월 2일이 +7 예정일, I3·I4·I6은 밀린 그대로). 복습이 끝나고 사용자가 원하면 I7 자료 문제 7개를 이어서 낸다. 푼 날짜로 기록한다.
- 팝업 묶음: [Q1~Q4] → [Q5~Q8] → [Q9~Q10] → 채점·변형. question 본문에 보기 전문, label은 "기호) 요약"(tutor_rules).

## 문제

### 묶음 ① 복습 (10문제)

| # | 구분·난이도 근거 | 문제 | 보기 | 정답 |
|---|---|---|---|---|
| Q1 | 복습 I6 · 밀림(+3, 12-31)·복습 0회 · 객관식 | `TIMESTAMP AS OF '2026-12-20 09:00'`이 읽을 스냅샷을 고를 때 쓰는 metadata.json 필드는? | A) manifest list의 partitions 요약 B) refs — 브랜치·태그 이름표 C) snapshot-log — 그 시각 직전에 current였던 스냅샷 | C |
| Q2 | 복습 I6 · 밀림·복습 0회 · 객관식 | `days(ts)` 파티션 테이블에 `WHERE ts > TIMESTAMP '2026-12-20 15:00'`. 12-20 파티션의 데이터 파일들은 계획 단계에서? | A) 파티션 단계에선 모두 후보 — 이후 파일 통계로 거르고, 남은 15시 전 행은 실행 때 거름 B) 15시 이후 행이 있는 파일만 남음(파티션 값만 보고) C) 전부 제외 — 12-21부터 읽음 | A |
| Q3 | 복습 I6 · 밀림·복습 0회 · 객관식 | 데이터 파일 f(seq 15)와 같은 파티션의 equality delete(seq 13). 읽을 때 짝지을까? | A) 적용 — 같은 파티션이면 항상 B) 전역 삭제로 모든 파일에 적용 C) 적용 안 함 — 데이터 seq < 삭제 seq일 때만 적용 | C |
| Q4 | 복습 I5 · 밀림(+3, 12-29)·복습 1회 · 객관식 | Iceberg 쓰기에서 다른 리더에게 새 데이터가 보이기 시작하는 순간은? | A) 데이터 파일 쓰기가 끝난 순간 B) 카탈로그가 metadata 포인터를 CAS로 교체한 순간 C) manifest list를 다 쓴 순간 | B |
| Q5 | 복습 I5 · 약점(num-retries)·밀림 · 객관식 | `commit.retry.num-retries`를 2로 설정했다. 충돌이 계속 나면 커밋은 첫 시도 포함 최대 몇 번 시도되나? | A) 3번 B) 2번 C) 1번 | A |
| Q6 | 복습 I4 · 밀림(+14, 12-30)·약점(EXISTING) · 객관식 | f1은 스냅샷 10에서 추가됐다. 스냅샷 12가 새 파일 g를 추가하면서 manifest를 병합해 f1을 새 manifest에 옮겨 적었다. 새 manifest에서 f1의 status는? | A) ADDED(1) B) EXISTING(0) C) DELETED(2) | B |
| Q7 | 복습 I4 · 밀림(+14, 12-30)·약점 단원 · 객관식 | 스냅샷 S의 manifest list에 들어 있는 manifest는? | A) S 시점 테이블 전체를 이루는 모든 manifest — 이전 스냅샷에서 그대로 재사용한 것 포함 B) S 커밋이 새로 쓴 manifest만 C) 삭제 파일을 담은 delete manifest만 | A |
| Q8 | 복습 I3 · 밀림(+14, 12-30)·복습 4회·최근 연속 정답 · 단답 주관식 | v3의 deletion vector(파일당 삭제 위치 Roaring 비트맵)는 어떤 파일 형식 안에 blob으로 저장되나? (고르거나 직접 입력) | A) Parquet B) Avro C) Puffin + 모름 | C (Puffin, blob 타입 `deletion-vector-v1`) |
| Q9 | 복습 I6 · 밀림(+3)·복습 0회 · 객관식 | `days(ts)` 테이블, 쿼리 `WHERE ts >= TIMESTAMP '2026-12-20 00:00'`. manifest list에서 m-102의 파티션 요약이 `ts_day 2026-12-01 ~ 2026-12-15`이다. m-102는? | A) 열어서 파일 통계로 한 번 더 확인한다 B) 열지 않고 건너뛴다 — 요약 범위가 조건과 안 겹침 C) 삭제 manifest일 때만 건너뛴다 | B |
| Q10 | 복습 I5 · 밀림(+3)·복습 1회 · 객관식 | Sink의 INSERT(append) 커밋과 컴팩션(rewrite, replace)이 동시에 같은 base에서 시작해 Sink가 먼저 커밋했다. 컴팩션 재시도는? | A) 실패 — 어떤 충돌이든 replace는 재시도 불가 B) 둘 다 실패 C) 성공 — replace는 지울 원본 파일이 아직 있는지만 검사하고, append는 원본을 건드리지 않음 | C |

## 해설 메모

- Q1: snapshot-log는 current-snapshot-id가 바뀔 때마다 (시각, ID) 기록 → 그 시각 직전에 current였던 스냅샷(I6 5절).
- Q2: 파티션 단계는 inclusive projection(ts > 12-20 15:00 → ts_day >= 12-20)이라 12-20 파일은 모두 후보, 파일 min/max로 더 거른 뒤 남은 15시 전 행은 residual로 실행 때 거름(I6 3절).
- Q3: equality delete는 데이터 seq < 삭제 seq일 때만 적용(I6 4절, spec Scan Planning).
- Q4: 포인터 CAS 전에는 아무도 못 본다(I5 4절).
- Q5: Tasks retry(nTimes) → 첫 시도 + nTimes → 3번(기본 4 → 5번).
- Q6: ADDED는 이번 스냅샷 추가분(g)만, 옮겨 적은 살아 있는 파일은 EXISTING(0).
- Q7: manifest list는 스냅샷의 전체 manifest 목록 — 바뀌지 않은 manifest는 경로만 다시 적어 재사용(I4 4절).
- Q8: DV는 Puffin의 `deletion-vector-v1` blob(I3 8절, https://iceberg.apache.org/puffin-spec/).
- Q9: manifest list의 partitions field_summary(lower/upper)가 조건과 겹치지 않으면 manifest를 열지 않음(I6 2절).
- Q10: 재시도 검증 — append는 검사 없음, replace는 지울 원본이 아직 있나 + 원본에 새 위치 삭제(position delete·DV)가 붙었나를 검사(2027-01-03 정정: 문제 보기의 "있는지만"은 부정확) → Sink append는 원본을 안 지웠으니 성공(I5 5절).

## 출처

- 책 2·3장
- https://iceberg.apache.org/spec/ · https://iceberg.apache.org/puffin-spec/ · https://iceberg.apache.org/docs/latest/configuration/ · https://iceberg.apache.org/docs/latest/reliability/

## 결과

2027-01-03 00:31에 사용자가 풀었다. 복습 9/10.

- ✅ Q1 C · Q2 A · Q3 C · Q4 B · Q5 A · Q7 A · Q8 C · Q9 B · Q10 C
- ❌ Q6 C) DELETED → B) EXISTING (I4 약점, 두 번째 오답)
- 받은 질문: use-starting-sequence-number=true의 뜻, 컴팩션과 삭제의 충돌, deletion vector일 때, partial-progress.enabled 기본값(false), rewrite_data_files의 정의
- 변형: V1(Q6: f2 삭제 + f3 옮겨 적기의 status) ✅ C

### I7 자료 문제 6/7 (Q11~Q17 = 문항 1~7)
- ✅ Q11 A · Q12 B · Q14 A · Q15 B · Q16 C · Q17 A
- ❌ Q13 A) 그대로 둔다 → C) 후보가 된다(쪼개짐)
- 변형: V2(Q13: 목표 256MB, 100·230·600MB 중 후보) ✅ B

점수 15/17(복습 9/10 · 자료 6/7). I7 완료 → next_unit I8. 개념 노트: iceberg/notes/ch04-compaction.md.
