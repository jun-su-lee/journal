---
unit: review
slot: bonus
review_of: ["S1~S7 (+7 밀림), S8·S9 (+3 밀림), S10·S11 (+1 밀림) — 전 단원 밀린 복습"]
lesson: null
---

# StarRocks 보충 복습 (12-05 00:59, 사용자 요청) — 새 방식 첫 회차

> 밀린 단원 11개 → 새 단원(S12) 없이 복습만. S1~S5는 복습 3회라 시나리오형, S7 이후·약점은 핵심 확인 객관식(난이도 규칙).

| # | 단원 (난이도 근거) | 정답 |
|---|---|---|
| Q1 | S1 FE Observer (복습 3회) | 메타데이터 동기화로 읽기 확장, 리더 선출 투표 안 함 |
| Q2 | S1·S2 shared-data CN 재시작 (복습 3회) | 데이터는 오브젝트 스토리지에 유지, 로컬 캐시가 비어 첫 쿼리 느림 |
| Q3 | S3 실시간 갱신 테이블 (복습 3회) | Primary Key (delete+insert, 부분·조건부 업데이트) |
| Q4 | S4 오래된 데이터 삭제·프루닝 (복습 3회) | 날짜 파티션 + TTL/DROP PARTITION |
| Q5 | S5 Bitmap 미가속 조건 (watch) | LIKE '%...%' |
| Q6 | S4·S6 prefix index (복습 2~3회) | 정렬 키 앞 컬럼부터 차례로(dt, user_id) |
| Q7 | S7 같은 label 재전송 (복습 1회) | Label Already Exists로 거부(멱등) |
| Q7' | 변형: 응답 유실 시 재시도 | 같은 label로 재전송 |
| Q8 | S8 STOP 후 새 잡 offset (약점) | 최신(OFFSET_END)부터 → 그 사이 유실 |
| Q9 | S9 Pipe 장점 (약점) | 파일명+digest 추적, 실패 파일만 RETRY FILE |
| Q10 | S10 __op 삭제 (약점) | 1 |
| Q11 | S10 merge_condition + 늦은 DELETE (약점) | 조건 미적용 → 그대로 삭제 |
| Q12 | S11 전달 보장 (약점) | 커넥터 at-least-once · Routine Load exactly-once |

출처: https://docs.starrocks.io/docs/loading/StreamLoad.md , https://docs.starrocks.io/docs/loading/RoutineLoad.md , https://docs.starrocks.io/docs/loading/Load_to_Primary_Key_tables.md , https://docs.starrocks.io/docs/table_design/indexes/Bitmap_index.md , (이전 회차 조회분)

## 결과
- **11/12** — Q7 ❌('덮어씀' 선택), Q7' ✅, 나머지 ✅
- 오답 개념: Stream Load label은 DB 안에서 한 번만 성공 → 재전송 거부, 응답 유실 시 같은 label 재시도가 안전(Kafka 시퀀스 번호 비유) → weak_points 추가
- 약점 해제(연속 2회): CDC __op 값
- 복습 기록: S1~S11 reviews_done에 12-05. 다음 아침 밀린 단원 수를 다시 계산해 4개 미만이면 S12 학습자료 생성.
