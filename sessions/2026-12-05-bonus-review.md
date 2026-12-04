---
day: 19
slot: bonus
topics: [review-producer-partitioning, review-consumer-commits, review-producer-delivery, review-log-compaction]
review_of: ["밀린 복습(오래된 순): 11-28 예정 프로듀서 파티셔닝·인터셉터·client.id, 11-30 예정 컨슈머 커밋·리셋·리밸런스, 12-03 예정 프로듀서 전송(+14)·로그 컴팩션(+7)"]
config_cards: [max.partition.fetch.bytes, auto.register.schemas, interceptor.classes, broker.session.timeout.ms, replica.lag.time.max.ms]
lesson: null
---

# D19 보충 복습 (12-05 00:59, 사용자 요청) — 새 방식 첫 회차

> 복습 우선 규칙 적용 첫 회차. 밀린 복습 61개 중 가장 오래된 묶음부터. 대부분 약점이거나 복습이 적은 개념이라 객관식 위주(난이도 규칙). 밀린 카드가 20개 이상이라 설정 카드 5문항.

## 0. 설정 카드 (5문항, 객관식 — stage 0~1)
- C1 max.partition.fetch.bytes · 1 MB (vs fetch.max.bytes 50 MB)
- C2 auto.register.schemas — 없으면 자동 등록 · 기본 true
- C3 interceptor.classes · 기본 빈 목록
- C4 broker.session.timeout.ms · 9 s (heartbeat 간격 2 s와 구분)
- C5 replica.lag.time.max.ms · 30 s

## 1. 복습 문제 (12문항 + 변형 1)
| # | 주제 (난이도 근거) | 정답 |
|---|---|---|
| Q1 | 파티션 증설 → 키 순서 (약점, 객관식) | 일부 키가 다른 파티션으로 → 이전 레코드와 순서 보장 깨짐 |
| Q2 | 3.3+ 기본 파티셔너 (약점) | partitioner.class=null: 키 → murmur2 해시, null 키 → 배치 단위 sticky(adaptive) |
| Q3 | 커스텀 파티셔너 + ignore.keys (약점) | 효과 없음(내장 파티셔너 전용) |
| Q4 | onAcknowledgement 스레드 (약점) | 프로듀서 I/O(sender) 스레드 → 느리면 전체 전송 지연 |
| Q5 | client.id 기본 (약점) | 자동 생성 producer-N |
| Q6 | 자동 커밋 주기 (약점) | 5초, poll()·close() 안에서 |
| Q7 | commitAsync 재시도 안 하는 이유 (복습 2회) | 늦은 재시도가 더 새 오프셋을 옛 값으로 덮을 수 있음 |
| Q8 | 커밋 오프셋이 리텐션으로 사라짐 + earliest (복습 2회, 시험 수준) | out-of-range → reset 정책 적용 → 가장 이른 오프셋(5000) |
| Q9 | 세션 만료 후 콜백 (약점) | onPartitionsLost, 커밋 금지 |
| Q10 | 전체 전송 제한 시간 (복습 3회) | delivery.timeout.ms 120 s |
| Q11 | 멱등 off + in-flight 5 + 재시도 (복습 3회) | 순서 뒤바뀔 수 있음 |
| Q11' | 변형: in-flight 5 유지하며 순서 보장 | enable.idempotence=true |
| Q12 | 컴팩션 묘비 보존 (약점) | delete.retention.ms (24 h) |

출처: https://kafka.apache.org/documentation/#producerconfigs , https://kafka.apache.org/documentation/#consumerconfigs , https://kafka.apache.org/documentation/#brokerconfigs , https://kafka.apache.org/documentation/#topicconfigs

## 결과
- 설정 카드 **5/5** (전부 객관식 ✅)
- 본 문제 **11/12** — Q1~Q10 ✅, Q11 ❌("Order preserved" 선택), Q11' ✅, Q12 ✅
- 오답 개념: 멱등성 없이 in-flight > 1이면 재시도 시 순서가 바뀔 수 있음 → 시퀀스 번호 검사는 멱등 프로듀서일 때만(번호표 비유), 표로 정리 → weak_points `inflight-ordering-without-idempotence` 추가
- 약점 해제(연속 2회 정답): partition-increase-breaks-ordering, custom-partitioner-ignores-builtin-options, rebalance-listener-method-names
- 복습 기록: 13개 주제 reviews_done에 12-05 추가. 남은 밀린 복습은 다음 회차 맨 앞으로.
