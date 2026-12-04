# Kafka 학습 노트

Confluent Certified Developer for Apache Kafka(CCDAK) 준비 기록.

- 교재: 『카프카 핵심 가이드』 2판 (한빛미디어) + Confluent 공식 문서 보충
- 기간: 2026-11-17 (Day 1) ~ 2026-12-16 (Day 30)
- 일정: 매일 아침·저녁 각 1시간 (예약 작업이 07:47 / 18:47에 자료 생성 후 알림). 아침 = 복습 → 새 진도, 저녁 = 복습
- 복습: 에빙하우스 망각 곡선 — 학습일 기준 +0, +1, +3, +7, +14, +30일. **복습이 신규 진도보다 우선**(밀린 복습부터)
- 문제 형식: 처음 배우는 개념은 객관식, 복습으로 숙련도가 쌓이면 주관식

## 구조

- `notes/kafka/` — 장별 개념 노트(그림 포함). 목차는 `notes/README.md`
- `cheatsheet.md` — 설정·기본값 치트시트
- `scripts/build_site.py` + `mkdocs.yml` — GitHub Pages 사이트(홈·개념 노트·복습 일정·약점) 생성, `.github/workflows/pages.yml`이 push마다·매일 00:05 KST 배포
- `curriculum.md` — 30일 커리큘럼
- `progress.json` — 진도, 주제별 학습일·복습 이력, 약점 목록
- `sessions/YYYY-MM-DD-{morning|evening}.md` — 회차별 자료

## 사용법

각 세션 파일 맨 아래 `## 내 답 / 메모`에 답과 메모를 적어 커밋하면, 다음 회차에서 채점하고 틀린 주제를 약점 복습에 반영한다.
