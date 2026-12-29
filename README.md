# Kafka 학습 노트

Confluent Certified Developer for Apache Kafka(CCDAK) 준비 기록.

- 교재: 『카프카 핵심 가이드』 2판 (한빛미디어) + Confluent 공식 문서 보충
- 기간: 2026-11-17 (Day 1) ~ 2026-12-16 (Day 30)
- 사이트: https://jun-su-lee.github.io/journal/
- 일정: 매일 아침·저녁 각 1시간 (예약 작업 07:47 / 18:47). 아침 = 설정 카드 → 복습 → 그날 학습자료(github.io 링크) 읽기 → 자료 문제, 저녁 = 복습
- 진도 게이트: 학습자료 문제를 다 풀어야 다음 진도로 넘어간다
- 복습: 에빙하우스 망각 곡선 — 학습일 기준 +0, +1, +3, +7, +14, +30일. **복습이 신규 진도보다 우선**(밀린 복습부터)
- 난이도: 처음 배우는 개념은 이해 확인용 쉬운 문제, 복습이 쌓인 개념일수록 어렵게(형식 비율은 맞추지 않음)

> 같은 저장소에서 다른 과목도 병행: `starrocks/`(StarRocks 공식 문서, 08:47·19:47), `iceberg/`(『Apache Iceberg: The Definitive Guide』+공식 문서, 09:47·20:47, 2026-12-11 시작), `spark/`(『러닝 스파크』 2판+공식 문서, 내부 동작·튜닝 위주, 10:47·21:47, 2026-12-13 시작).

## 구조

- `lessons/kafka/DNN-주제.md` — 아침 학습자료(그림·표 위주, 문제는 대화에서)
- `notes/kafka/` — 장별 개념 노트(그림 포함). 목차는 `notes/README.md`
- `til/` — 직접 쓰는 짧은 글(질문 하나에 10~20줄). 쓰는 방법은 `til/README.md`
- `cheatsheet.md` — 설정·기본값 치트시트
- `scripts/build_site.py` + `mkdocs.yml` — GitHub Pages 사이트(홈·개념 노트·복습 일정·약점) 생성, `.github/workflows/pages.yml`이 push마다·매일 00:05 KST 배포
- `curriculum.md` — 30일 커리큘럼
- `progress.json` — 진도, 주제별 학습일·복습 이력, 약점 목록
- `sessions/YYYY-MM-DD-{morning|evening}.md` — 회차별 자료

## 사용법

각 세션 파일 맨 아래 `## 내 답 / 메모`에 답과 메모를 적어 커밋하면, 다음 회차에서 채점하고 틀린 주제를 약점 복습에 반영한다.
