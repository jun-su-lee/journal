# CCDAK 모의고사 참고 자료 (사용자 요청 2026-12-10)

모의고사(D25~)를 만들 때 아래 문제 은행·가이드를 **회차마다 1~2곳 WebFetch로 읽고** 출제 경향(자주 나오는 주제, 보기 구성, 함정 패턴, 시나리오 길이)을 참고한다.

## 쓰는 법
- 문제를 **그대로 옮기지 않는다**. 주제·함정·형식만 참고해서 새로 쓴다(저작권 + 사용자 약점에 맞추기 위해).
- 문제 형식은 지금처럼 유지(사용자 만족): 영어 문제·짧은 보기 label·긴 보기는 description, 팝업 4문항씩, Don't know 포함, 채점·해설은 한국어.
- 시험 형식 반영: 단일 정답 위주 + 복수 정답(multiSelect, "Select two"), 매칭·순서 배열은 보기 조합으로 흉내.
- **구버전 내용 주의**: 많은 문제 은행이 ZooKeeper 시절·옛 기본값 기준이다(예: acks 기본 1 → 3.0부터 all, ZooKeeper 메타데이터 → KRaft). Kafka 4.x 기준으로 고쳐서 내고, 해설에 "옛 문제 은행에서는 ~라고 나오지만 지금은 ~"을 짚는다.
- 회차 기록(sessions/)에 그 회차에 참고한 출처를 적는다.

## 출처 목록
| 출처 | 특징 |
|---|---|
| [Tech Exam Lexicon — CCDAK sample questions](https://techexamlexicon-com.pages.dev/confluent/ccdak/sample-questions/) | 시나리오형 4지선다 + 오답 이유. 영역 5개(기본·파티셔닝 / 프로듀서 / 컨슈머·오프셋·리밸런스 / 트랜잭션·스키마·Streams / 트러블슈팅·플랫폼) |
| [CertMage — CCDAK practice](https://certmage.com/practice-tests/ccdak/) | 단일·복수 선택, 설명·오답 분석. ZooKeeper 시절 내용 섞임(주의) |
| [Mastery Exam Prep — CCDAK](https://masteryexamprep-com.pages.dev/exams/confluent/ccdak/overview) | 주제별 드릴·혼합 세트 |
| [danielsobrado/CCDAK-Exam-Questions (GitHub)](https://github.com/danielsobrado/CCDAK-Exam-Questions) | 커뮤니티 문제 모음, 오래된 문항 많음 |
| [vaquarkhan/CCDAK-Exam-Practice-Test-2 (GitHub)](https://github.com/vaquarkhan/CCDAK-Exam-Practice-Test-2) | 커뮤니티 연습 문제 |
| [Stephane Maarek — How to prepare for CCDAK](https://medium.com/@stephane.maarek/how-to-prepare-for-the-confluent-certified-developer-for-apache-kafka-ccdak-exam-ab081994da78) | 시험 범위·비중 감 잡기 |
| [Confluent Certification](https://confluent.io/certification) | 공식: 90분, 객관식·매칭·순서 배열 |
