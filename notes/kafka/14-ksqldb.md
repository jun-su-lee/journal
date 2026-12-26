---
title: "보충 ksqlDB · CCDAK 범위 점검"
chapter: 15
days: [D24]
updated: 2026-12-10
---

# 보충 ksqlDB · CCDAK 범위 점검

## 그림으로 보기

```mermaid
flowchart LR
  T1[("토픽 orders")] --> S["STREAM orders"]
  S -- "persistent<br/>CREATE TABLE ... AS SELECT" --> TB["TABLE totals"]
  TB --> T2[("토픽 TOTALS")]
  C1["대시보드"] -- "push: EMIT CHANGES (계속)" --> TB
  C2["웹 페이지"] -- "pull: WHERE key= (한 번)" --> TB
```

## 1. STREAM vs TABLE

- **한 줄 정의**: STREAM = 추가만 되는 이벤트 목록, TABLE = 키별 최신값(같은 키는 덮어씀, null 값 = 삭제).
- **비유**: 통장 거래 내역(STREAM) vs 잔액(TABLE). Streams의 KStream / KTable과 같다.
- **문법**: 기존 토픽에 이름 붙이기 — `CREATE STREAM s (...) WITH (KAFKA_TOPIC='t', VALUE_FORMAT='AVRO')`. TABLE은 `PRIMARY KEY` 필수.

## 2. 실행 모델

| 항목 | 내용 |
|---|---|
| 실행 주체 | ksqlDB 서버 안의 **Kafka Streams** (브로커·Connect 아님) |
| 클러스터 묶기 | **`ksql.service.id`** (기본 `default_`) |
| 쿼리 정의 저장 | command topic `_confluent-ksql-<service.id>_command_topic` |
| 모드 | interactive(기본, CLI·REST) / headless(`queries.file`, REST 제출 불가) |
| 스키마 | AVRO·PROTOBUF·JSON_SR → Schema Registry |

## 3. 쿼리 3종

| | persistent | push | pull |
|---|---|---|---|
| 문법 | `CREATE ... AS SELECT`, `INSERT INTO` | `SELECT ... EMIT CHANGES` | `SELECT ... WHERE key=` |
| 수명 | 서버에서 무기한 | 클라이언트가 끊을 때까지 | 한 번 답하고 종료 |
| 결과 | 토픽에 저장 | 클라이언트로 스트리밍(저장 X) | 1회 응답(저장 X) |
| 쓰임 | 파이프라인·집계 저장 | 실시간 대시보드·알림 | 페이지 로딩 때 현재 값 |

!!! warning "시험 함정"
    - `EMIT CHANGES` 있으면 push, 없으면 pull(앞에 `CREATE ... AS`가 있으면 persistent).
    - push/pull 결과는 토픽에 저장되지 않는다 → 저장하려면 persistent.
    - 서버 묶기는 `ksql.service.id` (application.id·group.id 아님).

!!! tip "실무 연결"
    Debezium CDC 스트림 → `CREATE TABLE ... AS SELECT ... LATEST_BY_OFFSET`으로 PK별 현재 행. MSK에는 ksqlDB가 없어 직접 운영하거나 Managed Flink로 대체.

## 4. CCDAK 범위 점검 (D24 기준)

시험 90분, 객관식(단일·복수)·매칭·순서 배열, 영어. 약한 칸: 설정 이름(브로커 vs 토픽, 파티셔너/인터셉터), `seek` 시그니처, Connect 오프셋 리셋, Streams Processor API·테스트. 아직 안 다룬 것: 레코드 Headers, REST Proxy, Flink SQL(개념만).

## 5. Confluent REST Proxy (D25 보충)

**한 줄 정의**: 카프카 클라이언트를 못 쓰는 앱이 **HTTP로** produce·consume·관리하게 해 주는 Confluent 서버. **비유**: 은행 창구(금고=브로커).

| 항목 | 내용 |
|---|---|
| API v2 | produce(`POST /topics/{t}`) + **컨슈머 인스턴스**(생성 → subscribe → `GET records` → 커밋 → DELETE) |
| API v3 | `/v3/clusters/{id}/...` 관리 중심 + produce(`.../records`), Content-Type `application/json`, 컨슈머 없음 |
| v2 Content-Type | `application/vnd.kafka.{binary\|json\|avro\|protobuf\|jsonschema}.v2+json` (binary 값은 base64) |
| 컨슈머 인스턴스 | **만든 노드 메모리에만** 존재 → 응답 `base_uri`로 계속 호출(LB sticky). 안 쓰면 `consumer.instance.timeout.ms` 후 정리 |
| 라이선스 | Confluent Community License: 자체 사용 무료, 경쟁 SaaS 금지. Apache Kafka 본체엔 없음, MSK에도 내장 X |

**시험 함정**: LB 뒤에서 다른 노드로 간 요청 → 404 instance not found. avro/protobuf/jsonschema 형식은 Schema Registry 필요.

## 내가 헷갈렸던 점

- (D27 저녁 Q31) `CREATE TABLE … AS SELECT … EMIT CHANGES`를 push로 ❌ → **CREATE … AS로 시작하면 persistent**(결과 토픽, TERMINATE까지). 변형에서 push/pull 뒤바꿈 🔺. 3단계 판별: ① CREATE AS → persistent ② EMIT CHANGES → push ③ 둘 다 없음 → pull. 비유: 채널 만들기 / 구독 알림 / 검색.

- (D24 아침 Q20) "이벤트가 올 때마다 계속 받는 대시보드"에 pull을 고름 → **계속 = push(EMIT CHANGES)**, 지금 값 한 번 = pull. 변형 정답.

- (D25 저녁 Q33) pull 쿼리에 EMIT CHANGES가 필요하다고 ❌ → EMIT CHANGES가 붙으면 push. pull은 지금 값 한 번·종료. 변형 ✅.
- (D25 저녁 Q10) REST Proxy 컨슈머 404 원인·해결 모름(변형 2번도 모름) → 번호표 받은 창구(base_uri)로 가야 함.
- (D40 저녁 복습 Q27·변형) 토픽에서 바로 GET으로 읽는다고 2번 연속 고름 → v2는 컨슈머 인스턴스 생성 → subscription → GET /consumers/{g}/instances/{c}/records. /topics/{t}는 produce(POST)·메타데이터(GET)용.
- (D25 저녁 질문) REST Proxy는 유료? → Community License, 자체 사용 무료.

## 관련 노트 · 출처

- [14장 Kafka Streams](13-streams.md) · [Schema Registry(3장 프로듀서)](03-producer.md)
- [Confluent — Queries in ksqlDB](https://docs.confluent.io/platform/8.1/ksqldb/concepts/queries.html)
- [Confluent — SELECT (Push Query)](https://docs.confluent.io/platform/8.4/ksqldb/developer-guide/ksqldb-reference/select-push-query.html)
- [Confluent Certification](https://confluent.io/certification)
- [Confluent — REST Proxy API Reference](https://docs.confluent.io/platform/current/kafka-rest/api.html)
