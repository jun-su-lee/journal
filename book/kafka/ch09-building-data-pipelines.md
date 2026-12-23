# 9장 · Building Data Pipelines — 데이터 파이프라인 구축

🎬 [영상](https://claude.ai/artifact/37FNTeQsq7j6k7iiQyE5XK) · 🃏 [그림카드](https://claude.ai/artifact/DPb2BVAcQ6QURPAxT4jWXm) — claude.ai에서 열려요

!!! abstract "이 장 한 줄"
    카프카를 가운데 둔 파이프라인을 만들 때 **무엇을 고려해야 하는지**(적시성·신뢰성·처리량·형식·변환·보안·장애·결합도)를 먼저 짚고, 그 일을 표준화한 **Kafka Connect**(워커·커넥터·태스크·컨버터·오프셋)를 해부해요. 마지막엔 Connect 말고 다른 선택지도 비교해요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x(KRaft 전용, 바뀐 기본값)로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 파이프라인<br/>고려사항 8가지"] --> B["② Connect냐<br/>클라이언트냐"]
  B --> C["③ Connect 띄우기<br/>standalone / distributed"]
  C --> D["④ 예제<br/>파일 → MySQL → ES"]
  D --> E["⑤ SMT<br/>가벼운 변환"]
  E --> F["⑥ 속 들여다보기<br/>커넥터·태스크·워커·컨버터·오프셋"]
  F --> G["⑦ Connect의<br/>대안"]
```

---

## ① 파이프라인을 만들 때 생각할 것

| 고려사항 | 카프카가 주는 답 |
|---|---|
| **적시성** | 실시간이든 하루 한 번 배치든 받아요. 카프카가 가운데서 **버퍼**가 되어 쓰는 속도와 읽는 속도를 떼어 놓아요 |
| **신뢰성** | 기본은 at-least-once. 커넥터·설정에 따라 정확히 한 번도 가능 |
| **처리량** | 파티션·태스크 수를 늘려 수평 확장, 압축으로 대역폭 절약 |
| **데이터 형식** | 커넥터는 형식을 모르고 **컨버터**가 맡음 → JSON·Avro·Protobuf를 바꿔 끼움 |
| **변환** | ETL(옮기며 많이 바꾸기) vs **ELT**(최대한 원본 그대로 옮기고 나중에 바꾸기). 책은 원본 보존 쪽을 권함 |
| **보안** | 암호화·인증·인가(11장), 민감 필드는 가리기 |
| **장애 처리** | 카프카에 오래 보관 → 문제 생기면 **다시 읽기** |
| **결합도** | 소스와 싱크가 서로를 모름 → 한쪽을 바꿔도 다른 쪽은 그대로 |

```
나쁜 예: 시스템마다 1:1 전용 파이프라인     좋은 예: 카프카를 허브로
 A ──▶ X                                    A ─┐        ┌─▶ X
 A ──▶ Y   (N×M개)                          B ─┼▶ Kafka ┼─▶ Y   (N+M개)
 B ──▶ X                                    C ─┘        └─▶ Z
```

## ② Connect를 쓸까, 클라이언트를 쓸까

| 상황 | 고를 것 |
|---|---|
| 코드를 **고칠 수 있는** 우리 앱이 카프카에 쓰고 읽음 | 프로듀서·컨슈머 클라이언트 |
| 코드를 못 고치는 **외부 시스템**(DB, S3, ES)과 연결 | **Kafka Connect** |
| 조인·집계처럼 무거운 변환 | Kafka Streams(14장) |

Connect가 대신 해 주는 것: 설정만으로 배포, 오프셋 저장, 장애 시 재분배, REST 관리, 오류 처리.

## ③ Connect 띄우기 — 두 가지 모드

| | standalone | distributed |
|---|---|---|
| 워커 수 | 1 | 여러 개(같은 `group.id`) |
| 커넥터 설정 | 로컬 properties 파일 | **REST API**(8083) |
| 소스 오프셋 | 로컬 파일 `offset.storage.file.filename` | 카프카 토픽 `offset.storage.topic` |
| 장애 조치 | 없음 | 워커가 죽으면 태스크 재분배 |
| 쓰임 | 개발·테스트, 특정 머신 로그 | 운영 |

distributed 내부 토픽 3개(모두 compact): config(**1** 파티션), offset(**25**), status(**5**). 싱크 오프셋은 여기가 아니라 `__consumer_offsets`(그룹 `connect-<커넥터 이름>`)에 있어요.

## ④ 예제로 보기 — 파일 → 카프카 → 파일, MySQL → ES

```
[파일]──FileStreamSource──▶ 토픽 ──FileStreamSink──▶ [파일]      (가장 단순한 왕복)
[MySQL]──JDBC/Debezium 소스──▶ 토픽 ──Elasticsearch 싱크──▶ [ES] (책의 실전 예)
```

- 커넥터 플러그인(jar)을 `plugin.path`에 넣고 → `GET /connector-plugins`로 확인 → `POST /connectors`로 생성 → `GET .../status`로 커넥터·태스크 상태 확인.
- 소스 설정은 `topic`(단수), 싱크는 `topics`(복수)나 `topics.regex`.

## ⑤ SMT — 한 건씩 가볍게 바꾸기

```
소스:  poll() → SMT a → SMT b → 컨버터 → 카프카
싱크:  카프카 → 컨버터 → SMT a → SMT b → put()
```

| 자주 쓰는 SMT | 하는 일 |
|---|---|
| `InsertField` | 필드 추가(타임스탬프·토픽 이름 등) |
| `ReplaceField` / `MaskField` | 필드 이름 바꾸기·빼기 / 값 가리기 |
| `RegexRouter` / `TimestampRouter` | 토픽 이름 바꾸기 |
| `Filter` + Predicate | 조건에 맞는 레코드 버리기 |
| `ExtractField`, `ValueToKey`, `Cast` | 필드 꺼내기, 키 만들기, 타입 바꾸기 |

상태가 없고 레코드 1건 단위라서 **조인·집계는 못 해요**(그건 Streams).

## ⑥ 속 들여다보기 — 누가 무엇을 하나

```
워커(JVM) ─┬─ 커넥터 인스턴스: 설정 받아 일을 나눔 → tasks.max 이하의 태스크 설정
           └─ 태스크: 실제 복사 (SourceTask.poll / SinkTask.put)
           + 컨버터: Connect 데이터(Schema+Struct) ⇄ 카프카 바이트
           + 오프셋: 소스는 offset 토픽, 싱크는 __consumer_offsets
```

| 구성 | 요점 |
|---|---|
| 커넥터 | 데이터를 옮기지 않음. 일을 몇 조각으로 나눌지 정함 |
| 태스크 | 실제 일꾼. 실패해도 **자동 재시작 안 됨** → REST로 restart |
| 워커 | 커넥터·태스크를 실행하는 프로세스. REST·오프셋 저장·리밸런스 담당 |
| 컨버터 | `key.converter`/`value.converter`. 워커 기본값을 커넥터별로 덮어씀. JsonConverter는 `schemas.enable=true`(기본)면 schema+payload 봉투 |
| 오프셋 | 소스는 "외부 시스템의 위치"(binlog 위치, 파일 줄 번호)를 저장, 싱크는 보통 컨슈머 오프셋 |

## ⑦ Connect 말고 다른 길

| 대안 | 언제 |
|---|---|
| 저장소 전용 수집 도구(Logstash, Flume, Fluentd 등) | 이미 그 생태계를 쓰고 있을 때 |
| GUI 기반 ETL 도구(NiFi 등) | 시각적 흐름 설계·변환이 많을 때 |
| 스트림 처리 프레임워크(Flink, Spark 등) | 옮기면서 무거운 처리도 할 때 |

책의 결론: 카프카가 중심이면, 표준화된 운영(설정·REST·오프셋·확장) 때문에 **Connect가 기본 선택**이에요.

!!! warning "2판 → 4.x에서 달라진 점"
    - **FileStream 커넥터**가 3.2부터 기본 클래스패스에서 빠졌어요 → 예제를 따라 하려면 `connect-file-*.jar`를 `plugin.path`에 넣어야 해요.
    - **오류 처리·DLQ**(`errors.tolerance`, `errors.deadletterqueue.topic.name`)와 **Predicate**(조건부 SMT, `Filter`)가 정식 기능이에요.
    - **정확히 한 번 소스**(KIP-618, 3.3): 모든 워커에 `exactly.once.source.support=enabled`, 커넥터에 `exactly.once.support=required`.
    - **STOPPED 상태와 오프셋 REST**(KIP-875, 3.5~3.6): `PUT .../stop` 후 `GET|PATCH|DELETE .../offsets`로 오프셋을 보거나 고쳐요.
    - 워커 리밸런스 기본은 **incremental cooperative**(태스크를 다 멈추지 않고 일부만 옮김). ZooKeeper는 없고 클러스터는 KRaft예요.

!!! tip "실무 연결"
    Debezium MySQL은 binlog가 하나라 `tasks.max`를 올려도 태스크 1개예요. 오프셋(binlog 파일·위치, GTID)은 `connect-offsets` 토픽에 있어서, 재처리가 필요하면 커넥터를 STOPPED로 두고 offsets REST로 고쳐요. Iceberg sink의 지연은 `connect-<이름>` 컨슈머 그룹 lag로 보고, 태스크는 입력 파티션 수까지만 늘리는 의미가 있어요. MSK Connect는 이 distributed 워커를 AWS가 대신 운영해 주는 서비스예요.

## 시험 포인트 (CCDAK)

1. 외부 시스템 연결은 **Connect**, 우리 앱은 클라이언트, 무거운 변환은 Streams.
2. 태스크 수 = 커넥터가 정함, **`tasks.max`는 상한**.
3. distributed 내부 토픽 파티션 **1 · 25 · 5**, 싱크 오프셋은 `__consumer_offsets`.
4. 컨버터는 커넥터와 분리, JsonConverter `schemas.enable` 함정.
5. SMT는 레코드 1건·상태 없음 — 조인·집계 불가.

## 더 보기

- 개념 노트: [9장 Kafka Connect](../../notes/kafka/09-connect.md) · 관련: [8장 정확히 한 번](../../notes/kafka/08-exactly-once.md), [10장 미러링](../../notes/kafka/10-mirroring.md)
- 다음 요약: 10장 Cross-Cluster Data Mirroring (멀티 클러스터 아키텍처, MirrorMaker 2)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka — Kafka Connect](https://kafka.apache.org/documentation/#connect) · [Apache Kafka — Connect configs](https://kafka.apache.org/documentation/#connectconfigs) · [Confluent — Kafka Connect](https://docs.confluent.io/platform/current/connect/index.html) · [KIP-618](https://cwiki.apache.org/confluence/display/KAFKA/KIP-618%3A+Exactly-Once+Support+for+Source+Connectors) · [KIP-875](https://cwiki.apache.org/confluence/display/KAFKA/KIP-875%3A+First-class+offsets+support+in+Kafka+Connect)
