# 14장 · Stream Processing — 스트림 처리

🎬 [영상](https://claude.ai/artifact/Ncou7v5MyS7vbSu2Yu6UsP) · 🃏 [그림카드](https://claude.ai/artifact/XUHcLTvADcEUdoaDgN1S3z) — claude.ai에서 열려요

!!! abstract "이 장 한 줄"
    책의 마지막 장이에요. "카프카에 쌓인 이벤트를 **흐르는 그대로** 계산한다"는 생각을 다뤄요. **스트림 처리란?** → **개념**(토폴로지·시간·상태·스트림-테이블 이중성·창·처리 보장) → **디자인 패턴** 8가지 → **Kafka Streams 예제** 3개 → **아키텍처**(토폴로지 만들기·확장·장애 견디기) → **쓰임새와 프레임워크 고르기** 순서로 가요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x(Streams 4.x API, `exactly_once_v2`만 남음, 새 리밸런스 프로토콜 준비)로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 스트림 처리란?<br/>요청-응답 · 배치 · 스트림"] --> B["② 개념<br/>토폴로지 · 시간 · 상태"]
  B --> C["③ 디자인 패턴<br/>8가지"]
  C --> D["④ Streams 예제<br/>단어 세기 · 주가 · 클릭"]
  D --> E["⑤ 아키텍처<br/>확장 · 장애 견디기"]
  E --> F["⑥ 쓰임새 ·<br/>프레임워크 고르기"]
```

---

## ① 스트림 처리란? — 세 가지 처리 방식 비교

| 방식 | 언제 답하나 | 예 |
|---|---|---|
| 요청-응답 | 밀리초 안에, 요청 하나씩 | 결제 승인 API |
| 배치 | 몇 시간마다, 한꺼번에 | 밤마다 도는 Spark 집계 |
| **스트림** | 이벤트가 올 때마다 **계속** | 실시간 이상 거래 탐지, CDC → 레이크 적재 |

- **스트림**(데이터 스트림)은 끝이 없고(unbounded), **순서가 있고**, **바뀌지 않는(immutable)** 이벤트의 흐름이에요. 이벤트를 다시 읽을 수(replay) 있다는 점이 카프카를 스트림 처리의 바탕으로 만들어요.
- 스트림 처리는 "실시간"이라는 뜻이 아니라 **계속 돌고, 결과를 계속 내는** 처리라는 뜻이에요.

## ② 스트림 처리 개념

| 개념 | 한 줄 정리 |
|---|---|
| **토폴로지** | 소스 → 처리기들 → 싱크로 이어진 처리 그래프(DAG) |
| **시간** | 이벤트 시간(일이 일어난 때) · 로그 추가 시간(브로커가 받은 때) · 처리 시간(앱이 읽은 때). 대부분 **이벤트 시간**이 맞는 기준 |
| **상태** | 이벤트 사이에 기억해야 하는 값(합계·최근 값). 앱 안의 **로컬 상태**와 외부 DB 상태로 나뉨 |
| **스트림-테이블 이중성** | 스트림을 모아 두면 테이블(최신 값), 테이블의 변경을 나열하면 스트림(changelog) |
| **시간 창(window)** | 무한한 흐름을 "구간"으로 잘라 집계. 창 크기·진행 간격·늦은 이벤트를 받아 줄 기간을 정함 |
| **처리 보장** | 실패 뒤에도 결과가 한 번만 반영되게 — Streams는 설정 하나로 정확히 한 번(8장 트랜잭션 위에서) |

```
스트림 ↔ 테이블
 이벤트:  (kim, 서울) (lee, 부산) (kim, 대전)
 테이블:   kim → 대전,  lee → 부산     ← 같은 키는 마지막 값만
 테이블의 변경을 다시 나열하면 → 위의 이벤트 흐름(changelog)
```

창 종류별 정확한 규칙(겹침, 세션 묶기, 늦은 이벤트 판정)은 [Streams 노트](../../notes/kafka/13-streams.md)에 있어요.

## ③ 디자인 패턴 8가지

| 패턴 | 하는 일 | 예 |
|---|---|---|
| 1. 단일 이벤트 처리 | 이벤트 하나씩 거르기·바꾸기(상태 없음, map/filter) | 에러 로그만 골라 다른 토픽으로 |
| 2. 로컬 상태 처리 | 키별 집계를 앱 안의 저장소에 | 종목별 분당 최저가 |
| 3. 다단계 처리 / 리파티션 | 키를 바꿔 다시 나눈 뒤 2차 집계 | 종목별 → 전체 상위 10 |
| 4. 외부 조회 → 스트림-테이블 조인 | 외부 DB 대신 **DB의 CDC 스트림을 테이블로** 들고 와 붙이기 | 클릭에 사용자 프로필 붙이기 |
| 5. 테이블-테이블 조인 | 두 테이블의 최신 값끼리 붙이기 | 사용자 × 등급 |
| 6. 스트리밍 조인 | 두 스트림을 **시간 창 안에서** 맞추기 | 검색 → 클릭 매칭 |
| 7. 순서가 뒤바뀐 이벤트 | 늦게 온 이벤트를 알아보고 지난 결과를 고치는 방침 | 오프라인 모바일 기기의 지연 전송 |
| 8. 재처리 | 새 버전 앱을 **새 그룹으로 처음부터** 돌려 비교하거나, 리셋하고 다시 계산 | 로직 버그 수정 후 재계산 |

여기에 **대화형 쿼리**(Interactive Queries): 앱의 상태 저장소를 밖에서 바로 조회해, 결과를 DB로 따로 옮기지 않고 읽는 방법도 소개돼요.

```
외부 조회가 느린 이유와 해결 (패턴 4)
 [이벤트 1건] → 매번 DB 조회 → DB 부하·지연 😵
 [DB] ─CDC→ [카프카 토픽] → [앱 안 로컬 테이블] → 이벤트에 바로 붙임 ✅
```

## ④ Kafka Streams 예제 3개

| 예제 | 보여 주는 것 |
|---|---|
| 단어 세기(Word Count) | 문장 → 단어로 쪼개기(flatMapValues) → 단어로 키 바꾸기 → groupByKey → count. **상태 없는 변환 + 집계** |
| 주가 통계 | 종목별 시간 창 집계(최저가·평균·거래 수). **창 집계 + Serde 직접 지정** |
| 클릭 스트림 보강 | 클릭 + 프로필 테이블 + 검색 스트림을 조인. **여러 조인을 한 토폴로지에** |

```java
StreamsBuilder b = new StreamsBuilder();
b.<String,String>stream("lines")
 .flatMapValues(v -> Arrays.asList(v.toLowerCase().split("\\W+")))
 .groupBy((k, word) -> word)
 .count()
 .toStream()
 .to("word-counts", Produced.with(Serdes.String(), Serdes.Long()));
```

## ⑤ 아키텍처 — 만들기 · 최적화 · 테스트 · 확장 · 장애

| 주제 | 요점 |
|---|---|
| 토폴로지 만들기 | DSL(`StreamsBuilder`) 또는 Processor API로 그래프를 정의 → `KafkaStreams`가 실행 |
| 최적화 | `topology.optimization=all`이면 불필요한 리파티션 토픽을 줄이는 등 다시 짜 줌 |
| 테스트 | `TopologyTestDriver`로 브로커 없이 단위 테스트, 통합은 Testcontainers 등 |
| 확장 | 입력 파티션마다 **태스크** 하나. 태스크를 스레드·인스턴스에 나눠 줌 → 최대 병렬도 = 입력 파티션 수 |
| 장애 견디기 | 인스턴스가 죽으면 그룹 리밸런스로 태스크가 다른 인스턴스로 이동. 로컬 상태는 카프카 토픽에 백업돼 있어 **다시 채움**, standby 복제본이 있으면 더 빨리 복구 |

```
입력 토픽 6파티션 → 태스크 6개
 인스턴스 A (스레드 2) : T0 T1 T2
 인스턴스 B (스레드 2) : T3 T4 T5
 인스턴스 C 추가       → 리밸런스로 2개씩 나눠 가짐
 인스턴스 7개째는 놀아요 (태스크가 6개뿐)
```

## ⑥ 쓰임새와 프레임워크 고르기

| 쓰임새 | 예 |
|---|---|
| 고객 서비스 | 주문 상태가 바뀌면 바로 알림 |
| IoT | 센서 이상 징후 조기 탐지 |
| 사기 탐지 | 카드 거래 패턴 실시간 점검 |

| 고를 때 기준 | 생각할 질문 |
|---|---|
| 앱 형태 | 라이브러리(Kafka Streams: 일반 자바 앱) vs 클러스터(Flink·Spark: 따로 운영) |
| 데이터 흐름 | 카프카 → 카프카 위주인가, 여러 시스템을 잇는가 |
| 운영 | 배포·확장·모니터링을 누가 하나 |
| 생태계 | SQL 필요(ksqlDB·Flink SQL)? 커뮤니티·문서 |

!!! warning "2판 → 4.x에서 달라진 점"
    - 처리 보장 값은 `at_least_once`(기본)와 `exactly_once_v2`만 남았어요. 옛 `exactly_once`·`exactly_once_beta`는 4.0에서 제거됐어요(브로커 2.5+ 필요).
    - DSL의 `KStream#transform`·`transformValues` 계열은 4.0에서 빠지고, 새 Processor API(`processor.api.Processor`)를 쓰는 `process()`/`processValues()`로 바뀌었어요.
    - 새 리밸런스 프로토콜(KIP-1071, `group.protocol=streams`)이 4.1에서 얼리 액세스로 들어와, 태스크 배정을 브로커가 맡는 방향으로 가고 있어요.
    - 책의 ZooKeeper 언급은 해당 없어요. 4.x는 KRaft 전용이에요.

!!! tip "실무 연결"
    Debezium CDC 토픽을 KTable로 읽으면 "DB 테이블의 최신 상태"를 앱 안에 그대로 들고 올 수 있어요(패턴 4). MSK 위에서는 Streams가 그냥 클라이언트라 별도 클러스터가 필요 없어요. Iceberg로 보낼 결과는 Streams가 정리한 토픽을 Iceberg 싱크 커넥터가 가져가는 구성이 흔해요(Streams는 카프카 → 카프카, 싱크는 Connect).

## 시험 포인트 (CCDAK)

1. 스트림 = 끝없고·순서 있고·바뀌지 않는 이벤트 흐름. 테이블은 키별 최신 값(스트림-테이블 이중성).
2. Streams의 병렬도는 **입력 파티션 수**가 정한다(태스크 = 파티션).
3. 상태 저장소는 로컬(RocksDB) + 카프카 토픽 백업 → 장애 뒤 복구.
4. 처리 보장은 `processing.guarantee` 하나로 켠다(4.x 값: `at_least_once` / `exactly_once_v2`).
5. 외부 DB 조회 대신 CDC 스트림을 테이블로 들고 와 조인하는 게 스트림답게 푸는 방법.

## 더 보기

- 개념 노트: [Streams 1·2·3부](../../notes/kafka/13-streams.md) · [ksqlDB](../../notes/kafka/14-ksqldb.md) · 관련: [8장 정확히 한 번](ch08-exactly-once-semantics.md), [4장 컨슈머](ch04-kafka-consumers.md)
- 🎉 **책 요약 완주** — 1장부터 14장까지 모두 올렸어요. 목차는 [책 요약 홈](index.md)에 있어요.
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka 4.1 — Streams Developer Guide](https://kafka.apache.org/41/streams/developer-guide/) · [Apache Kafka — Streams Upgrade Guide](https://kafka.apache.org/41/streams/upgrade-guide/) · [Streams Architecture](https://kafka.apache.org/41/streams/architecture/)
