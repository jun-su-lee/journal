# 2장 · Installing Kafka — 카프카 설치하기

!!! abstract "이 장 한 줄"
    카프카를 **띄우는 법**(환경 → 설치 → 첫 토픽)과, 띄운 뒤 손대게 되는 **브로커·토픽 기본 설정**, 그리고 **하드웨어·클라우드·클러스터 규모·OS 튜닝**을 다뤄요. 시험에는 설치 절차보다 "기본값이 무엇이고 무슨 사고를 부르나"가 나와요.

**읽는 시간**: 5분 · **기준**: 책 2판(ZooKeeper 설치 전제) 흐름을 따라가되 Kafka 4.x(KRaft 전용)로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 환경 준비<br/>OS · Java"] --> B["② 메타데이터 저장소<br/>ZooKeeper → KRaft"]
  B --> C["③ 브로커 설치<br/>첫 토픽 만들기"]
  C --> D["④ 브로커 설정"]
  D --> E["⑤ 토픽 기본값"]
  E --> F["⑥ 하드웨어 · 클라우드"]
  F --> G["⑦ 클러스터 구성<br/>OS 튜닝 · 운영 고려"]
```

---

## ① 환경 준비

| 항목 | 책(2판) | 4.x 기준 |
|---|---|---|
| OS | Linux 권장(Windows·macOS는 개발용) | 같음 |
| Java | Java 8/11 | **브로커·Connect·도구 Java 17 이상**, 클라이언트·Streams는 Java 11 이상 |

## ② 메타데이터 저장소 — ZooKeeper 대신 KRaft

책은 ZooKeeper 앙상블(보통 3·5대, 과반 투표)부터 설치해요. 4.0부터는 **ZooKeeper 모드가 제거**됐고, 그 자리를 **KRaft 컨트롤러 쿼럼**이 맡아요.

```
2판:  ZooKeeper 앙상블 (3/5대)  ←→  브로커들 (zookeeper.connect)
4.x:  컨트롤러 쿼럼 (process.roles=controller, 3/5대)
        └ __cluster_metadata 로그를 Raft로 복제 → 브로커들에게 전파
```

- 홀수 대수를 쓰는 이유는 같아요: **과반**이 살아 있어야 동작(3대면 1대, 5대면 2대 장애까지 견딤).
- 작은 테스트는 한 프로세스가 `process.roles=broker,controller`(결합 모드), 운영은 컨트롤러를 따로 두는 게 권장.

## ③ 브로커 설치와 첫 토픽

4.x 흐름(KRaft):

```bash
# 1) 클러스터 ID 만들고 저장 디렉터리 포맷 (KRaft에서만 필요한 단계)
KAFKA_CLUSTER_ID=$(bin/kafka-storage.sh random-uuid)
bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/server.properties --standalone
# 2) 시작
bin/kafka-server-start.sh config/server.properties
# 3) 토픽 만들고 쓰고 읽기
bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic test --partitions 1 --replication-factor 1
bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic test
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test --from-beginning
```

책 예제의 `--zookeeper localhost:2181` 옵션은 이제 없어요. 모든 도구가 **`--bootstrap-server`** 로 브로커에 붙어요.

## ④ 브로커 설정 — 먼저 보는 것들

| 설정 | 4.x 기본값 | 한 줄 |
|---|---|---|
| `node.id` | (필수) | 브로커/컨트롤러 고유 번호 (2판 `broker.id`) |
| `listeners` / `advertised.listeners` | — | 바인딩 주소 / **클라이언트에게 알려줄 주소** (틀리면 접속 후 연결 실패) |
| `log.dirs` | `/tmp/kraft-combined-logs` 예시 | 쉼표로 여러 디스크, 새 파티션은 파티션 적은 디렉터리로 |
| `num.recovery.threads.per.data.dir` | 1 | 시작·종료 시 로그 정리 스레드 (디렉터리당) |
| `auto.create.topics.enable` | true | 없는 토픽에 쓰거나 메타데이터 요청하면 자동 생성 — 운영에선 끄는 편 |
| `auto.leader.rebalance.enable` | true | 선호 리더로 자동 복귀 |
| `delete.topic.enable` | true | 토픽 삭제 허용 |

## ⑤ 토픽 기본값 (자동 생성 토픽에 그대로 적용)

| 브로커 설정 | 기본값 | 토픽 설정 이름 |
|---|---|---|
| `num.partitions` | 1 | (생성 시 `--partitions`) |
| `default.replication.factor` | 1 | (생성 시 `--replication-factor`) |
| `log.retention.hours` | 168 (7일) | `retention.ms` |
| `log.retention.bytes` | -1 (무제한) | `retention.bytes` (**파티션당**) |
| `log.segment.bytes` | 1 GB | `segment.bytes` |
| `log.roll.hours` | 168 | `segment.ms` |
| `min.insync.replicas` | 1 | `min.insync.replicas` |
| `message.max.bytes` | ~1 MB | `max.message.bytes` (단어 순서 반대!) |

- 파티션은 **늘릴 수만 있고 줄일 수 없어요**. 키가 있는 토픽은 늘리면 키→파티션 매핑이 바뀌어요.
- 파티션 수 고르기: 목표 처리량 ÷ (컨슈머 1개가 처리할 수 있는 처리량) 같은 식으로 어림잡고, 너무 많으면 메타데이터·파일 핸들·리더 선출 부담.
- 세그먼트는 **닫혀야** 리텐션·컴팩션 대상 — 트래픽 적은 토픽은 `segment.ms`가 중요.

## ⑥ 하드웨어와 클라우드

| 자원 | 영향 | 한 줄 |
|---|---|---|
| 디스크 처리량 | 프로듀서 지연 | 쓰기는 순차 append, SSD면 더 좋음 |
| 디스크 용량 | 보관 기간 | 하루 유입량 × 리텐션 × 복제 계수 + 여유 |
| 메모리 | 컨슈머 지연 | **페이지 캐시**로 최근 데이터를 메모리에서 읽음 — JVM 힙은 작게(수 GB) |
| 네트워크 | 최대 처리량 | 쓰기 1번에 복제·여러 컨슈머 읽기 → 나가는 트래픽이 큼 |
| CPU | 보통 덜 중요 | 압축·TLS·배치 검증에 씀 |

클라우드(책: Azure·AWS 인스턴스 고르기)는 "지연 우선이면 로컬 SSD, 비용·내구성 우선이면 네트워크 디스크" 정도로 기억하면 충분해요.

## ⑦ 클러스터 구성과 OS 튜닝

- **브로커 몇 대?** 디스크 용량, 브로커당 복제본 수(책은 브로커당 파티션 복제본 1만4천 개 이하 권장), CPU, 네트워크로 계산.
- 클러스터 합류 조건: 같은 컨트롤러 쿼럼을 가리키고(`controller.quorum.bootstrap.servers`) **`node.id`가 겹치지 않을 것**.
- OS 튜닝: `vm.swappiness`를 아주 낮게(1), 더티 페이지 비율 조정, 파일시스템 **XFS**, `noatime` 마운트, 파일 핸들·소켓 버퍼 늘리기.
- 운영 고려: GC는 **G1GC**, 랙(가용 영역)마다 브로커를 나눠 `broker.rack` 지정 → 복제본이 다른 랙에 분산.

!!! warning "2판 → 4.x에서 달라진 점"
    - ZooKeeper 설치·`zookeeper.connect`·`--zookeeper` 옵션 → 모두 사라짐. **`kafka-storage.sh format`** 단계가 새로 생김.
    - `broker.id` → **`node.id`** (KRaft에서 브로커·컨트롤러 공통).
    - Java 8 지원 종료 → 브로커 Java 17+.
    - 책의 "ZooKeeper에 다른 앱을 같이 두지 마라" 조언은 이제 "컨트롤러 쿼럼은 전용 노드로" 로 읽으면 돼요.

!!! tip "실무 연결"
    MSK는 설치·OS 튜닝·KRaft 쿼럼을 AWS가 맡지만, **토픽 기본값**은 여전히 내 몫이에요. MSK 기본 `auto.create.topics.enable=false`, 파티션·복제 계수는 클러스터 설정(custom configuration)에서 정해요. Debezium은 토픽을 자동 생성하려 하니 `topic.creation.default.*`로 복제 계수·파티션을 명시해 두는 게 안전하고, Iceberg sink 처리량이 모자라면 파티션 수(= 최대 병렬 태스크 수)를 먼저 봐요.

## 시험 포인트 (CCDAK)

1. 4.x는 ZooKeeper 없음 — 도구 옵션은 `--bootstrap-server`, 메타데이터는 KRaft 컨트롤러.
2. 자동 생성 토픽 기본: 파티션 1, 복제 계수 1, 리텐션 7일, `min.insync.replicas` 1.
3. 파티션은 늘리기만 가능, 키 매핑이 바뀜.
4. `advertised.listeners`가 틀리면 bootstrap은 되는데 이후 연결이 실패.
5. 브로커 설정 = `log.` + 토픽 설정 이름 (예외: `message.max.bytes` ↔ `max.message.bytes`).

## 더 보기

- 개념 노트: [2장 브로커·토픽 핵심 설정과 KRaft](../../notes/kafka/02-broker-topic-kraft.md)
- 다음 요약: 3장 Kafka Producers (send 흐름, acks, 직렬화, 파티셔너)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka — Quickstart](https://kafka.apache.org/quickstart) · [Apache Kafka — Broker configs](https://kafka.apache.org/documentation/#brokerconfigs) · [Apache Kafka — Hardware and OS](https://kafka.apache.org/documentation/#hwandos)
