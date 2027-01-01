---
title: 브로커·토픽 핵심 설정과 KRaft
chapter: "2장 Installing Kafka (카프카 설치하기)"
days: [D2]
updated: 2026-12-05
---

# 브로커·토픽 핵심 설정과 KRaft

## 개요

책 2장은 카프카 설치와 브로커·토픽 기본 설정을 다룬다. 시험에서는 설치 절차보다 "기본값이 무엇이고, 그 기본값이 어떤 사고를 부르는가"가 주로 나온다. 이 노트는 리스너 주소, 자동 생성 토픽의 기본값, 리텐션과 세그먼트, 메시지 크기 한도, KRaft 컨트롤러 쿼럼을 Kafka 4.x 기준으로 정리한다. 2판은 ZooKeeper 설치(`zookeeper.connect`)를 전제로 하지만 4.0부터 ZooKeeper 모드는 제거되었으므로, 그 부분은 KRaft 설정(`process.roles`, 컨트롤러 쿼럼)으로 바꿔 읽는다. 기본 개념은 [01-kafka-basics.md](01-kafka-basics.md)에 있다.

## 그림으로 보기

```mermaid
flowchart TB
  subgraph Q["KRaft 컨트롤러 쿼럼 (process.roles=controller)"]
    K1["controller 1 (active)"]
    K2["controller 2"]
    K3["controller 3"]
  end
  K1 -. "__cluster_metadata 복제 (Raft)" .-> K2
  K1 -. " " .-> K3
  Q -- "메타데이터 전파" --> B1["broker 1"]
  Q --> B2["broker 2"]
  Q --> B3["broker 3"]
  CL["클라이언트"] -- "bootstrap.servers로 접속" --> B1
  B1 -- "메타데이터 응답: advertised.listeners 주소" --> CL
```

## 목차

1. [listeners와 advertised.listeners](#listeners와-advertisedlisteners)
2. [토픽 기본값과 자동 생성](#토픽-기본값과-자동-생성)
3. [리텐션과 세그먼트](#리텐션과-세그먼트)
4. [메시지 크기 한도](#메시지-크기-한도)
5. [KRaft와 컨트롤러 쿼럼](#kraft와-컨트롤러-쿼럼)
6. [설정 이름 규칙(브로커 vs 토픽)](#설정-이름-규칙브로커-vs-토픽)

---

## listeners와 advertised.listeners

**한 줄 정의**: `listeners`는 브로커가 실제로 귀를 여는(바인딩) 주소, `advertised.listeners`는 클라이언트에게 "다음부터 이 주소로 와"라고 메타데이터로 알려 주는 주소다.

**비유**: 가게 안쪽 실제 문(listeners)과 명함에 찍어 나눠 주는 주소(advertised). 명함 주소가 틀리면 손님은 첫 방문만 하고 다시 못 찾아온다.

**동작 원리**
- 클라이언트는 `bootstrap.servers`로 처음 접속 → 메타데이터에서 각 파티션 리더 브로커의 **advertised 주소**를 받음 → 그 주소로 다시 접속해 produce/consume.
- 그래서 advertised 주소가 틀리면 bootstrap 연결은 되는데 produce·consume이 실패한다.
- 각 브로커의 `advertised.listeners`에는 **그 브로커 자신의 주소만** 적는다. 브로커 목록이 아니다.
- 리스너는 이름별로 여러 개 둘 수 있다(내부용·외부용·컨트롤러용). 이름과 보안 프로토콜은 `listener.security.protocol.map`으로 연결.
- 예(로컬 docker): 컨테이너끼리 `PLAINTEXT://kafka:29092`, 호스트 앱 `PLAINTEXT_HOST://localhost:9092`, 컨트롤러 `CONTROLLER://:9093`.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `listeners` | - | 브로커가 여는 소켓 |
| `advertised.listeners` | - | 클라이언트에 알려 줄 주소. 값 형식 `PLAINTEXT://host:9092` |
| `listener.security.protocol.map` | - | 리스너 이름 → 보안 프로토콜 |
| `controller.listener.names` | - | 컨트롤러 통신용 리스너 이름(KRaft) |
| `inter.broker.listener.name` | - | 브로커 간 복제용 리스너 이름 |

**시험 함정**
- "VPC 밖 클라이언트가 메타데이터로 내부 호스트명을 받아 접속 실패" → 고칠 설정은 `advertised.listeners`.
- "bootstrap은 되는데 produce에서 `kafka:29092`에 연결 실패" → 호스트용 advertised 주소 누락. `listeners` 누락이 아니다.
- 리스트 형태 설정과 헷갈리지 말 것: 클라이언트 쪽 브로커 목록은 `bootstrap.servers`, 컨트롤러 목록은 `controller.quorum.voters` / `controller.quorum.bootstrap.servers`.

**실무 연결**
- MSK는 브로커별 엔드포인트를 AWS가 advertised로 설정해 준다. 자체 구축이나 docker·k8s에서 외부 접속이 안 되면 첫 의심 대상.

**내가 헷갈렸던 점**
- 설정 이름을 `advertisement.servers`, `advertisement.listener.address`처럼 적었다 → 정확한 이름은 **`advertised.listeners`** (advertis**ed** + listener**s**, 두 단어). 주소는 이름이 아니라 값에 들어간다.
- "advertised에 브로커 목록을 다 적나?" → 아니다. 브로커마다 자기 주소만 적는다. 목록은 `bootstrap.servers`·`controller.quorum.voters` 쪽이다.

---

## 토픽 기본값과 자동 생성

**한 줄 정의**: 기본 설정의 브로커는 없는 토픽에 쓰거나 읽으면 파티션 1개·RF 1인 토픽을 자동으로 만든다.

**비유**: 이름을 잘못 쓴 택배가 오면 창고가 알아서 "칸 1개, 백업 없음" 선반을 새로 만든다.

**동작 원리**
- `auto.create.topics.enable`=true → 오타 토픽("ordres")도 생성됨.
- 자동 생성 시 `num.partitions`=1, `default.replication.factor`=1 적용 → 병렬성 없고 복제도 없는 토픽.
- 파티션은 나중에 늘릴 수만 있다(줄이기 불가, 늘리면 키 매핑 변경).
- 내부 토픽 `__consumer_offsets`의 RF는 별도 설정 `offsets.topic.replication.factor`(기본 3).
- 브로커 1대 로컬 환경에서는 이 3 때문에 `__consumer_offsets`를 못 만들어 그룹 컨슈머가 멈춘다 → 1로 낮춘다. 트랜잭션 상태 로그(`transaction.state.log.*`)도 같은 이유로 낮춘다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `auto.create.topics.enable` | true | 운영·MSK는 보통 false |
| `num.partitions` | 1 | 자동 생성 토픽 파티션 수 |
| `default.replication.factor` | 1 | MSK는 3(3AZ) |
| `offsets.topic.replication.factor` | 3 | `__consumer_offsets` |
| `min.insync.replicas` | 1 | `acks=all`과 짝 |
| `unclean.leader.election.enable` | false | ISR 밖 복제본 리더 불가(유실 방지) |

**시험 함정**
- "기본 설정 브로커에서 오타 토픽에 produce하면?" → 에러가 아니라 **생성됨, 파티션 1·RF 1**.
- RF 3이 나오면 `__consumer_offsets`(`offsets.topic.replication.factor`) 쪽 이야기다. 일반 토픽 기본 RF는 1.
- `unclean.leader.election.enable` 기본값은 **false**. ISR이 전부 죽으면 파티션은 멈춘다(가용성 포기, 데이터 보존). 자세한 건 [07-reliability.md](07-reliability.md).

**실무 연결**
- Debezium·Connect가 토픽을 자동 생성하면 브로커 기본값을 따른다 → Connect에서는 `topic.creation.default.replication.factor` 등을 따로 지정한다.

**내가 헷갈렸던 점**
- "기본 복제 계수는 3 아닌가?" → Apache 기본은 **1**. 3은 MSK(3AZ) 기본값이고, MSK는 auto create도 false다. Apache 기본값과 MSK 기본값을 구분한다.
- `unclean.leader.election.enable`의 효과(true면 가용성, false면 유실 방지)는 알았지만 기본값을 몰랐다 → **false**.

---

## 리텐션과 세그먼트

**한 줄 정의**: 파티션 로그는 세그먼트 파일로 나뉘고, 리텐션 삭제는 닫힌 세그먼트를 통째로 지우는 방식으로만 일어난다.

**비유**: 쓰레기봉투. 수거차(리텐션)는 묶어 내놓은 봉투만 가져가고, 아직 쓰고 있는 봉투(활성 세그먼트)는 가져가지 않는다. 한가한 집은 봉투가 안 차니 "수거일"(`segment.ms`)을 정해 줘야 한다.

**동작 원리**
- 세그먼트는 `log.segment.bytes`(1GB)가 차거나 `log.roll.hours`(168시간)가 지나면 닫히고 새 활성 세그먼트가 열린다(먼저 닿는 쪽).
- 리텐션·컴팩션 대상은 닫힌 세그먼트뿐.
- 그래서 트래픽이 적은 토픽은 `retention.ms`를 1시간으로 줘도 세그먼트가 닫힐 때까지(최대 7일) 데이터가 남는다 → 토픽의 `segment.ms`를 낮춘다.
- 시간 설정 우선순위: `log.retention.ms` > `log.retention.minutes` > `log.retention.hours`.
- `retention.bytes`는 파티션당. 시간과 크기 중 먼저 닿는 조건에서 삭제.
- 세그먼트 파일 이름 = 그 세그먼트의 base offset.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `log.retention.hours` (토픽 `retention.ms`) | 168 (7일) | ms > minutes > hours 우선 |
| `log.retention.bytes` (토픽 `retention.bytes`) | -1 (무제한) | 파티션 단위 |
| `log.segment.bytes` (토픽 `segment.bytes`) | 1GB | 크기 기준 롤링 |
| `log.roll.hours` (토픽 `segment.ms`) | 168 (7일) | 시간 기준 롤링 |
| `log.cleanup.policy` (토픽 `cleanup.policy`) | delete | compact / compact,delete |

**시험 함정**
- `log.retention.hours=168`과 `log.retention.ms=3600000`이 같이 있으면 실효값은 **1시간**(ms 우선).
- "1시간 리텐션인데 저트래픽 토픽 데이터가 며칠째 남아 있다" → 원인은 **활성 세그먼트**(컴팩션·버그 아님), 해결은 토픽 `segment.ms` 낮추기.
- 활성 세그먼트를 지우지 않으므로 크기 기준 계산값보다 실제 디스크는 조금 더 쓴다.

**실무 연결**
- MSK 디스크가 예상보다 늦게 비워지는 흔한 원인이 이 세그먼트 롤링이다.

**내가 헷갈렸던 점**
- (D22 카드) `retention.bytes`를 "토픽 전체, 기본 1 GiB"로 답했다 → **파티션당** 한도, 기본 **-1(무제한)**. 1 GiB는 `segment.bytes`(세그먼트 하나 크기). 요령: 창고가 아니라 선반 하나.
- 저트래픽 토픽 하나의 리텐션 문제를 브로커용 `log.segment.bytes`로 여러 번 답했다 → 정답은 **토픽 `segment.ms`**. 판단 순서: ① 토픽 하나만 고치면 `log.`을 뺀 토픽 이름, ② 트래픽이 적어서 안 차는 문제면 크기(bytes)가 아니라 시간(ms).

---

## 메시지 크기 한도

**한 줄 정의**: 큰 메시지는 프로듀서 요청 크기, 브로커·토픽 배치 크기, 컨슈머 fetch 크기라는 여러 관문을 거치며, 기본값은 모두 약 1MB다.

**비유**: 1MB 삼형제. 보내는 쪽 창구(`max.request.size`), 창고 입고 검사(`message.max.bytes`), 꺼내 주는 상자(`max.partition.fetch.bytes`).

**동작 원리**
- 프로듀서 `max.request.size`: **압축 전** 레코드 기준. 큰 레코드는 여기서 먼저 막힌다(`RecordTooLargeException`).
- 브로커 `message.max.bytes` / 토픽 `max.message.bytes`: **압축 후 배치** 크기 기준. 메시지 크기의 진짜 상한.
- 컨슈머 `max.partition.fetch.bytes`(파티션당)·`fetch.max.bytes`(요청 전체)와 복제용 `replica.fetch.max.bytes`는 **절대 상한이 아니다**. 첫 배치가 더 크면 진행을 위해 그대로 돌려준다(KIP-74). 그래서 이쪽에서 막히지는 않는다.
- 결론: 큰 메시지를 허용하려면 프로듀서 `max.request.size`와 브로커/토픽 한도를 같이 올린다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `max.request.size` (프로듀서) | 1048576 (1MB) | 압축 전, 먼저 막힘 |
| `message.max.bytes` (브로커) | 1048588 (~1MB) | 압축 후 배치 기준 |
| `max.message.bytes` (토픽) | 1048588 (~1MB) | 토픽 하나만 올릴 때 |
| `max.partition.fetch.bytes` (컨슈머) | 1048576 (1MB) | 파티션당, 절대 상한 아님 |
| `fetch.max.bytes` (컨슈머) | 52428800 (50MB) | 요청 전체, 절대 상한 아님 |
| `replica.fetch.max.bytes` | 1048576 (1MB) | 팔로워 복제, 절대 상한 아님 |

**시험 함정**
- 기본 설정에서 2MB 레코드 전송 → 브로커까지 가기 전에 프로듀서에서 `RecordTooLargeException`.
- 압축 없이 3MB 배치가 브로커에 도착(프로듀서 한도는 올린 상태) → 브로커가 거부.
- "토픽 하나만 최대 크기를 올리려면?" → `max.message.bytes`(`kafka-configs.sh --entity-type topics`). `message.max.bytes`는 브로커 전체.

**실무 연결**
- Debezium이 큰 BLOB·JSON 컬럼을 담은 행을 내보낼 때 이 한도에 걸린다. 커넥터의 프로듀서 설정과 대상 토픽 `max.message.bytes`를 함께 맞춘다.

**내가 헷갈렸던 점**
- "하나만 올려도 되던데?" → 처음 설명한 "세 군데 다 올려야 한다"가 틀렸고 정정됐다. 압축 전 기준(프로듀서)과 압축 후 기준(브로커/토픽) 두 관문을 맞추면 되고, 컨슈머·복제 fetch는 KIP-74 덕분에 막지 않는다.
- `max.request.size` 기본값을 4MB로, 이름을 `request.max.bytes`로 답한 적이 있다 → **`max.request.size` = 1MB**.
- 토픽용 설정에 `message.max.bytes`를 골랐다 → 토픽은 **`max.message.bytes`**(단어 순서가 뒤집힘).

---

## KRaft와 컨트롤러 쿼럼

**한 줄 정의**: KRaft(Kafka Raft)는 ZooKeeper 대신 카프카 내부의 컨트롤러 쿼럼이 Raft 합의로 메타데이터를 `__cluster_metadata` 로그에 기록·복제하는 방식이며, Kafka 4.0부터 유일한 모드다.

**비유**: 반 명부를 외부 교무실(ZooKeeper)이 아니라 반 안에서 뽑은 반장단(컨트롤러 쿼럼)이 관리한다.

**동작 원리**
- 서버 프로그램은 하나인데 역할이 둘이다. `process.roles`로 지정한다.
  - `broker` = 메시지를 저장하고 내주는 "창고 직원". 클라이언트가 접속하는 대상.
  - `controller` = 메타데이터(토픽 목록, 리더 배치 등)를 관리하는 "장부 관리자".
  - `broker,controller` = 결합 모드. 로컬·테스트용, 운영 비권장.
- 운영 표준은 **전용(dedicated) 컨트롤러**: 예) 서버 1~3 `process.roles=controller`, 서버 4~6 `process.roles=broker`.
- 서버 식별자는 `node.id`(2판의 `broker.id` 자리).
- 컨트롤러들은 Raft로 리더(active controller)를 뽑고, 메타데이터 변경을 `__cluster_metadata`에 기록한다. epoch로 옛 리더의 지시를 무시한다.
- 쿼럼은 **과반**이 살아 있어야 동작한다. 과반 = 절반 초과.

  | 컨트롤러 수 | 필요한 과반 | 허용 장애 |
  |---|---|---|
  | 3 | 2 | 1 |
  | 4 | 3 | 1 |
  | 5 | 3 | 2 |

- 두 과반은 반드시 한 대 이상 겹치므로 split-brain이 생기지 않고 확정된 기록이 보존된다. 그래서 짝수 대수는 이득이 없다.
- 컨트롤러 목록 지정: `controller.quorum.voters`(정적) vs `controller.quorum.bootstrap.servers`(3.9+, 동적 쿼럼).
- **2판과 차이**: 책의 `zookeeper.connect`, ZooKeeper 앙상블 구성, ZooKeeper가 뽑는 컨트롤러 브로커는 4.x에 없다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `process.roles` | - | broker / controller / broker,controller |
| `node.id` | - | 서버 식별자 |
| `controller.quorum.voters` | - | 정적 쿼럼 목록 `id@host:port` |
| `controller.quorum.bootstrap.servers` | - | 동적 쿼럼(3.9+) |
| `broker.heartbeat.interval.ms` | 2000 (2초) | 브로커 → active controller |
| `broker.session.timeout.ms` | 9000 (9초) | 넘기면 브로커 fenced → 리더 이동 |

**시험 함정**
- Kafka 4.x에서 ZooKeeper는 "선택"이 아니라 **제거됨**.
- 운영 권장 배치는 **전용 컨트롤러**(ZooKeeper 앙상블도, 결합 모드도 아님).
- 3대 → 1대, 4대 → 여전히 1대, 5대 → 2대 장애 허용.
- 메타데이터 저장 위치는 `__cluster_metadata`(내부 Raft 로그). `__consumer_offsets`는 그룹 오프셋용.
- active controller나 쿼럼 lag 확인은 `kafka-topics.sh`가 아니라 `kafka-metadata-quorum.sh describe --status`(리더) / `--replication`(lag).

**실무 연결**
- MSK KRaft: 브로커는 지정한 수만큼 뜨고, 컨트롤러는 AWS가 별도로 관리하며 추가 비용이 없다. 컨트롤러 대수는 AWS 문서에 명시되어 있지 않다.
- Kafka 4.1 이전 버전으로 만든 MSK KRaft 클러스터는 컨트롤러 엔드포인트가 있어 `ListNodes`로 확인 가능하고, 4.1 이상으로 만들었거나 ZooKeeper에서 마이그레이션한 클러스터는 없다.

**내가 헷갈렸던 점**
- "`process.roles`로 역할을 정한다는 게 무슨 뜻?" → 같은 카프카 프로그램을 `server.properties`의 이 한 줄로 창고 직원(broker)·장부 관리자(controller)·둘 다로 띄운다. 설정 이름 자체도 한동안 기억나지 않았다 → **`process.roles`**.
- "과반이 정확히 뭔지" → 절반 초과. 4대여도 3대가 필요하므로 장애 허용은 1대로 3대와 같다.
- 컨트롤러·쿼럼 상태를 `kafka-topics`나 `kafka-configs`로 보려 했다 → controller·quorum·voter·metadata log라는 단어가 나오면 `kafka-metadata-quorum.sh`.
- (D46) KRaft 브로커가 하트비트를 멈추면 45초 뒤 펜싱된다고 답했다 → 45초는 **컨슈머** `session.timeout.ms`. 브로커 ↔ 컨트롤러는 `broker.heartbeat.interval.ms` 2초 / `broker.session.timeout.ms` **9초**. 서버끼리는 빠르게(2·9), 앱은 느긋하게(3·45).

---

## 설정 이름 규칙(브로커 vs 토픽)

**한 줄 정의**: 같은 개념의 설정이 브로커 기본값용과 토픽 덮어쓰기용으로 두 번 존재하며, 대체로 브로커 이름 = `log.` + 토픽 이름이다.

**비유**: 본사 규정(브로커)에는 `log.` 머리말이 붙고, 지점(토픽)별 예외 규정은 머리말 없이 쓴다.

**동작 원리**
- `log.retention.ms` ↔ `retention.ms`, `log.segment.bytes` ↔ `segment.bytes`, `log.cleanup.policy` ↔ `cleanup.policy`.
- 시간 롤링은 이름이 다르다: 브로커 `log.roll.hours` ↔ 토픽 `segment.ms`.
- 예외: 브로커 `message.max.bytes` ↔ 토픽 `max.message.bytes`(단어 순서가 뒤집힘).
- 토픽 설정은 `kafka-configs.sh --entity-type topics --entity-name <t> --alter --add-config ...`로 바꾼다.

**시험 함정**
- 문제에 "for ONE topic", `--entity-type topics`가 보이면 `log.` 없는 토픽 이름을 고른다.

**내가 헷갈렸던 점**
- 이 규칙 자체를 외우기 어렵다고 질문했다 → "토픽이면 `log.` 빼고, 한가하면 ms, 크기 한도만 단어 순서 뒤집기"로 정리.

---

## 관련 노트

- [01-kafka-basics.md](01-kafka-basics.md) — 메시지·파티션·그룹·리텐션 기본
- [03-producer.md](03-producer.md) — `max.request.size`, 압축, 배치
- [04-consumer.md](04-consumer.md) — fetch 크기 설정
- [05-admin-client.md](05-admin-client.md) — 토픽·설정 변경 API
- [06-internals.md](06-internals.md) — 컨트롤러, 복제, 세그먼트·인덱스·컴팩션
- [07-reliability.md](07-reliability.md) — `min.insync.replicas`, unclean 리더 선출
- [08-exactly-once.md](08-exactly-once.md)
- [09-connect.md](09-connect.md) — `topic.creation.*`
- [10-mirroring.md](10-mirroring.md)
- [11-security.md](11-security.md) — 리스너별 보안 프로토콜

## 출처

- Kafka 4.0 KRaft 운영 문서: https://kafka.apache.org/40/operations/kraft/
- Kafka KRaft 문서: https://kafka.apache.org/documentation/#kraft
- 기본 server.properties: https://apache.googlesource.com/kafka/+/HEAD/config/server.properties
- Confluent KRaft 설정 레퍼런스: https://docs.confluent.io/platform/7.7/kafka-metadata/config-kraft.html
- Broker configs: https://kafka.apache.org/documentation/#brokerconfigs
- Apache Kafka 4.0 Broker Configs: https://kafka.apache.org/40/configuration/broker-configs/
- Apache Kafka 4.1 Broker Configs: https://kafka.apache.org/41/configuration/broker-configs/
- Topic configs (4.0): https://kafka.apache.org/40/configuration/topic-configs/
- Apache Kafka 4.4 Consumer Configs (fetch 크기 "not an absolute maximum"): https://kafka.apache.org/44/configuration/consumer-configs/
- Amazon MSK metadata management: https://docs.aws.amazon.com/msk/latest/developerguide/metadata-management.html
- AWS Big Data Blog, KRaft on MSK: https://aws.amazon.com/blogs/big-data/introducing-support-for-apache-kafka-on-raft-mode-kraft-with-amazon-msk-clusters
- Confluent Docker 설정 레퍼런스: https://docs.confluent.io/platform/current/installation/docker/config-reference.html
