---
title: "6장 카프카 내부 메커니즘 (Kafka Internals)"
chapter: 6
days: [D9, D10]
updated: 2026-12-05
---

# 6장 카프카 내부 메커니즘

## 개요

브로커 안에서 실제로 무슨 일이 일어나는지를 다룬다. 앞 절반은 "누가 결정하고 누가 복제하나"이다. KRaft 컨트롤러가 메타데이터 로그로 클러스터 지도를 관리하고, 파티션마다 리더 1개와 팔로워들이 있다. ISR은 시간 기준으로 정해지고, HW는 컨슈머가 어디까지 읽을지 정한다. 뒤 절반은 "요청이 어떻게 처리되고 디스크에 어떻게 놓이나"이다. 네트워크/I-O 스레드와 purgatory, 메타데이터 요청과 zero-copy, 세그먼트·인덱스 파일, 로그 컴팩션과 툼스톤이 여기에 들어간다. 책(2판)은 ZooKeeper 시절 기준으로 설명하지만, 이 노트는 **Kafka 4.x(KRaft 전용)** 기준으로 정리하고 책과 다른 곳은 따로 표시했다.

## 그림으로 보기

```mermaid
flowchart LR
  P["프로듀서"] --> L["리더 (broker 1)<br/>LEO=105"]
  L -- "팔로워가 fetch" --> F1["팔로워 (broker 2)<br/>LEO=105 · ISR"]
  L --> F2["팔로워 (broker 3)<br/>LEO=100 · ISR"]
  L -. "replica.lag.time.max.ms 넘게 뒤처짐" .-> F3["팔로워 (broker 4)<br/>ISR에서 제외"]
  L --> HW["HW = ISR 모두가 가진 위치 = 100<br/>컨슈머는 HW 전까지만 읽음"]
```

## 목차

1. [KRaft 컨트롤러와 메타데이터 로그](#kraft-컨트롤러와-메타데이터-로그)
2. [복제: 리더·팔로워·선호 리더](#복제-리더팔로워선호-리더)
3. [ISR과 replica.lag.time.max.ms](#isr과-replicalagtimemaxms)
4. [HW·LEO·LSO](#hwleolso)
5. [팔로워에서 읽기 (rack-aware fetch)](#팔로워에서-읽기-rack-aware-fetch)
6. [요청 처리 구조](#요청-처리-구조)
7. [메타데이터 요청·리더 라우팅·zero-copy](#메타데이터-요청리더-라우팅zero-copy)
8. [물리 저장: 파티션 디렉터리와 세그먼트](#물리-저장-파티션-디렉터리와-세그먼트)
9. [인덱스: .index와 .timeindex](#인덱스-index와-timeindex)
10. [로그 컴팩션과 툼스톤](#로그-컴팩션과-툼스톤)
11. [운영 CLI 한눈에](#운영-cli-한눈에)

---

## KRaft 컨트롤러와 메타데이터 로그

**한 줄 정의**: controller 역할 노드들이 Raft 쿼럼을 이룬다. 그중 active controller 1대가 클러스터 메타데이터를 `__cluster_metadata` 로그에 기록하고, 브로커는 그 로그를 따라 읽는다.

**비유**: 회사 인사팀 장부. 누가 어느 팀 팀장(리더)인지 장부에 적고, 지점(브로커)들은 장부 사본을 따라 읽는다.

**동작 원리**
- controller 노드 여러 대(보통 3)가 쿼럼을 이룬다. 결정하려면 **과반이 살아 있어야** 한다(3대 중 2대).
- active controller가 토픽 생성, 리더 변경, ISR 변경 같은 결정을 `__cluster_metadata`에 append한다. 브로커는 이 로그를 fetch해서 최신 상태를 유지한다.
- 메타데이터 로그도 "로그 + 리더 + HW" 구조다. 파티션 복제와 모양이 같다.
- 브로커는 `broker.heartbeat.interval.ms`마다 active controller에 하트비트를 보낸다. `broker.session.timeout.ms` 동안 하트비트가 없으면 **fenced**(격리) 처리되고, 그 브로커가 리더였던 파티션은 다른 ISR 복제본으로 옮겨진다. 브로커가 다시 따라잡으면 unfenced.
- epoch(세대 번호)를 둬서, 옛 컨트롤러나 옛 리더가 늦게 보낸 명령은 무시된다(좀비 방지).
- 메타데이터에 들어 있는 것은 클러스터 지도다. 브로커 목록, 토픽, 파티션별 리더/ISR, 설정, ACL이 여기에 있다. **메시지 본문과 컨슈머 오프셋은 들어 있지 않다**(오프셋은 `__consumer_offsets`).
- 노드 역할은 `process.roles`(broker / controller / broker,controller)로 정한다.
- 📕 책과의 차이: 2판은 ZooKeeper znode와 "컨트롤러 브로커 1대" 구조로 설명한다. 4.x에는 ZooKeeper가 없다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `broker.heartbeat.interval.ms` | 2000 | 브로커 → active controller 하트비트 주기 |
| `broker.session.timeout.ms` | 9000 | 이 시간 동안 하트비트가 없으면 fenced |

**시험 함정**
- 메타데이터 저장 위치는 `__cluster_metadata` 로그다. ZooKeeper도, `__consumer_offsets`도 아니다.
- interval은 "보내는 주기", session.timeout은 "끊김을 판정하는 시간"이다. 이름 규칙: `~.timeout.ms`는 상대가 조용하면 죽었다고 판정하는 시간, `~.interval.ms`는 주기다.
- active controller와 쿼럼 lag을 보는 도구는 `kafka-metadata-quorum.sh`다. `kafka-topics.sh`가 아니다.

**실무 연결**
- MSK에서는 controller가 AWS 관리 영역이라 쿼럼 도구를 못 쓸 수 있다. 대신 `ActiveControllerCount`를 본다(클러스터 합이 1이어야 정상).
- 브로커 장애 때 리더 이동이 몇 초 안에 끝나는 이유가 이 구조다(9초 fence → 리더 교체).

**내가 헷갈렸던 점**
- broker.heartbeat.interval.ms를 fence 기준으로 답했다. 값(9초)은 맞았다. → fence 기준은 `broker.session.timeout.ms`(9000)이고, interval(2000)은 보내는 주기다.
- active controller나 컨트롤러 lag을 확인하는 도구로 `kafka-topics --describe __cluster_metadata`, `kafka-configs`를 여러 번 골랐다. → controller·quorum·voter·metadata log라는 단어가 나오면 `kafka-metadata-quorum.sh`다. 리더가 궁금하면 `describe --status`, lag이 궁금하면 `describe --replication`. 층으로 구분하면 쉽다. 데이터(파티션·ISR)는 kafka-topics, 메타데이터는 kafka-metadata-quorum.
- "fence가 뭐지? 메타데이터에 뭐가 있지?" → 클러스터 지도(Iceberg 카탈로그처럼 위치·구조만 있고 데이터는 없음). 9초 동안 하트비트가 끊기면 격리하고 리더를 교체한다. 좀비 브로커가 계속 리더 행세를 하지 못하게 막는 장치다.

---

## 복제: 리더·팔로워·선호 리더

**한 줄 정의**: 파티션마다 리더 1개와 팔로워 RF−1개가 있다. 클라이언트 요청은 기본적으로 리더만 처리하고, 팔로워는 리더에게 Fetch를 보내 복제한다.

**비유**: 원본 문서는 팀장(리더)만 고치고, 팀원(팔로워)은 복사만 한다.

**동작 원리**
- 팔로워는 컨슈머처럼 리더에게 Fetch 요청을 보내 데이터를 가져온다. 리더는 그 Fetch에 담긴 오프셋을 보고 각 팔로워의 진도를 안다.
- **선호 리더(preferred leader)** 는 복제본 목록(`Replicas`)의 첫 번째 브로커다. 리더가 바뀌어도 `Replicas` 목록 순서는 그대로 남는다.
- 브로커가 재시작한 뒤 리더가 다른 곳에 가 있으면, `auto.leader.rebalance.enable=true`가 주기적으로 확인해서 되돌린다. 단 **300초 주기**이고, 브로커별 불균형이 **10%를 넘을 때만** 되돌린다.
- 수동으로 되돌리려면 `kafka-leader-election.sh --election-type PREFERRED`를 쓴다. 데이터는 옮기지 않고 리더 역할만 옮긴다.
- 깨끗한 종료(controlled shutdown)면 컨트롤러가 즉시 리더를 옮긴다. 갑자기 죽으면 fence(9초)를 기다린 뒤에 옮긴다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `auto.leader.rebalance.enable` | true | 선호 리더로 자동 복귀 |
| `leader.imbalance.check.interval.seconds` | 300 | 확인 주기 |
| `leader.imbalance.per.broker.percentage` | 10 | 이 비율을 넘을 때만 되돌림 |
| `replica.fetch.max.bytes` | 1048576 | 팔로워 fetch 크기 |

**시험 함정**
- "재시작하면 즉시 리더로 복귀한다"는 틀렸다. 주기(300초)와 임계값(10%) 조건이 있다.
- 선호 리더는 "LEO가 가장 큰 복제본"이나 "리더가 가장 적은 브로커"가 아니다. **목록의 첫 번째**다.
- 리더 쏠림 복구는 preferred election이다. reassign은 복제본 데이터를 다른 브로커로 옮기는 작업이고, unclean은 유실을 감수하는 비상 수단이다.

**실무 연결**
- MSK 롤링 패치 뒤 특정 브로커 CPU만 높으면 리더 쏠림을 의심한다.

**내가 헷갈렸던 점**
- 리더 쏠림 복구에 `kafka-reassign-partitions.sh`를 골랐다. → preferred election은 반장에게 완장을 돌려주는 것(데이터 이동 없음)이고, reassign은 전학(데이터 복사)이다.
- 선호 리더 복귀 기본값을 질문했다. → true / 300초 / 10%.

---

## ISR과 replica.lag.time.max.ms

**한 줄 정의**: ISR(In-Sync Replicas)은 리더와, 최근 `replica.lag.time.max.ms` 안에 리더 LEO까지 따라잡은 팔로워들의 집합이다.

**비유**: 진도를 맞춰 따라오는 팀원 명단. 30초 넘게 따라잡지 못하면 명단에서 빠진다. (마라톤으로 보면 선두 그룹에서 떨어진 사람.)

**동작 원리**
- 판정 기준은 **시간**이다. 메시지 개수가 아니다. 옛 `replica.lag.max.messages`는 없어졌다.
- 시간 기준인 이유는 두 가지다.
  1. 트래픽이 갑자기 몰리면 건강한 팔로워도 잠깐 메시지 수로는 크게 뒤처진다. 개수 기준이면 ISR에 들락날락한다(**flapping**).
  2. 저트래픽 토픽에서는 개수 차이가 작아서 멈춘 팔로워를 못 잡는다.
  시간 기준은 "최근 30초 안에 따라잡았나"만 보기 때문에 트래픽 양과 상관없이 판정할 수 있다.
- ISR에 다시 들어가려면 리더 LEO까지 따라잡아야 한다.
- acks=all은 현재 ISR 전원의 기록을 기다린다. ISR 밖 복제본은 리더 후보가 아니다(unclean 기본 false, 7장 참고).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `replica.lag.time.max.ms` | 30000 | 이 시간 안에 못 따라오면 ISR 제외 |

**시험 함정**
- 팔로워가 40초 동안 fetch를 멈추면 ISR에서 빠진다. 그 뒤 acks=all 쓰기는 남은 ISR(min.isr 이상이면)로 성공한다. 빠지기 전 30초 동안은 acks=all 응답이 지연된다.
- CLI 신호등: 🟡 `--under-replicated-partitions`(ISR < Replicas), 🟠 `--under-min-isr-partitions`(ISR < min.isr), 🔴 `--unavailable-partitions`(리더 없음).
- 지표: `UnderReplicatedPartitions`(>0이면 경고), `IsrShrinksPerSec` / `IsrExpandsPerSec`, `OfflinePartitionsCount`.

**실무 연결**
- Debezium 대량 스냅샷 때 `UnderReplicatedPartitions`가 튀는 것은 브로커는 살아 있는데 팔로워가 쓰기 속도를 못 따라가 ISR에서 빠진 경우다.

**내가 헷갈렸던 점**
- "왜 시간 기준인가"에 저트래픽 쪽(멈춘 팔로워를 못 잡음)만 답하고 **폭주 시 flapping**을 두 번 빠뜨렸다. → 두 이유를 짝으로 외운다: 한가할 때 못 잡음 / 바쁠 때 들락날락.
- "브로커 하나 정지 후 ISR < Replicas인 파티션만 보기" 옵션을 몰랐고, "리더 없음"도 under-replicated로 골랐다. 이후에도 리더 없음을 `--under-min-isr`로 고르는 등 몇 번 더 틀렸다. → 신호등으로 외운다. 리더가 없으면 빨강 `--unavailable-partitions`.
- Debezium 스냅샷과 URP의 관계가 처음엔 이해되지 않았다. → 브로커 장애가 아니라 **느린 팔로워가 ISR에서 빠지는** 경우다.

---

## HW·LEO·LSO

**한 줄 정의**: LEO는 각 복제본이 다음에 쓸 오프셋이다. HW는 ISR 전원이 가진 지점, 즉 ISR LEO의 최솟값이다. LSO는 아직 끝나지 않은 가장 이른 트랜잭션의 시작 위치다.

**비유**: 회의록 초안(LEO)과 전원 확인이 끝난 회의록(HW). 공지는 확인 완료분까지만 한다. HW는 마라톤 ISR 그룹에서 가장 느린 사람의 위치이고, 그룹에서 빠진 사람은 세지 않는다.

```
파티션 로그 (리더 기준)

offset:  0 ... 99 | 100 ............ 149 | 150 ...... 199 |
         [ 커밋·안정 ] [ 열린 트랜잭션 포함 ] [ ISR 복제 중 ]
                     ^                     ^                ^
                    LSO=100              HW=150          LEO=200

read_committed   컨슈머: offset 0 ~ 99  (LSO 미만)
read_uncommitted 컨슈머: offset 0 ~ 149 (HW 미만, 기본)
LSO ≤ HW ≤ LEO
```

**동작 원리**
- HW = **ISR 안** 복제본 LEO의 최솟값이다. ISR 밖 복제본은 계산에서 빠진다.
- 컨슈머는 HW **미만**까지만 읽는다. 마지막으로 읽을 수 있는 오프셋은 HW−1이다.
- HW 위 데이터는 아직 ISR 전원에 복제되지 않았다. 리더가 죽으면 새 리더에 없을 수 있다. 그런 데이터를 읽게 두면 "읽었는데 사라지는" 불일치가 생기므로 막는다.
- 리더는 팔로워 Fetch에 담긴 오프셋으로 HW를 올린다. 팔로워는 HW를 다음 Fetch 응답으로 한 박자 늦게 안다.
- LSO는 트랜잭션용이다(8장). `isolation.level=read_committed` 컨슈머는 LSO까지만 읽는다. 열린 트랜잭션이 오래 가면 LSO가 멈춰서 HW가 계속 앞으로 가도 read_committed lag이 쌓인다.
- 참고로 log start offset은 로그의 맨 앞(리텐션으로 지워진 뒤 남은 첫 오프셋)이다.

**시험 함정**
- 리더 250 / F1(ISR) 240 / F2(ISR) 230 / F3(ISR 밖) 100이면 HW는 **230**이다.
- `kafka-get-offsets.sh --time -1`의 "latest"와 `kafka-consumer-groups --describe`의 LOG-END-OFFSET 열은 이름과 달리 클라이언트가 볼 수 있는 끝, 즉 **HW**다(read_uncommitted 기준). 팔로워가 느리면 리더 LEO보다 작다.
- 컨슈머 lag = LOG-END-OFFSET(HW) − CURRENT-OFFSET.

**실무 연결**
- Debezium EOS 소스와 read_committed 싱크 조합에서 lag이 쌓이는데 HW는 정상이면 LSO를 붙잡고 있는 열린 트랜잭션을 의심한다.

**내가 헷갈렸던 점**
- 리더 120 / A(ISR) 110 / B(ISR) 100에서 "109까지"를 골랐다가 스스로 99로 고쳤다. → HW = **가장 느린** ISR LEO(100)이고, HW 자체는 읽을 수 없으므로 99까지다.
- LEO·HW를 다시 설명해 달라고 했고 "또 하나"로 LSO까지 물었다. → 위 그림의 순서 LSO ≤ HW ≤ LEO로 정리한다.

---

## 팔로워에서 읽기 (rack-aware fetch)

**한 줄 정의**: KIP-392. 컨슈머가 리더 대신 같은 랙/AZ의 팔로워에서 fetch하도록 하는 기능이다.

**비유**: 본사까지 가지 않고 같은 건물 지점에 있는 사본을 열람한다.

**동작 원리**
- 세 가지가 모두 있어야 한다: 브로커 `broker.rack`, 브로커 `replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector`, 컨슈머 `client.rack`.
- 기본 selector는 null이고, 이때는 리더에서만 읽는다.
- 컨슈머의 첫 fetch에서 리더가 "저쪽 팔로워에서 읽어"라고 안내한다.
- 팔로워는 **자기 HW**까지만 준다. 자기 HW는 리더에게서 다음 fetch 때 배우므로 리더에서 읽을 때보다 조금 늦게 보인다.
- `broker.rack`은 복제본 배치에도 쓰인다. 토픽을 만들 때 복제본을 서로 다른 랙에 나눠 둔다(7장).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `broker.rack` | null | 브로커 위치(AZ) |
| `client.rack` (컨슈머) | "" | 컨슈머 위치(AZ) |
| `replica.selector.class` | null | null이면 리더에서만 읽음 |

**시험 함정**
- rack fetch는 **assignor와 무관**하다. `partition.assignment.strategy`로는 안 된다. "누가 맡나"(assignor)와 "어디서 읽나"(rack 3종: 위치 둘 + 규칙 하나)는 다른 문제다.
- `client.rack`만으로는 안 된다. selector가 기본값이면 여전히 리더에서 읽는다.

**실무 연결**
- MSK 멀티 AZ에서 cross-AZ 전송 비용을 줄일 수 있다. MSK는 `broker.rack`을 AZ ID로 미리 설정해 두므로, 컨슈머 `client.rack`만 AZ ID(예: use1-az1)로 맞추면 된다. 단 selector 설정이 켜져 있는지는 확인해야 한다.

**내가 헷갈렸던 점**
- 같은 AZ 팔로워 읽기를 rack-aware **assignor**로 골랐다. → selector + client.rack이다. 기본 selector는 리더에서 읽는다.
- "rack이 뭐야? 팔로워는 왜 늦게 보여?"라고 물었다. → rack = 물리 위치(MSK에선 AZ). 팔로워는 자기 HW까지만 주고, HW는 리더에게서 한 박자 늦게 받기 때문이다.

---

## 요청 처리 구조

**한 줄 정의**: acceptor → 네트워크 스레드 → 요청 큐 → I/O 스레드 → 응답 큐 → 네트워크 스레드 순서로 흐른다. 바로 응답할 수 없는 요청은 purgatory에서 기다린다.

**비유**: 식당. 홀 직원(네트워크 스레드)이 주문을 받아 주문판(요청 큐)에 꽂는다. 주방장(I/O 스레드)이 요리해서 픽업대(응답 큐)에 올리면 홀 직원이 손님에게 가져다준다. 재료가 아직 다 안 온 주문은 대기선반(purgatory)에 올려 둔다.

**동작 원리**
- 클라이언트와 브로커는 TCP 위 이진 프로토콜로 통신한다. 요청 헤더에는 API key(무슨 요청), API version, correlation ID(응답 짝 맞추기), client ID가 들어 있다.
- 한 연결 안의 요청은 받은 순서대로 처리된다. 이것이 파티션 순서 보장의 근거 중 하나다.
- 요청 큐가 가득 차면(`queued.max.requests`) 네트워크 스레드가 더 읽지 않는다. 그러면 클라이언트 쪽 지연이 늘어난다.
- purgatory에서 기다리는 요청: acks=all 프로듀스(ISR 복제 대기), `fetch.min.bytes`를 못 채운 Fetch(`fetch.max.wait.ms`까지 대기).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `num.network.threads` | 3 | 홀 직원. 바쁨 지표 `NetworkProcessorAvgIdlePercent`↓ |
| `num.io.threads` | 8 | 주방장(디스크 I/O 포함 실제 처리). 바쁨 지표 `RequestHandlerAvgIdlePercent`↓ |
| `queued.max.requests` | 500 | 요청 큐 크기 |

**시험 함정**
- 지표 이름으로 스레드를 짝짓는다. RequestHandler는 io 스레드, NetworkProcessor는 network 스레드다.
- acks=all 요청을 잡아 두는 곳은 요청 큐나 페이지 캐시가 아니라 purgatory다.
- 두 스레드 설정은 동적으로 바꿀 수 있다(`kafka-configs --entity-type brokers --entity-default`).

**실무 연결**
- MSK CloudWatch에서 `RequestHandlerAvgIdlePercent`가 낮으면 I/O 스레드가 바쁜 것이다.

**내가 헷갈렸던 점**
- "실제 요청을 처리하는(디스크 I/O 포함) 스레드 수"에 network와 io를 둘 다 쓰고 기본값을 빠뜨렸다. → 주방장 = `num.io.threads` 8, 홀 직원 = `num.network.threads` 3.

---

## 메타데이터 요청·리더 라우팅·zero-copy

**한 줄 정의**: 클라이언트는 아무 브로커에나 Metadata 요청을 보내 파티션별 리더를 알아낸 뒤, 프로듀스와 페치는 리더에게 직접 보낸다. 브로커는 페이지 캐시의 바이트를 그대로 소켓으로 보낸다(zero-copy).

**비유**: 어느 창구가 담당인지 안내판을 먼저 보고 해당 창구로 간다. 안내판은 어느 지점(브로커)에나 걸려 있다.

**동작 원리**
- Produce와 Fetch는 해당 파티션의 **리더에게만** 보낸다. 리더가 아닌 브로커가 받으면 `NOT_LEADER_OR_FOLLOWER` 에러를 돌려준다. 그러면 클라이언트가 메타데이터를 갱신하고 재시도한다(브로커가 대신 전달하지 않는다).
- Metadata 요청은 **아무 브로커**나 받을 수 있다. 결과는 클라이언트가 캐시하고, `metadata.max.age.ms`마다 또는 에러가 나면 갱신한다.
- `bootstrap.servers`에 브로커 1~2개만 적어도 되는 이유가 이것이다. 첫 Metadata 응답으로 전체 클러스터를 알게 된다.
- zero-copy(`sendfile`)는 페이지 캐시에서 소켓으로 바로 보낸다. 브로커는 프로듀서가 보낸 배치 포맷(압축 포함)을 그대로 저장하고 전송하며 압축을 풀지 않는다. 토픽 `compression.type`이 다르면 예외적으로 다시 압축한다.
- **TLS를 쓰면 zero-copy를 쓸 수 없다.** 암호화하려면 데이터를 JVM(user space) 메모리로 올려야 하므로 CPU 사용이 늘어난다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `metadata.max.age.ms` (클라이언트) | 300000 | 메타데이터 강제 갱신 주기(5분) |

**시험 함정**
- TLS에서 zero-copy를 못 쓰는 이유는 "user space에서 암호화해야 해서"다. 페이지 캐시가 꺼지는 것도, 메시지마다 fsync하는 것도 아니다.
- Fetch는 HW 미만까지만 응답한다.

**내가 헷갈렸던 점**
- (D24 저녁) 리더가 아닌 브로커가 produce를 받으면 리더에게 대신 전달한다고 생각함 → **전달하지 않는다.** `NOT_LEADER_OR_FOLLOWER`를 돌려주고 클라이언트가 메타데이터를 새로 받아 재시도한다(잘못 찾아간 집은 '여기 아니에요'만 말함).
- (D44 아침 복습 Q5) 같은 착각 재발 — '리더로 전달'을 고름. 브로커는 택배 기사가 아니라 **창구**: 우리 창구 아니면 에러만, 다른 창구(리더)로 가는 건 클라이언트. 변형(stale metadata → 에러 후 재시도) ✅

**실무 연결**
- MSK는 TLS in-transit 암호화가 기본이다. 그래서 평문 클러스터보다 브로커 CPU 사용이 높다. 포트는 9092 평문 / 9094 TLS / 9096 SCRAM / 9098 IAM.

---

## 물리 저장: 파티션 디렉터리와 세그먼트

**한 줄 정의**: 파티션은 `log.dirs` 아래 `토픽-파티션번호/` 디렉터리이고, 그 안의 데이터는 세그먼트 파일(`<base offset>.log`)로 나뉜다. 리텐션과 컴팩션은 **닫힌 세그먼트**에만 적용된다.

**비유**: 파티션은 일기장 시리즈이고 세그먼트는 그중 한 권이다. 지금 쓰는 권(active segment)은 버리거나 정리할 수 없다. 쓰레기봉투로 보면, 꽉 차거나(`segment.bytes`) 수거일이 되면(`segment.ms`) 묶는다. 쓰는 중인 봉투는 수거하지 않는다.

**동작 원리**
- 파일 이름은 그 세그먼트의 첫 오프셋(base offset)이다. 예: `00000000000000004912.log`. 같은 이름의 `.index`, `.timeindex`가 짝으로 있다. 그 밖에 `leader-epoch-checkpoint`, `partition.metadata` 파일이 있다.
- 세그먼트는 크기(`log.segment.bytes`) 또는 시간(`log.roll.hours`) 중 먼저 오는 쪽에서 새 파일로 넘어간다. 토픽 단위 설정은 `segment.bytes`, `segment.ms`다.
- 리텐션은 닫힌 세그먼트 단위로 지운다. 그래서 트래픽이 적은 토픽은 `retention.ms`가 지나도 데이터가 남는다. 활성 세그먼트가 아직 안 닫혔기 때문이다.
- 파일 포맷은 레코드 배치(v2, magic 2)다. 배치 헤더에 base offset, 프로듀서 ID·epoch, 트랜잭션 여부가 있고, 레코드에는 키·값·헤더·타임스탬프 delta가 있다. 배치 헤더의 프로듀서 ID·epoch가 멱등성의 근거다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `log.segment.bytes` / 토픽 `segment.bytes` | 1GB | 크기 기준 롤링 |
| `log.roll.hours` / 토픽 `segment.ms` | 168 (7일) | 시간 기준 롤링 |
| `log.retention.hours` / 토픽 `retention.ms` | 168 (7일) | 삭제는 세그먼트 단위 |

**시험 함정**
- 저트래픽 토픽에서 리텐션이 안 먹으면 **토픽** `segment.ms`를 낮춘다. 브로커용 `log.segment.bytes`가 아니다. 판단 순서: 토픽 하나만이면 `log.`를 뺀 이름, 한가한 토픽이면 크기 대신 `ms`.
- 브로커 이름은 `log.` + 토픽 이름인 경우가 많다. 예외: 브로커 `message.max.bytes` ↔ 토픽 `max.message.bytes`.
- 배치를 출력하는 도구는 `kafka-dump-log.sh`다. `kafka-log-dirs.sh`는 파티션별 디스크 사용량을 보여 준다.

**실무 연결**
- 변경이 드문 테이블의 Debezium 토픽에서 7일 retention인데 더 오래된 이벤트가 보인다면 원인은 활성 세그먼트다. 해결책은 토픽 `segment.ms`를 1시간 정도로 낮추는 것이다.

**내가 헷갈렸던 점**
- 원인(활성 세그먼트)은 맞혔지만 해결책을 브로커용 `log.segment.bytes`로 답했다. 같은 실수가 이후 복습에서 3회 반복됐다. → "토픽이면 log. 빼고, 한가하면 ms". 정답은 토픽 `segment.ms`.

**더 깊이**: RecordBatch 실제 바이트(hexdump), 페이지 캐시·mmap, 헤더/데이터 비율, 네트워크 포장 → [D24 보너스 — 저장 구조 딥다이브](../../sessions/2026-12-10-bonus-storage.md)

---

## 인덱스: .index와 .timeindex

**한 줄 정의**: 세그먼트마다 `.index`(오프셋 → 파일 내 바이트 위치)와 `.timeindex`(타임스탬프 → 오프셋)가 있는 sparse 인덱스다.

**비유**: 두꺼운 책의 목차. "N쪽은 대략 이 위치"라는 표(.index)와 "이 날짜 이야기는 몇 쪽부터"라는 표(.timeindex).

**동작 원리**
- 모든 레코드가 아니라 `log.index.interval.bytes`마다 한 항목만 기록한다. 근처까지 점프한 뒤 순차로 스캔한다.
- 시각으로 찾을 때는 `.timeindex`에서 근처 오프셋을 찾고, `.index`로 바이트 위치를 찾은 뒤, `.log`를 순차 스캔한다.
- 이것을 쓰는 곳: 컨슈머 `offsetsForTimes()`, `kafka-consumer-groups --reset-offsets --to-datetime`(그룹이 비활성 상태여야 함), AdminClient `listOffsets(OffsetSpec.forTimestamp)`.
- 인덱스가 깨지면 브로커가 로그를 읽어서 다시 만든다.
- 타임스탬프 종류는 토픽 `message.timestamp.type`으로 정한다. CreateTime(기본, 프로듀서 시각) 또는 LogAppendTime(브로커 기록 시각). 프로듀서 시계가 틀리면 CreateTime 기반 검색과 리텐션이 어긋난다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `log.index.interval.bytes` | 4096 | 이 바이트마다 인덱스 한 칸 |
| `log.index.size.max.bytes` | 10485760 (10MB) | 인덱스 파일 최대 크기 |

**시험 함정**
- "09시부터 다시 읽기"에 먼저 쓰이는 파일은 `.timeindex`다. `.index`나 leader-epoch-checkpoint가 아니다.

**실무 연결**
- Iceberg sink를 "어제 09시부터" 재처리할 때 `--reset-offsets --to-datetime`이 빠른 이유가 timeindex다.

**내가 헷갈렸던 점**
- (D27 저녁 카드) `log.index.interval.bytes`·`log.index.size.max.bytes` 둘 다 모름. 질문: "로그 하나당 인덱스 하나?" → **세그먼트마다** .index/.timeindex 세트(파일명 = base offset). 인덱스는 세그먼트 생성 때 10MB로 미리 할당(mmap) → 꽉 차면 .log가 1GB 전이어도 roll → 닫힐 때 쓴 만큼만 남기고 trim. 숫자: 한 줄 8B, 1GB÷4KB≈26만 줄≈2MB라 기본값에선 인덱스 때문에 roll되는 일은 드묾. 요령: interval = 목차 간격(4KB), size.max = 목차 공책 두께(10MB). 토픽 이름은 `segment.index.bytes`.

---

## 로그 컴팩션과 툼스톤

**한 줄 정의**: `cleanup.policy=compact` 토픽은 키별로 최신 값만 남기고 옛 값을 지운다. 값이 null인 레코드(툼스톤)는 "이 키를 삭제"라는 표시다.

**비유**: 주소록. 같은 사람의 옛 주소는 지우고 최신 주소만 남긴다. "이 사람 삭제" 메모(툼스톤)는 다른 사람들도 지웠다는 걸 알 수 있게 잠시 남겼다가 버린다. 묘비는 하루 세워 둔다.

**동작 원리**
- 키별 최신 값을 보존한다. **오프셋은 바뀌지 않고**(구멍이 생긴다) 순서도 유지된다.
- 키가 없는(null key) 레코드는 compact 토픽에 쓸 수 없다. 브로커가 거절한다.
- 활성 세그먼트는 컴팩션하지 않는다. 로그는 이미 정리된 clean 부분과 정리 전인 dirty 부분으로 나뉜다. dirty 비율이 `min.cleanable.dirty.ratio` 이상이면 cleaner 스레드가 정리한다.
- `min.compaction.lag.ms`는 브레이크("너무 빨리 지우지 마")다. 쓴 뒤 이 시간 동안은 정리하지 않는다. `max.compaction.lag.ms`는 마감일("너무 늦게 지우지 마")이다. 이 시간이 지나면 dirty 비율과 상관없이 정리한다.
- 툼스톤은 `delete.retention.ms` 동안 남았다가 삭제된다. 컨슈머가 그 안에 읽어야 삭제 사실을 안다.
- `cleanup.policy=compact,delete`이면 키별 최신 값을 남기면서, `retention.ms`가 지난 세그먼트는 최신 값이라도 삭제한다.
- 컴팩션을 쓰는 곳: `__consumer_offsets`, Connect의 offsets/config/status 토픽, KTable 체인지로그.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `cleanup.policy` | delete | compact / compact,delete |
| `min.cleanable.dirty.ratio` | 0.5 | 이 비율 이상이면 정리 |
| `min.compaction.lag.ms` | 0 | 브레이크 |
| `max.compaction.lag.ms` | 무한 (Long.MAX) | 마감일 |
| `delete.retention.ms` | 86400000 (24시간) | 툼스톤 보존 시간 |

**시험 함정**
- 컴팩션 토픽에서도 **같은 키의 값이 여러 개 보일 수 있다**(활성 세그먼트나 아직 정리 안 된 dirty 구간). 보장은 "키당 최소한 최신 값은 남는다"이지 "키당 하나만 남는다"가 아니다.
- 오프셋이 다시 매겨지지 않는다. 활성 세그먼트가 먼저 정리되지도 않는다.
- 툼스톤 보존은 `delete.retention.ms`(1일)다. `retention.ms`(7일)는 delete 정책용이라 관계없다.
- 컨슈머가 `delete.retention.ms`보다 오래(예: 3일) 꺼져 있으면 툼스톤을 못 보고, 삭제된 키가 로컬 캐시에 남는다. 해결책은 최대 다운타임보다 `delete.retention.ms`를 크게 잡는 것이다.

**실무 연결**
- Debezium은 DELETE 이벤트 뒤에 툼스톤을 하나 더 보낸다(`tombstones.on.delete=true` 기본). 그래서 compact 토픽에서 그 키가 최종적으로 사라진다.
- 싱크(예: Iceberg)가 툼스톤을 버리려면 Connect Filter SMT와 `RecordIsTombstone` predicate를 함께 쓴다(9장).

**내가 헷갈렸던 점**
- 툼스톤 보존 설정을 계속 `retention.ms`(7일)로 답했다(4회). → "**delete** 표시의 retention" = `delete.retention.ms`, 묘비는 하루(24h).
- min/max.compaction.lag.ms가 처음엔 이해되지 않았다. → min은 브레이크(기본 0), max는 마감일(기본 무한). 타임라인으로 보면 "쓴 뒤 min 전에는 안 지움, max 지나면 무조건 정리 대상".

---
- 오해(D32 아침 모의 Q35): 압축 토픽에 key=null 레코드는 저장되고 영원히 남는다. → 정정: 브로커가 **InvalidRecordException**으로 거부(키 없으면 컴팩션 기준 없음). 톰스톤은 키 있음 + 값 null. 요령: "압축 토픽 = 키 없으면 입장 불가".

## 운영 CLI 한눈에

| 하고 싶은 것 | 명령 |
|---|---|
| 컨트롤러 리더·쿼럼 상태 | `kafka-metadata-quorum.sh describe --status` |
| 컨트롤러/옵저버 lag | `kafka-metadata-quorum.sh describe --replication` |
| ISR < Replicas 파티션 | `kafka-topics.sh --describe --under-replicated-partitions` |
| ISR < min.isr 파티션 | `kafka-topics.sh --describe --under-min-isr-partitions` |
| 리더 없는 파티션 | `kafka-topics.sh --describe --unavailable-partitions` |
| 선호 리더로 되돌리기 | `kafka-leader-election.sh --election-type PREFERRED --all-topic-partitions` |
| 파티션 끝(HW) 확인 | `kafka-get-offsets.sh --topic T --time -1` |
| 세그먼트 내용 출력 | `kafka-dump-log.sh --files <seg>.log --print-data-log` |
| 파티션별 디스크 사용량 | `kafka-log-dirs.sh --describe --topic-list T` |
| 시각으로 오프셋 되감기 | `kafka-consumer-groups.sh --reset-offsets --to-datetime ...` |

---

## 복습에서 새로 헷갈린 점

- (D28 아침 카드) 인덱스 파일 상한을 `log.segment.bytes`로 고름 → 본문(.log) 1 GB vs 목차(.index) `log.index.size.max.bytes` 10 MB. 이름에 index가 있어야 인덱스 설정, interval(4 KB)은 줄 간격.
- (D28 아침 질문) 컨트롤러(클러스터 전체 메타데이터, `__cluster_metadata`) ≠ 그룹 코디네이터(그룹 하나 담당 브로커, `__consumer_offsets` 파티션 리더) ≠ 그룹 리더(classic에서 배정 계산하는 컨슈머). "서버냐 내 앱이냐 / 전체냐 그룹 하나냐".

## 관련 노트

- [01-kafka-basics.md](01-kafka-basics.md) — 오프셋·파티션 기본
- [02-broker-topic-kraft.md](02-broker-topic-kraft.md) — 브로커/토픽 설정 이름, process.roles
- [03-producer.md](03-producer.md) — acks, 배치, 멱등성
- [04-consumer.md](04-consumer.md) — 커밋, lag, fetch.min.bytes / fetch.max.wait.ms
- [05-admin-client.md](05-admin-client.md) — electLeaders, listOffsets
- [07-reliability.md](07-reliability.md) — ISR·HW를 바탕으로 한 신뢰성 설정
- [08-exactly-once.md](08-exactly-once.md) — LSO, read_committed
- [09-connect.md](09-connect.md) — 컴팩션된 내부 토픽, 툼스톤 SMT

## 출처

- Broker configs (Kafka 4.1): https://kafka.apache.org/41/configuration/broker-configs/
- Consumer configs (Kafka 4.1): https://kafka.apache.org/41/configuration/consumer-configs/
- Producer configs (Kafka 4.1): https://kafka.apache.org/41/configuration/producer-configs/
- Operations (KRaft, metadata quorum tool): https://kafka.apache.org/41/operations/
- KIP-392 (follower fetching): https://cwiki.apache.org/confluence/display/KAFKA/KIP-392%3A+Allow+consumers+to+fetch+from+closest+replica
- 브로커 설정: https://kafka.apache.org/documentation/#brokerconfigs
- 토픽 설정: https://kafka.apache.org/documentation/#topicconfigs
- 로그 컴팩션: https://kafka.apache.org/documentation/#compaction
- 프로토콜(요청 헤더·API key): https://kafka.apache.org/protocol
- KIP-810 콘솔 프로듀서 null 값: https://cwiki.apache.org/confluence/display/KAFKA/KIP-810

### D25 오답 해설 질문 — 저트래픽과 컴팩션
- 컴팩션은 닫힌 세그먼트만 + `min.cleanable.dirty.ratio`(0.5) 넘은 로그만 → 저트래픽이면 몇 주씩 안 돌 수 있음. `max.compaction.lag.ms`로 마감일 지정(필요하면 활성 세그먼트 강제 roll). 쓰레기통 반 차야 수거 vs "하루 한 번은 무조건 수거".
