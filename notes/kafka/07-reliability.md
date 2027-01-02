---
title: "7장 신뢰성 있는 데이터 전달 (Reliable Data Delivery)"
chapter: 7
days: [D11, D12]
updated: 2026-12-05
---

# 7장 신뢰성 있는 데이터 전달

## 개요

신뢰성은 켜고 끄는 기능 하나가 아니다. 브로커(RF·랙·unclean 선출·min.insync.replicas), 프로듀서(acks·재시도·에러 처리), 컨슈머(커밋 시점·재시도 패턴) 설정을 **조합해서** 맞추는 트레이드오프다. 신뢰성을 올리면 가용성·처리량·지연·비용 중 무언가를 내준다. 1부(D11)는 "브로커가 무엇을 약속하나", 2부(D12)는 "클라이언트가 그 약속을 깨지 않으려면 무엇을 지켜야 하나"와 그것을 검증하는 방법이다. 6장의 ISR·HW 개념 위에 쌓이는 장이고, Kafka 4.x(KRaft, 멱등성 기본 on) 기준으로 정리했다.

## 그림으로 보기

```mermaid
flowchart TD
  S["acks=all로 전송"] --> Q{"ISR 수 ≥ min.insync.replicas?"}
  Q -- "아니오" --> E["NotEnoughReplicas<br/>(재시도 가능, delivery.timeout.ms까지)"]
  Q -- "예" --> W["리더 기록 → ISR 전원 복제 대기"]
  W --> OK["ack → 커밋된 메시지<br/>ISR 하나라도 살아 있으면 유실 없음"]
  X["ISR 전원 다운"] --> U{"unclean.leader.election.enable?"}
  U -- "false (기본)" --> OFF["파티션 offline (유실 없음)"]
  U -- "true" --> LOSS["ISR 밖 복제본이 리더 (유실 가능)"]
```

## 목차

1. [카프카의 신뢰성 보장](#카프카의-신뢰성-보장)
2. [복제 계수와 랙 배치](#복제-계수와-랙-배치)
3. [unclean leader election](#unclean-leader-election)
4. [min.insync.replicas](#mininsyncreplicas)
5. [디스크 flush와 지속성](#디스크-flush와-지속성)
6. [신뢰성 있는 프로듀서 설정](#신뢰성-있는-프로듀서-설정)
7. [프로듀서 에러 처리](#프로듀서-에러-처리)
8. [컨슈머 커밋 신뢰성](#컨슈머-커밋-신뢰성)
9. [컨슈머 재시도 패턴](#컨슈머-재시도-패턴)
10. [신뢰성 검증](#신뢰성-검증)
11. [3AZ 표준 조합 요약](#3az-표준-조합-요약)

---

## 카프카의 신뢰성 보장

**한 줄 정의**: 카프카가 약속하는 것은 네 가지다. 파티션 내 순서, "커밋된 메시지"의 정의, 커밋된 메시지의 보존, 컨슈머는 커밋된 것만 읽는다는 것.

**비유**: 택배사 약관. "모든 택배를 지킨다"가 아니라 "접수 완료 도장이 찍힌 택배는 창고 하나라도 살아 있으면 잃어버리지 않는다"고 약속한다.

**동작 원리**
1. **파티션 안에서만** 순서를 보장한다. 같은 프로듀서가 A 다음에 B를 쓰면 오프셋도 A < B다.
2. **커밋된 메시지(committed)** 는 리더와 ISR 전원에 기록된 메시지다. 프로듀서는 acks로 언제 "성공" 응답을 받을지 고른다.
3. 커밋된 메시지는 ISR 복제본이 하나라도 살아 있으면 잃지 않는다.
4. 컨슈머는 커밋된 메시지만 읽는다(HW 미만, 6장 참고).

**시험 함정**
- 토픽 전체(파티션 간) 순서는 보장하지 않는다.
- 컨슈머는 리더가 쓰자마자 읽을 수 없다. HW 미만까지만 읽는다.
- 여기서 "커밋"은 메시지 커밋(ISR 복제 완료)이다. 컨슈머 오프셋 커밋과 다르다.

**실무 연결**
- Debezium CDC는 "유실 0"이 목표라 RF, min.insync.replicas, acks=all의 조합이 핵심이다.

---

## 복제 계수와 랙 배치

**한 줄 정의**: `replication.factor`(RF)는 파티션 사본 수이고, `broker.rack`은 사본을 서로 다른 랙/AZ에 나눠 두게 하는 브로커 위치 정보다.

**비유**: 중요한 서류 사본을 몇 장 만들고(RF), 같은 금고가 아니라 다른 건물(AZ)에 나눠 둔다(rack).

**동작 원리**
- RF=N이면 N−1대 장애까지 데이터가 보존된다. 일반적인 권장값은 3이다. 대가로 디스크를 N배 쓰고 복제 트래픽이 생긴다.
- `broker.rack`을 AZ로 지정하면 토픽을 만들 때 복제본을 서로 다른 랙에 배치한다(rack-aware placement). AZ 하나가 통째로 죽어도 데이터가 살아남는다.
- 같은 `broker.rack`이 팔로워 읽기(6장)에도 쓰인다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `default.replication.factor` (브로커) | 1 | 토픽 생성 시 RF를 안 주면 이 값 |
| `broker.rack` | null | AZ 지정 → 복제본 분산 배치 |

**시험 함정**
- 기본 RF는 1이다. 운영에서는 명시적으로 3을 쓴다.
- 브로커 수보다 큰 RF로 토픽을 만들면 실패한다(AdminClient에서는 `ExecutionException` 안에 `InvalidReplicationFactorException`).

**실무 연결**
- MSK 3-AZ 클러스터는 `broker.rack`이 AZ ID로 자동 설정되어 있다. RF=3이면 AZ마다 하나씩 들어간다.

---

## unclean leader election

**한 줄 정의**: ISR 복제본이 모두 사라졌을 때, ISR 밖(뒤처진) 복제본을 리더로 세울지 정하는 설정이다. 기본은 false여서 세우지 않고 기다린다.

**비유**: 회의 의장(리더)이 쓰러졌는데 회의록을 끝까지 따라 적은 사람(ISR)이 아무도 없다. ① 그 사람들이 돌아올 때까지 회의를 멈춘다(일관성, 기본). ② 회의록이 뒤처진 사람을 의장으로 세우고 진행한다(가용성, 그사이 기록은 유실).

**동작 원리**
- false(기본)이면 리더 후보가 없을 때 파티션이 **오프라인**이 된다(읽기·쓰기 모두 불가). ISR이었던 복제본이 돌아오기를 기다린다.
- true이면 out-of-sync 복제본이 리더가 된다. 가용성은 회복되지만, **커밋된 메시지가 유실되고** 컨슈머마다 서로 다른 데이터를 볼 수 있다. 옛 리더가 돌아오면 새 리더 기준으로 자기 로그를 잘라낸다(truncate). 새 리더에 없던 메시지는 영구히 사라진다.
- 브로커 설정이면서 같은 이름의 토픽 설정이기도 하다. 파티션 하나만 비상 복구하려면 `kafka-leader-election.sh --election-type unclean --topic T --partition N`을 쓴다(클러스터 기본값은 그대로 둠).
- Kafka 4.x에는 KIP-966 ELR(Eligible Leader Replicas)이 있다. ISR에서 빠졌지만 HW까지는 가진 복제본을 "안전한 후보"로 추적한다. 4.1부터 새 클러스터에서 기본 활성이다. 시험의 핵심은 여전히 "기본 false = 일관성 우선"이다.
- 📕 책과의 차이: 2판은 ZooKeeper 컨트롤러 기준으로 설명하고 ELR은 다루지 않는다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `unclean.leader.election.enable` (브로커·토픽) | false | true = 가용성↑, 커밋 메시지 유실·불일치 |

**시험 함정**
- preferred election(정상 작업, 선호 리더로 되돌림)과 unclean election(유실 감수 비상 수단)을 혼동하지 않는다.
- "오프라인"(리더 없음, 읽기도 안 됨)과 "min.isr 부족"(리더 있음, 쓰기만 거절)은 다른 상태다.
- 리더 없는 파티션의 지표는 `OfflinePartitionsCount`, CLI는 `--unavailable-partitions`다.

**실무 연결**
- 로그·지표처럼 일부 유실을 감수하고 가용성이 더 중요한 토픽만 true를 검토한다. CDC·결제 토픽은 false를 유지한다.

**내가 헷갈렸던 점**
- 리더 쏠림 복구에 reassign을 골랐다(6장과 같은 실수). → 데이터 손실 위험 없이 리더만 되돌리는 것은 `--election-type preferred`다. unclean은 유실을 감수할 때, reassign은 데이터를 옮길 때 쓴다.

---

## min.insync.replicas

**한 줄 정의**: acks=all 쓰기를 받아 줄 최소 ISR 수다. ISR이 이 값보다 적으면 리더가 쓰기를 거절한다.

**비유**: 접수 완료로 인정하려면 도장이 최소 몇 개 찍혀야 하는지 정한 것이다. 도장 찍을 사람이 그보다 적으면 접수 자체를 거절한다. 도장 검사는 acks=all일 때만 한다.

**동작 원리**
- **acks=all일 때만** 의미가 있다. acks=1이나 0이면 무시된다.
- ISR < min.isr이면 `NotEnoughReplicasException`(재시도 가능)이 난다. 기록한 뒤에 ISR이 줄어들면 `NotEnoughReplicasAfterAppendException`이 난다.
- 프로듀서는 재시도를 계속하다가 `delivery.timeout.ms`(120초)가 지나면 콜백에 `TimeoutException`을 받는다.
- 쓰기가 거절되는 동안에도 **읽기는 계속 된다.** 이미 커밋된 데이터는 리더에서 읽을 수 있다. 파티션이 사실상 읽기 전용이 된다.
- 쓰기를 유지하며 버틸 수 있는 장애 수 = RF − min.isr. RF3·min2면 1대.
- acks=all은 "복제본 전부"가 아니라 "**현재 ISR 전부**"다. min.isr=1(기본)이면 ISR이 리더 하나로 줄었을 때 acks=all도 리더 혼자 확인하고 성공한다. 그 상태에서 리더가 죽으면 유실된다. 그래서 min.isr 2 이상과 짝을 지어야 한다.
- 토픽 설정은 동적이라 `kafka-configs.sh ... --entity-type topics --entity-name T --alter --add-config min.insync.replicas=2`를 하면 재시작 없이 바로 적용된다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `min.insync.replicas` (브로커·토픽) | 1 | acks=all일 때만 적용 |
| `delivery.timeout.ms` (프로듀서) | 120000 | NotEnoughReplicas 재시도의 최종 상한 |

**시험 함정**
- RF = min.isr(예: 3/3)이면 롤링 재시작으로 1대만 내려가도 쓰기가 불가능하다. 보통 RF−1로 잡는다.
- min.isr 부족이어도 리더는 있다. 쓰기만 거절되고 읽기는 된다.
- `NotEnoughReplicasException`은 **retriable**이다. 즉시 실패가 아니라 delivery.timeout.ms까지 재시도한다.
- CLI 신호등: 🟡 `--under-replicated-partitions`(ISR < RF), 🟠 `--under-min-isr-partitions`(ISR < min.isr), `--at-min-isr-partitions`(딱 최소치, 한 대만 더 죽으면 위험), 🔴 `--unavailable-partitions`(리더 없음).
- 지표: `UnderMinIsrPartitionCount`, `UnderReplicatedPartitions`, `OfflinePartitionsCount`.

**실무 연결**
- MSK 3AZ 권장 구성은 RF 3 / min.isr 2 / 프로듀서 acks=all이다. `UnderMinIsrPartitionCount`와 `OfflinePartitionsCount`에 알람을 건다.
- Debezium 소스 커넥터가 NOT_ENOUGH_REPLICAS로 재시도만 계속한다면 커넥터가 아니라 브로커 상태부터 본다.

**내가 헷갈렸던 점**
- "ISR이 min.isr 아래인 파티션"을 묻는 주관식에서 `--under-min-isr-partitions`를 몰랐다. "리더 없음"을 `--under-min-isr`로 고른 적도 있다. → min.insync에서 따온 'min-isr'. 리더가 있고 ISR만 부족하면 주황, 리더가 없으면 빨강 unavailable.
- (D28 아침 카드) 기본값을 2로 고름 → Apache Kafka 기본은 **1**(2는 실무 권장, MSK 구성값). 기본값 삼총사 num.partitions·default.replication.factor·min.insync.replicas 전부 1. 기본값이면 ISR=리더 혼자여도 acks=all 성공.

---

## 디스크 flush와 지속성

**한 줄 정의**: 카프카는 메시지마다 fsync를 강제하지 않는다. OS 페이지 캐시에 쓰고, 지속성은 **복제**(서로 다른 랙)로 확보한다.

**비유**: 메모장(페이지 캐시)에 적어 두고 일기장(디스크)에는 나중에 옮겨 적는다. 메모장이 날아가도 다른 사람(복제본)이 같은 내용을 갖고 있으니 괜찮다는 설계다.

**동작 원리**
- 브로커 `log.flush.interval.messages` / `log.flush.interval.ms`(토픽 `flush.messages` / `flush.ms`)의 기본값은 사실상 무한(Long.MAX_VALUE)이다. 강제 flush를 하지 않는다는 뜻이다.
- 강제 flush를 켜면 처리량이 크게 떨어진다.
- 그래서 "acks=all 성공"은 "ISR의 페이지 캐시에 있다"는 뜻이지 "디스크에 fsync됐다"는 뜻이 아니다. 모든 복제본이 동시에 전원을 잃으면 유실될 수 있다. 그래서 랙 분산이 진짜 지속성이다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `log.flush.interval.messages` / `flush.messages` | Long.MAX_VALUE | 사실상 강제 flush 없음 |
| `log.flush.interval.ms` / `flush.ms` | Long.MAX_VALUE | 사실상 강제 flush 없음 |

**시험 함정**
- "메시지마다 fsync", "5초마다 fsync"는 틀렸다. 강제 flush가 없고, OS와 복제에 맡긴다.

**실무 연결**
- MSK에서 AZ 분산(RF 3)이 디스크 fsync 튜닝보다 훨씬 중요한 이유다.

**내가 헷갈렸던 점**
- fsync의 f가 무엇인지 물었다. → file synchronize. 파일 내용을 디스크에 확실히 내려쓰는 시스템 콜이다.

---

## 신뢰성 있는 프로듀서 설정

**한 줄 정의**: acks=all, 멱등성, 재시도, 그리고 재시도 마감인 delivery.timeout.ms의 조합이다. Kafka 3.0 이후로는 기본값이 이미 이 조합이다.

**비유**: 등기우편. ① 수령 확인 도장(acks=all) ② 안 오면 다시 보내기(retries) ③ 같은 편지가 두 번 도착해도 한 번만 접수(멱등성) ④ 재발송 마감일(delivery.timeout.ms).

**동작 원리**
- 브로커가 아무리 RF 3·min.isr 2여도 프로듀서가 acks=1이면 리더만 받고 죽는 순간 유실된다. **acks=all이 신뢰성의 출발점**이다.
- 재시도 횟수보다 `delivery.timeout.ms`로 **총 시간**을 제한하는 것이 권장 방식이다.
- 멱등성 없이 재시도하면 중복이 생긴다(브로커는 썼는데 응답이 유실된 경우). 멱등성을 켜면 같은 (producerId, 시퀀스)를 걸러 내고 파티션 내 순서도 유지된다.
- 멱등성을 끄고 in-flight > 1에서 재시도하면 순서가 뒤바뀔 수 있다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `acks` | all | 3.0+ 기본 |
| `enable.idempotence` | true | 3.0+ 기본. 조건 acks=all·retries>0·in-flight≤5 |
| `retries` | 2147483647 | 실제 상한은 delivery.timeout.ms |
| `delivery.timeout.ms` | 120000 | ≥ linger.ms + request.timeout.ms여야 함 |
| `request.timeout.ms` | 30000 | 요청 하나의 응답 대기 |
| `max.in.flight.requests.per.connection` | 5 | 멱등성 on이면 5까지 순서 보장 |

**시험 함정**
- `delivery.timeout.ms < linger.ms + request.timeout.ms`이면 프로듀서를 만들 때 `ConfigException`이 난다(예: 20000 < 5 + 30000).
- retries=MAX_INT여도 무한히 재시도하지 않는다. delivery.timeout.ms가 총 시간 상한이다.
- `enable.idempotence=true`를 **명시**하고 acks=1을 주면 `ConfigException`이다. **미설정**(기본 true)에 acks=1이면 멱등성이 조용히 꺼진다.
- min.isr은 acks=all일 때만 동작하므로, RF3·min2 토픽이라도 acks=1이면 리더 장애 시 유실될 수 있다.

**실무 연결**
- Debezium이 돌아가는 Kafka Connect 워커의 producer도 acks=all로 둔다. MSK 브로커 설정만 믿지 말고 클라이언트 acks를 확인한다.

**내가 헷갈렸던 점**
- 명시적 `enable.idempotence=true` + `acks=1`을 "조용히 꺼짐"으로 골랐다. → 명시하면 충돌이라 ConfigException, 미설정이면 조용히 off.

---

## 프로듀서 에러 처리

**한 줄 정의**: 재시도 가능한(RetriableException) 에러는 프로듀서가 delivery.timeout.ms까지 자동으로 재시도한다. 재시도 불가능한 에러는 즉시 콜백/Future로 돌아온다. 어느 쪽이든 **콜백에서 확인하는 것은 앱의 몫**이다.

**비유**: 택배 반송 사유. "수취인 부재"(일시적)는 다시 보내면 되지만, "주소 형식 오류"(영구적)는 몇 번을 보내도 실패한다.

**동작 원리**
- 재시도 가능: `NotLeaderOrFollowerException`(리더가 바뀜), `NotEnoughReplicasException`, 네트워크 타임아웃 → 자동 재시도.
- 재시도 불가: `RecordTooLargeException`, `SerializationException`, `TopicAuthorizationException` 같은 인증·인가 실패, `InvalidTopicException` → 즉시 에러.
- 자동 재시도가 delivery.timeout.ms 안에 끝나지 않으면 콜백에 `TimeoutException`이 온다.
- "send()를 호출했으니 끝"이 가장 흔한 유실 원인이다. 콜백에서 exception을 확인하고 로그·알림·별도 저장(DLQ 등)을 한다.

```java
producer.send(record, (md, ex) -> {
    if (ex != null) log.error("send failed", ex);   // 이 줄이 없으면 조용히 유실
});
```

**시험 함정**
- 프로듀서가 자동으로 재시도하지 **않는** 것은 `RecordTooLargeException`이다. NotLeader와 NotEnoughReplicas는 재시도한다.
- buffer.memory가 가득 차면 send()가 `max.block.ms`(60초)까지 막힌 뒤 TimeoutException을 던진다. 레코드를 버리거나 영원히 막히지 않는다.

**실무 연결**
- Kafka Connect에서는 `errors.tolerance`와 DLQ가 이 역할을 맡는다(9장).

---

## 컨슈머 커밋 신뢰성

**한 줄 정의**: 컨슈머가 읽는 것 자체는 안전하다(HW 미만). 위험은 **오프셋 커밋 시점**에 있다. 처리한 다음에 커밋하는 것이 기본이다.

**비유**: 책갈피. 읽기 전에 책갈피를 옮기면(먼저 커밋) 중간에 졸았을 때 안 읽은 쪽을 건너뛴다(유실). 다 읽고 옮기면 최악의 경우 몇 쪽을 다시 읽는다(중복).

**동작 원리**
- 처리 전 커밋은 **at-most-once**다. 0번 또는 1번 처리되고, 크래시 때 유실된다.
- 처리 후 커밋은 **at-least-once**다. 처리 후 커밋 전에 죽으면 마지막 커밋 위치부터 다시 읽어 중복된다. 그래서 멱등 처리와 짝을 짓는다.
- 커밋 값은 "다음에 읽을 오프셋"(마지막 처리 + 1)이다.
- `enable.auto.commit=true`는 **다음 poll() 때 직전 poll 결과를** 커밋한다. 같은 스레드에서 처리를 끝내고 poll하면 at-least-once다. 하지만 **다른 스레드 풀에 넘기면 처리 전에 커밋될 수 있어 유실 위험**이 있다.
- commitSync는 성공하거나 재시도 불가 에러가 날 때까지 재시도한다. commitAsync는 재시도하지 않는다(옛 커밋이 새 커밋을 덮을 수 있어서). 그래서 루프 안에서는 commitAsync, 종료 시 finally에서 commitSync를 쓴다.
- 리밸런스 직전 `onPartitionsRevoked`에서 커밋한다. `onPartitionsLost`에서는 커밋하지 않는다.
- `auto.offset.reset` 기본은 latest라서 새 그룹은 과거 데이터를 못 본다. 유실이 싫으면 earliest.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `enable.auto.commit` | true | poll() 안에서 직전 반환분까지 커밋 |
| `auto.commit.interval.ms` | 5000 | 자동 커밋 주기(5초) |
| `auto.offset.reset` | latest | 커밋이 없거나 범위 밖일 때만 적용 |
| `max.poll.interval.ms` | 300000 | poll 사이 최대 간격(5분) |

**시험 함정**
- poll → commitSync → process 순서에서 처리 중 크래시가 나면 **at-most-once**(유실)다. 고치려면 커밋을 처리 뒤로 옮긴다.
- 처리 후 커밋이 exactly-once가 아닌 이유는 커밋 전에 죽으면 다시 처리되기 때문이다.
- 다른 스레드에서 처리 + auto commit의 주된 위험은 중복이 아니라 **유실**이다.

**실무 연결**
- Iceberg sink는 외부 저장소에 쓴 뒤 커밋하므로 중복이 생길 수 있다. upsert나 멱등 쓰기가 필요하다.
- 일부러 at-most-once를 쓰는 경우도 있다. 푸시·SMS(두 번 가면 더 나쁨), 위치·시세(최신값만 의미), 샘플 메트릭이 그런 예다. 기본은 at-least-once + 멱등이다.

**내가 헷갈렸던 점**
- poll → commit → process 크래시 문제에서 해결책(처리 후 커밋)은 맞혔지만 시멘틱 이름을 "아무 시멘틱 아님"이라고 썼다. → 처리 전 커밋 = **at-most-once**(0~1번, 유실), 처리 후 커밋 = at-least-once(중복 → 멱등).
- "책갈피 먼저 꽂기를 실제로 쓰나?"라고 물었다. → 위 실무 연결의 경우들. auto commit + 비동기 스레드는 의도치 않게 at-most-once가 되는 함정이다.
- `auto.commit.interval.ms` 기본값을 1분, 500ms로 틀린 적이 있다(500ms는 fetch.max.wait.ms). 의미를 "자동 커밋 옵션"이라고 쓴 적도 있다. → "책갈피는 5초, 버스는 반 초". interval은 **주기**이고, 스위치는 `enable.auto.commit`이다.

---

## 컨슈머 재시도 패턴

**한 줄 정의**: 일시적 장애에는 pause()/resume()으로 그룹 멤버십을 유지한다. 영구 실패는 재시도 토픽이나 DLQ로 보내고 다음으로 진행한다.

**비유**: 계산대에서 카드 승인이 안 되는 손님. ① 줄 전체를 멈추고 잠깐 기다린다(pause). ② 옆 대기석으로 보내고 다음 손님을 처리한다(재시도 토픽). ③ 끝내 안 되면 매니저에게 넘긴다(DLQ).

**동작 원리**
- 일시 오류(DB가 잠깐 다운)일 때 poll 루프에서 sleep하면 `max.poll.interval.ms`(5분)를 넘겨 그룹에서 쫓겨난다.
- 대신 `consumer.pause(assignment)`를 호출하고 poll을 계속 호출한다. 빈 결과가 오지만 그룹에는 남아 있다. 복구되면 `resume(Collection<TopicPartition>)`을 호출한다. 실패한 레코드는 `seek()`으로 되돌려 다시 처리할 수 있다.
- 순서가 덜 중요하면 실패 레코드를 **재시도 토픽**에 쓰고 커밋한다. 별도 컨슈머가 지연 재처리한다. 영구 실패는 **DLQ**(dead letter queue) 토픽으로 보낸다.
- 컨슈머 쪽 상태(집계 등)를 오프셋과 원자적으로 관리하려면 트랜잭션이나 Streams가 필요하다(8장).

**시험 함정**
- pause()는 리밸런스를 일으키지 않는다. 하지만 리밸런스 뒤 새로 받은 파티션은 pause 상태가 아니다. 필요하면 `onPartitionsAssigned`에서 다시 pause한다.
- unsubscribe()나 sleep은 정답이 아니다. "가져오기는 멈추되 그룹에는 남아야 한다"면 pause + poll 계속이다.

**실무 연결**
- Iceberg/DB 싱크에서 대상 시스템이 잠깐 장애일 때 pause/resume 패턴을 쓴다. Connect에서는 errors.tolerance와 DLQ 토픽이 같은 역할을 한다.

---

## 신뢰성 검증

**한 줄 정의**: 설정 검증(verifiable 도구 + 장애 주입), 앱 검증(실제 코드로 장애 시험), 운영 모니터링(에러율·lag·URP)의 3단계다.

**비유**: 소방 훈련. 설비 점검(설정 검증) → 실제 대피 훈련(장애 주입) → 평소의 화재 감지기(모니터링).

**동작 원리**
- **설정 검증**: `kafka-verifiable-producer.sh`와 `kafka-verifiable-consumer.sh`로 순번이 붙은 메시지를 쓰고 읽으면서 빠진 것과 중복을 확인한다. 이때 리더 선출, 브로커 롤링 재시작, 컨트롤러 재시작, unclean 선출 같은 장애를 주입한다.
- **앱 검증**: 클라이언트 연결 끊김, 롤링 재시작, 컨슈머 재시작, 리밸런스 중 동작을 실제 코드로 시험한다(chaos 테스트, Trogdor).
- **운영 모니터링**: 프로듀서 `record-error-rate`·`record-retry-rate`, 컨슈머 **consumer lag**(`records-lag-max`, Burrow 등), 브로커 under-replicated·offline partitions, end-to-end 지연(생산 시각 vs 소비 시각).

```bash
kafka-verifiable-producer.sh --bootstrap-server localhost:9092 --topic orders --max-messages 10000 --acks -1
kafka-verifiable-consumer.sh --bootstrap-server localhost:9092 --topic orders --group-id verify
# 실행 중 브로커 재시작 → acked 수와 consumed 수·누락 비교
```

**시험 함정**
- 처리량 측정은 `kafka-producer-perf-test.sh`, 유실·중복 검증은 verifiable 도구다. 용도가 다르다.
- 컨슈머가 프로듀서를 못 따라가는지 보는 가장 좋은 신호는 consumer lag이다. retry rate나 URP가 아니다.

**실무 연결**
- MSK CloudWatch: `OfflinePartitionsCount`, `UnderReplicatedPartitions`, `UnderMinIsrPartitionCount`, 컨슈머 그룹 `SumOffsetLag`.

---

## 3AZ 표준 조합 요약

| 계층 | 설정 | 값 | 이유 |
|---|---|---|---|
| 토픽 | `replication.factor` | 3 | AZ마다 하나 |
| 브로커 | `broker.rack` | AZ ID | 복제본 AZ 분산(MSK 자동) |
| 토픽 | `min.insync.replicas` | 2 | 1대 장애까지 쓰기 유지 |
| 브로커·토픽 | `unclean.leader.election.enable` | false | 유실보다 대기 |
| 프로듀서 | `acks` / `enable.idempotence` | all / true | 기본값 유지 |
| 프로듀서 | `delivery.timeout.ms` | 120000 | 재시도 총 시간 |
| 프로듀서 | 콜백 | exception 확인 | 조용한 유실 방지 |
| 컨슈머 | 커밋 위치 | 처리 후 | at-least-once + 멱등 처리 |

장애 시나리오 (RF3 / min.isr 2 / acks=all):
- 1대 다운: ISR 2 ≥ 2 → 쓰기·읽기 정상(URP 🟡).
- 2대 다운: ISR 1 < 2 → 쓰기는 NotEnoughReplicas 재시도 후 TimeoutException, 읽기는 정상(under-min-isr 🟠).
- ISR 전원 다운, 뒤처진 복제본만 생존: 파티션 오프라인(unavailable 🔴). unclean 선출을 하지 않는 한 기다린다.

---

## 복습에서 새로 헷갈린 점

- (D20 저녁 복습) acks=all 응답 시점을 'ISR 전체 fsync'로 고름 → 정답은 **ISR 전체의 OS 페이지 캐시**(fsync는 OS에 맡김). 내구성은 디스크가 아니라 복제로 지킴 → ISR 전체가 동시에 전원을 잃으면 유실 가능.
- (D47 아침 복습) 파티션을 유지한 채 새 레코드만 멈추는 방법을 '그룹을 나갔다 다시 들어오기'로 고름 → 정답은 **pause() + poll() 계속**. 그룹을 나가면 컨슈머 그룹 리밸런스로 파티션이 넘어간다.

## 관련 노트

- [01-kafka-basics.md](01-kafka-basics.md) — 파티션·오프셋 기본
- [02-broker-topic-kraft.md](02-broker-topic-kraft.md) — 브로커/토픽 설정 이름
- [03-producer.md](03-producer.md) — acks, 멱등성, delivery.timeout.ms, max.block.ms
- [04-consumer.md](04-consumer.md) — 커밋 API, 리밸런스 리스너, max.poll.interval.ms
- [05-admin-client.md](05-admin-client.md) — electLeaders(PREFERRED/UNCLEAN), ExecutionException
- [06-internals.md](06-internals.md) — ISR, HW, 팔로워 fetch
- [08-exactly-once.md](08-exactly-once.md) — 트랜잭션으로 at-least-once 넘어서기
- [09-connect.md](09-connect.md) — errors.tolerance, DLQ

## 출처

- 브로커 설정: https://kafka.apache.org/documentation/#brokerconfigs
- 토픽 설정: https://kafka.apache.org/documentation/#topicconfigs
- 설계 — 복제·unclean 리더 선출·가용성과 지속성: https://kafka.apache.org/documentation/#design_replicatedlog
- Eligible Leader Replicas (4.1): https://kafka.apache.org/41/operations/eligible-leader-replicas/
- KIP-966 Eligible Leader Replicas: https://cwiki.apache.org/confluence/spaces/KAFKA/pages/263426970/KIP-966+Eligible+Leader+Replicas
- KIP-351 --under-min-isr option: https://cwiki.apache.org/confluence/display/KAFKA/KIP-351:+Add+--under-min-isr+option+to+describe+topics+command
- Basic Kafka Operations (leader election, topic tools): https://kafka.apache.org/44/operations/basic-kafka-operations/
- Apache Kafka Producer Configs (4.1): https://kafka.apache.org/41/configuration/producer-configs/
- Apache Kafka Consumer Configs (4.1): https://kafka.apache.org/41/configuration/consumer-configs/
- KafkaConsumer Javadoc (pause/resume, commitSync/commitAsync): https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html
- O'Reilly Kafka: The Definitive Guide 2nd ed. 7장 목차: https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/
