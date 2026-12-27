# 13장 · Monitoring Kafka — 카프카 모니터링하기

🎬 [영상](https://claude.ai/artifact/4MPudasHiAvEgBeQ3yvhqJ) · 🃏 [그림카드](https://claude.ai/artifact/6HwGt4SkrJF4u7ejMgyZzK) — claude.ai에서 열려요

!!! abstract "이 장 한 줄"
    "무엇을 재고, 언제 사람을 깨울까"를 다루는 장이에요. **지표 기초**(어디서 꺼내나·경보용 vs 진단용) → **SLO**(사용자가 느끼는 품질을 숫자로) → **브로커 지표**(클러스터 건강 진단) → **클라이언트 지표**(프로듀서·컨슈머) → **lag 모니터링** → **종단 간(end-to-end) 모니터링** 순서로 가요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x(KRaft 컨트롤러 지표, ZooKeeper 지표 삭제)로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 지표 기초<br/>JMX · 경보 vs 진단"] --> B["② SLO<br/>SLI · SLO · SLA"]
  B --> C["③ 브로커 지표<br/>클러스터 진단"]
  C --> D["④ 토픽·JVM·OS·로그"]
  D --> E["⑤ 클라이언트 지표<br/>프로듀서 · 컨슈머 · 쿼터"]
  E --> F["⑥ lag 모니터링"]
  F --> G["⑦ 종단 간 모니터링"]
```

---

## ① 지표 기초 — 어디서, 무엇을

| 질문 | 요점 |
|---|---|
| 지표는 어디서? | 브로커·클라이언트 모두 **JMX**(MBean)로 내보내요. 원격 JMX는 기본 꺼짐 → `JMX_PORT` 환경 변수로 켜요. 보통 JMX exporter(Prometheus)·Datadog 에이전트가 긁어 가요 |
| 카프카 밖 지표 | 디스크·CPU·네트워크(OS), 그리고 "밖에서 본" 지표(외부 lag 모니터, 합성 트래픽) |
| 경보용 vs 진단용 | **경보** = 짧은 목록, 사람이 바로 움직여야 하는 것. **진단** = 많아도 됨, 원인을 찾을 때 대시보드로 |
| 사람 vs 자동화 | 사람에게는 적고 명확한 신호, 자동화(오토 스케일·재시작)에는 많은 원시 지표 |
| 건강 확인 | 프로세스가 살아 있는지(포트 응답) + "보고되는 지표가 끊기지 않았는지"를 함께 봐요 |

```
지표가 '없음'도 신호예요.
브로커가 죽으면 그 브로커의 지표도 사라져요 → 경보는 "값이 나쁨"과 "값이 안 옴"을 둘 다 잡아야 해요.
```

## ② SLO — 사용자가 느끼는 품질을 숫자로

| 용어 | 뜻 | 예 |
|---|---|---|
| **SLI**(지표) | 품질을 재는 값 | 요청 중 1초 안에 성공한 비율 |
| **SLO**(목표) | SLI의 목표치 + 기간 | 30일 동안 99.9%가 1초 안에 성공 |
| **SLA**(계약) | SLO를 못 지키면 보상하는 약속 | 크레딧 환불 |

- 좋은 SLI는 **사용자 쪽에서 본 것**(가용성·지연·품질)이에요. 브로커 CPU 같은 내부 지표는 SLI가 아니라 원인 진단용이에요.
- 경보는 SLO를 **얼마나 빨리 깎아 먹고 있나**(error budget 소진 속도, burn rate)로 거는 게 좋아요. "CPU 80%"보다 덜 시끄럽고, 사용자 영향과 바로 이어져요.

## ③ 브로커 지표 — 클러스터 진단

책이 강조하는 순서: **먼저 클러스터 전체 문제인지, 브로커 하나 문제인지**를 가린다.

```
한 브로커만 이상하다  → 그 브로커의 디스크·네트워크·GC·하드웨어
여러 브로커가 이상하다 → 트래픽 급증, 요청 쏠림(파티션·리더 불균형), 설정 변경
```

| 지표 (MBean 이름 끝) | 정상 | 이상하면 |
|---|---|---|
| `UnderReplicatedPartitions` | 0 | 복제가 덜 된 파티션 — 브로커 다운·느린 디스크. **먼저 보는 지표** |
| `OfflinePartitionsCount` (컨트롤러) | 0 | 리더 없는 파티션 → 읽기·쓰기 불가. **가장 심각** |
| `ActiveControllerCount` | 클러스터 합 **정확히 1** | 0 = 활성 컨트롤러 없음 |
| `RequestHandlerAvgIdlePercent` | 높을수록 좋음(대략 0.3 이상 목표) | 낮으면 요청 처리(I/O) 스레드가 바쁨 |
| `NetworkProcessorAvgIdlePercent` | 높을수록 좋음 | 낮으면 네트워크 스레드가 바쁨 |
| `BytesInPerSec` / `BytesOutPerSec` / `MessagesInPerSec` | 추세로 봄 | 급증·급감 = 트래픽 변화 |
| `LeaderCount` / `PartitionCount` | 브로커끼리 **비슷** | 한쪽에 몰림 → 선호 리더 선출·재할당(12장) |
| `IsrShrinksPerSec` / `IsrExpandsPerSec` | 평소 0 | 계속 오르내리면 복제가 흔들림 |
| `RequestMetrics … TotalTimeMs` (Produce·FetchConsumer·FetchFollower) | 기준선과 비교 | 어느 단계가 느린지 쪼개 봄 ↓ |

```
요청 하나의 총 시간(TotalTimeMs)을 쪼개면
 RequestQueueTimeMs  → 처리 스레드를 기다린 시간
 LocalTimeMs         → 리더가 로그에 쓰고 읽은 시간 (디스크)
 RemoteTimeMs        → 팔로워 복제를 기다린 시간 (acks=all 쓰기에서 커짐)
 ResponseQueueTimeMs → 응답이 네트워크 스레드를 기다린 시간
 ResponseSendTimeMs  → 응답을 실제로 보낸 시간
"어디가 느린가"를 이 다섯 칸에서 찾아요.
```

## ④ 토픽·JVM·OS·로그

| 대상 | 무엇을 보나 |
|---|---|
| 토픽·파티션 | 토픽별 바이트·메시지 속도(`BrokerTopicMetrics,topic=…`), 파티션 크기·세그먼트 수 → 핫 토픽 찾기 |
| JVM | **GC 횟수·시간**(긴 GC 멈춤 = 지연 급증), 힙 사용량, 열린 파일 디스크립터 수 |
| OS | CPU(특히 iowait), **디스크 사용률·I/O**, 네트워크 입출력, 메모리(페이지 캐시) |
| 로그 | `server.log`(브로커), `controller.log`(컨트롤러 판단), `state-change.log`(파티션 상태 변화), `log-cleaner.log`(컴팩션 스레드가 죽었는지) |

## ⑤ 클라이언트 지표

| 클라이언트 | 자주 보는 지표 | 뜻 |
|---|---|---|
| 프로듀서 | `record-error-rate` | 끝내 실패한 레코드 비율 — **0이 아니면 경보** |
| 프로듀서 | `record-retry-rate` | 재시도 비율 — 늘면 브로커 쪽 문제 신호 |
| 프로듀서 | `request-latency-avg` / `-max` | 브로커 응답 시간 |
| 프로듀서 | `outgoing-byte-rate`, `record-send-rate`, `batch-size-avg`, `compression-rate-avg` | 처리량·배치 효율 |
| 컨슈머 | `records-lag-max` | 이 컨슈머가 맡은 파티션 중 가장 큰 lag |
| 컨슈머 | `fetch-latency-avg`, `bytes-consumed-rate`, `records-consumed-rate` | 가져오기 지연·처리량 |
| 컨슈머 | `commit-latency-avg`, `commit-rate`, `rebalance-*` | 커밋·리밸런스 상태 |
| 공통 | `produce-throttle-time-avg` / `fetch-throttle-time-avg` | **쿼터**에 걸려 브로커가 늦춘 시간(12장) |

## ⑥ lag 모니터링

```
lag = 파티션 끝 오프셋 − 그룹의 커밋 오프셋   (메시지 개수 기준)

 [0 ......................... 940 ......... 1000]
                              ↑커밋          ↑끝
                              └─ lag = 60 ─┘
```

| 방법 | 장점 | 약점 |
|---|---|---|
| 컨슈머 자신의 `records-lag-max` | 설정 없이 바로 | 컨슈머가 **죽거나 멈추면 지표도 사라짐** |
| `kafka-consumer-groups --describe` | 파티션별 정확 | 사람이 돌려야 함 |
| **외부 lag 모니터**(LinkedIn Burrow, MSK CloudWatch `MaxOffsetLag`, Datadog 등) | 컨슈머가 죽어도 lag 증가를 잡음, 그룹 단위 상태 판정 | 따로 운영해야 함 |

책의 결론: **lag는 컨슈머 밖에서 재라.** 그리고 "lag가 큰가"보다 "lag가 **계속 늘고 있나**(따라잡지 못함)"가 경보 조건으로 좋아요.

## ⑦ 종단 간(end-to-end) 모니터링

브로커 지표가 다 초록이어도 사용자는 못 쓸 수 있어요. 그래서 **진짜 클라이언트처럼** 확인해요.

```
 [합성 프로듀서] ──매 초 1건──▶ 모든 브로커의 파티션 ──▶ [합성 컨슈머]
                                                          │
                     "쓸 수 있나? 읽을 수 있나? 몇 ms 걸렸나?"  ◀┘
```

- 예: LinkedIn의 **Xinfra Monitor**(옛 Kafka Monitor). 파티션마다 리더가 브로커별로 고르게 퍼지게 해서, 브로커 하나가 아파도 바로 드러나요.
- 이게 **가용성·지연 SLI**의 가장 좋은 원천이에요.

!!! warning "2판 → 4.x에서 달라진 점"
    - 책의 **ZooKeeper 지표**(세션·요청 지연) 절은 해당 없어요. 대신 KRaft 컨트롤러 지표(`ActiveBrokerCount`·`FencedBrokerCount`, `LastAppliedRecordOffset`, `MetadataErrorCount`, `ControllerEventManager` 이벤트 큐 시간·크기)를 봐요.
    - `ActiveControllerCount`는 이제 **KRaft 컨트롤러 노드**가 내보내요(합 1이 정상인 건 그대로).
    - 그룹 코디네이터 지표가 `group-coordinator-metrics`로 정리돼 리밸런스 횟수·속도를 브로커에서도 봐요.
    - 원격 JMX는 여전히 기본 꺼짐(`JMX_PORT`/`KAFKA_JMX_OPTS`로 켬), 보안도 직접 걸어야 해요.

!!! tip "실무 연결"
    MSK는 CloudWatch로 `UnderReplicatedPartitions`·`OfflinePartitionsCount`·`ActiveControllerCount`·`MaxOffsetLag`/`SumOffsetLag`(그룹별)를 바로 줘요(모니터링 레벨에 따라 범위가 달라요). Prometheus가 필요하면 MSK **Open Monitoring**(JMX exporter·node exporter)을 켜요. Debezium은 커넥터별 `MilliSecondsBehindSource`로 원본 DB 대비 지연을, Iceberg 싱크는 `connect-<커넥터 이름>` 그룹의 lag 추세로 "커밋을 못 따라가는지"를 봐요.

## 시험 포인트 (CCDAK)

1. 가장 먼저 볼 브로커 지표 = **UnderReplicatedPartitions**, 가장 심각 = **OfflinePartitionsCount**(둘 다 정상 0).
2. **ActiveControllerCount**는 클러스터 전체 합이 정확히 1.
3. 프로듀서 실패 경보 = **record-error-rate**, 컨슈머 지연 = **records-lag-max**(하지만 컨슈머가 죽으면 안 보임 → 외부 lag 모니터).
4. lag는 **오프셋 개수 차이**(끝 − 커밋)이지 시간·바이트가 아니다.
5. 쿼터에 걸리면 에러가 아니라 **throttle-time** 지표가 오른다.

## 더 보기

- 개념 노트: [12·13장 운영과 모니터링](../../notes/kafka/12-operations-monitoring.md) · 관련: [12장 요약(CLI)](ch12-administering-kafka.md), [7장 신뢰성](../../notes/kafka/07-reliability.md), [4장 컨슈머](../../notes/kafka/04-consumer.md)
- 다음 요약: 14장 Stream Processing (마지막 장 — 책 요약 완주)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka 4.1 — Monitoring](https://kafka.apache.org/41/operations/monitoring/) · [Confluent — Broker and Controller Metrics](https://docs.confluent.io/platform/current/kafka/broker-metrics.html)
