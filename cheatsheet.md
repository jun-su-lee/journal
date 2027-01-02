# CCDAK 설정·기본값 치트시트 (D0~D22, Kafka 4.x 기준)

## 브로커·토픽 (D2)
| 설정 | 기본값 | 메모 |
|---|---|---|
| num.partitions | 1 | 자동 생성 토픽 파티션 수. 파티션은 늘리기만 가능 |
| default.replication.factor | 1 | MSK는 3(3AZ) |
| auto.create.topics.enable | true | MSK·운영은 보통 false |
| min.insync.replicas | 1 | acks=all과 짝 |
| unclean.leader.election.enable | false | |
| offsets.topic.replication.factor | 3 | __consumer_offsets |
| log.retention.hours (retention.ms) | 168 (7일) | 삭제는 세그먼트 단위 |
| retention.bytes | -1 (무제한) | 파티션 단위 |
| log.segment.bytes | 1GB | 활성 세그먼트는 삭제 안 됨 |
| delete.retention.ms | 1일 | 컴팩션 tombstone 보존 |
| compression.type (토픽/브로커) | producer | 다른 코덱 지정 시 브로커 재압축 |
| message.max.bytes / max.message.bytes(토픽) | 1048588 (~1MB) | 압축 후 배치 크기 기준. 메시지 크기의 진짜 상한 |
| listeners / advertised.listeners | - | advertised = 클라이언트에 알려줄 주소 |
| process.roles | - | broker / controller / broker,controller (KRaft) |

## 프로듀서 (D3~D5)
| 설정 | 기본값 | 메모 |
|---|---|---|
| key.serializer / value.serializer | 없음(필수) | 빠지면 ConfigException |
| acks | all (3.0+) | |
| enable.idempotence | true (3.0+) | 충돌 설정만 넣으면 조용히 OFF, 명시 true+충돌 → ConfigException |
| retries | 2147483647 | 실제 상한은 delivery.timeout.ms |
| retry.backoff.ms | 100 | |
| max.in.flight.requests.per.connection | 5 | 멱등성은 ≤5에서 순서 보장 |
| request.timeout.ms | 30000 (30초) | 요청 하나 응답 대기 |
| max.block.ms | 60000 (60초) | send() 호출 스레드 블록(버퍼 가득·메타데이터) |
| delivery.timeout.ms | 120000 (120초) | ≥ linger.ms + request.timeout.ms, 명시 위반 시 ConfigException |
| linger.ms | 5 (4.0+, 이전 0) | |
| batch.size | 16384 (16KB) | 파티션별 배치 |
| buffer.memory | 33554432 (32MB) | |
| compression.type (프로듀서) | none | gzip/snappy/lz4/zstd, 배치 단위 |
| max.request.size | 1048576 (1MB) | 큰 레코드는 여기서 먼저 막힘 |
| partitioner.class | null(내장) | 단수. 지정하면 아래 두 옵션 무효 |
| partitioner.ignore.keys | false | |
| partitioner.adaptive.partitioning.enable | true | 느린 브로커에 덜 보냄 |
| interceptor.classes | "" | 복수, 쉼표 리스트, 순서대로 실행 |
| client.id | "" | 비우면 producer-N 자동 |
| send.buffer.bytes / receive.buffer.bytes | 128KB / 32KB | -1 = OS 기본 |
| auto.register.schemas (SR) | true | subject 기본 `<topic>-value` |
| transaction.timeout.ms | 60000 | 브로커 transaction.max.timeout.ms 900000(15분) |

## 컨슈머 (D6~D7)
| 설정 | 기본값 | 메모 |
|---|---|---|
| group.protocol | classic | consumer = KIP-848(브로커가 배정) |
| partition.assignment.strategy | [RangeAssignor, CooperativeStickyAssignor] | Range 우선 → eager로 동작 |
| session.timeout.ms | 45000 (45초) | KIP-848이면 브로커 group.consumer.session.timeout.ms |
| heartbeat.interval.ms | 3000 (3초) | |
| max.poll.interval.ms | 300000 (5분) | poll 간격 초과 → 그룹 이탈 |
| max.poll.records | 500 | |
| group.instance.id | null | 정적 멤버십 |
| receive.buffer.bytes | 64KB | |
| auto.offset.reset | latest | earliest / none(예외) / by_duration:PT1H(4.0+). 커밋 있으면 무시 |
| enable.auto.commit | true | poll() 안에서 직전 poll 반환분까지 커밋 → 크래시 시 중복 |
| auto.commit.interval.ms | 5000 (5초) | |
| fetch.min.bytes | 1 | 이만큼 모이면 응답 |
| fetch.max.wait.ms | 500 | 못 모여도 이 시간 지나면 응답 |
| max.partition.fetch.bytes | 1048576 (1MB) | 파티션당. 절대 상한 아님(첫 배치가 더 크면 그대로 줌) |
| fetch.max.bytes | 52428800 (50MB) | 요청 전체. 절대 상한 아님 |
| isolation.level | read_uncommitted | read_committed는 LSO까지 |

## CLI·API (D7)
| 명령·메서드 | 메모 |
|---|---|
| kafka-consumer-groups --describe --group G | CURRENT-OFFSET(커밋=다음 읽을 위치), LOG-END-OFFSET, LAG=LEO−CURRENT |
| --reset-offsets --to-earliest/--to-latest/--to-offset N/--shift-by ±N/--to-datetime/--by-duration PT1H | 기본 --dry-run(미리보기), 적용은 --execute. 그룹이 비활성이어야 함 |
| seek(TopicPartition, long offset) | seekToBeginning/seekToEnd(Collection<TopicPartition>) |
| commitSync()/commitAsync(cb) / commit*(Map<TopicPartition, OffsetAndMetadata>) | async는 재시도 X → 재시도하려면 시퀀스 번호 비교 |
| onPartitionsLost vs onPartitionsRevoked | 세션 타임아웃·쫓겨남=Lost(커밋 금지, 이미 남의 것) / 정상 리밸런스 반납=Revoked(커밋 OK) |
| subscribe(topics) 리스너 생략 | NoOpConsumerRebalanceListener. onPartitionsLost는 default로 onPartitionsRevoked 호출 |

## AdminClient (D8)
| 메서드 | 메모 |
|---|---|
| Admin.create(props) | 모든 호출 비동기: XxxResult → KafkaFuture → .all().get(). 에러는 ExecutionException(getCause()) |
| createTopics(NewTopic(name, parts, (short) rf)) | 브로커 수 < RF → InvalidReplicationFactorException. 이미 있음 → TopicExistsException. validateOnly 옵션 |
| createPartitions(NewPartitions.increaseTo(n)) | 늘리기만(줄이면 InvalidPartitionsException). RF 변경은 alterPartitionReassignments |
| incrementalAlterConfigs(ConfigResource, AlterConfigOp SET/DELETE/APPEND/SUBTRACT) | DELETE = 오버라이드 제거 → 기본값. alterConfigs(전체 덮어쓰기)는 4.0에서 제거 |
| listConsumerGroupOffsets + listOffsets(OffsetSpec.latest()) | lag = latest − committed. forTimestamp(ts)로 시각 기준 위치 |
| alterConsumerGroupOffsets | 그룹이 비어 있어야(활성 멤버 있으면 실패) |
| deleteRecords(beforeOffset(n)) | log start offset을 n으로 이동 |
| electLeaders(PREFERRED / UNCLEAN) | PREFERRED = 복제본 리스트 첫 번째로 / UNCLEAN = ISR 밖도 허용(유실 위험) |
| MockAdminClient | 브로커 없이 단위 테스트 |

## 내부 메커니즘 — 컨트롤러·복제 (D9)
| 설정 | 기본값 | 메모 |
|---|---|---|
| broker.heartbeat.interval.ms | 2000 (2초) | 브로커 → active controller 하트비트 간격 (KRaft) |
| broker.session.timeout.ms | 9000 (9초) | 하트비트 없이 이 시간 지나면 브로커 fenced → 리더 이동 |
| replica.lag.time.max.ms | 30000 (30초) | 이 시간 안에 리더 LEO까지 못 따라오면 ISR 제외. 개수 아닌 시간 기준 |
| auto.leader.rebalance.enable | true | 선호 리더(복제본 목록 첫 번째)로 자동 복귀 |
| leader.imbalance.check.interval.seconds | 300 (5분) | 리더 쏠림 점검 주기 |
| ~~leader.imbalance.per.broker.percentage~~ | ~~10 (%)~~ | **ZooKeeper 모드 전용이었고 Kafka 4.0에서 없어짐** ([출처](https://kafka.apache.org/44/getting-started/zk2kraft/)). KRaft에서는 auto.leader.rebalance.enable + leader.imbalance.check.interval.seconds만 |
| replica.fetch.max.bytes | 1048576 (1MB) | 팔로워 복제 fetch 파티션당 크기(절대 상한 아님) |
| num.replica.fetchers | 1 | 소스 브로커별 복제 스레드 수 |
| unclean.leader.election.enable | false | ISR 밖 복제본 리더 허용(유실 위험) |
| broker.rack | null | 브로커 위치(AZ). 복제본을 rack마다 분산 배치 |
| client.rack (컨슈머) | "" | 컨슈머 위치(AZ). 팔로워 읽기용 |
| replica.selector.class | null (=리더에서 읽기) | RackAwareReplicaSelector면 같은 rack 팔로워에서 읽기 |

- HW = ISR 복제본 LEO의 최솟값(ISR 밖은 제외), 컨슈머는 HW 직전까지만 읽음. 팔로워는 HW를 리더의 Fetch 응답으로 한 박자 늦게 받음
- CLI: `kafka-topics.sh --describe --under-replicated-partitions | --under-min-isr-partitions | --unavailable-partitions`, `kafka-leader-election.sh --election-type PREFERRED --all-topic-partitions`, `kafka-metadata-quorum.sh describe --status|--replication`, `kafka-get-offsets.sh --time -1`(=HW)
- KRaft 메타데이터 = `__cluster_metadata` 로그(컨트롤러 quorum이 Raft로 복제), epoch로 옛 리더·컨트롤러 무시

## 내부 메커니즘 2 — 요청 처리·저장소·컴팩션 (D10)
| 설정 | 기본값 | 메모 |
|---|---|---|
| num.network.threads | 3 | 소켓에서 요청 받고 응답 보내는 스레드 (홀 직원) |
| num.io.threads | 8 | 요청 실제 처리·디스크 I/O (주방장). RequestHandlerAvgIdlePercent 낮으면 ↑ |
| queued.max.requests | 500 | 요청 큐 크기 |
| metadata.max.age.ms (클라이언트) | 300000 (5분) | 메타데이터 강제 갱신 주기. NOT_LEADER_OR_FOLLOWER 시 즉시 갱신 |
| log.roll.hours / segment.ms(토픽) | 168 (7일) | 세그먼트 롤링 시간 기준. 크기 기준 log.segment.bytes / segment.bytes 1GB 중 먼저 오는 쪽 |
| log.index.interval.bytes | 4096 | 이 바이트마다 인덱스 한 칸 (sparse) |
| log.index.size.max.bytes | 10485760 (10MB) | 인덱스 파일 최대 크기 |
| cleanup.policy | delete | compact / compact,delete |
| min.cleanable.dirty.ratio | 0.5 | dirty 비율이 이 이상이면 컴팩션 |
| min.compaction.lag.ms | 0 | 브레이크: 쓴 뒤 최소 이 시간은 정리 안 함 |
| max.compaction.lag.ms | 무한 (Long.MAX) | 마감일: 이 시간 지나면 비율 무관 정리 |
| delete.retention.ms | 86400000 (24시간) | 툼스톤(null 값) 보존 시간. 그 안에 컨슈머가 읽어야 삭제를 앎 |

- 요청 흐름: acceptor → 네트워크 스레드 → 요청 큐 → I/O 스레드 → 응답 큐. acks=all·fetch.min.bytes 대기 요청은 purgatory
- Produce/Fetch는 리더에게만(아니면 NOT_LEADER_OR_FOLLOWER → 메타데이터 갱신·재시도). Metadata는 아무 브로커에서나
- zero-copy(sendfile): 페이지 캐시 → 소켓 그대로. 브로커는 압축 안 풂(토픽 compression.type이 다르면 예외)
- 세그먼트 파일 이름 = base offset. 리텐션·컴팩션은 닫힌 세그먼트만 → 저트래픽 토픽은 segment.ms 낮추기
- .index(오프셋→파일 위치) / .timeindex(시간→오프셋, offsetsForTimes·--to-datetime)
- 컴팩션: 키별 최신값만, 오프셋 불변, null 키 불가. 쓰임: __consumer_offsets, Connect 내부 토픽, KTable 체인지로그. Debezium tombstones.on.delete=true

## 신뢰성 1부 — 브로커 쪽 (D11)
| 설정 | 기본값 | 메모 |
|---|---|---|
| default.replication.factor | 1 | 자동 생성 토픽 RF. 운영은 3 권장 |
| broker.rack | null | AZ 지정 → 복제본을 서로 다른 랙에 배치(MSK 자동) |
| unclean.leader.election.enable (브로커·토픽) | false | ISR 없으면 오프라인(일관성). true = 가용성↑, 커밋 메시지 유실·불일치 |
| min.insync.replicas (브로커·토픽) | 1 | acks=all일 때만 적용. ISR < 값이면 NotEnoughReplicasException(재시도 가능) |
| log.flush.interval.messages / flush.messages(토픽) | Long.MAX (사실상 무한) | 강제 fsync 안 함 → 지속성은 복제로 |
| log.flush.interval.ms / flush.ms(토픽) | null → 무한(토픽 Long.MAX) | 위와 같음 |

- 보장 4가지: 파티션 내 순서 / 커밋 = ISR 전체 기록 / ISR 하나라도 살면 커밋 메시지 보존 / 컨슈머는 커밋된 것만(HW 미만)
- 쓰기 가능한 장애 수 = RF − min.insync.replicas (RF3·min2 → 1대, 2대 죽으면 읽기 전용)
- 기록 뒤 ISR 줄면 NotEnoughReplicasAfterAppendException
- acks=all 성공 = ISR 페이지 캐시에 있음(fsync 아님) → 랙 분산이 진짜 지속성
- 4.x: KIP-966 ELR(Eligible Leader Replicas) — 4.1부터 새 클러스터 기본 활성. 시험 핵심은 "기본 false = 일관성"

## 신뢰성 2부 — 클라이언트 쪽 (D12, D13 저녁 정착)
- 커밋 시점이 시멘틱을 정함: 처리 **전** 커밋 = **at-most-once**(0~1번, 유실) / 처리 **후** 커밋 = **at-least-once**(중복 → 멱등 처리·upsert)
- 일시 장애(다운스트림 DB 다운): sleep 금지(max.poll.interval.ms 초과) → `pause(partitions)` 후 poll 계속 → `resume()`
- 영구 실패 메시지: 재시도 토픽·DLQ로 보내고 다음 진행
- 검증 도구: kafka-verifiable-producer.sh / kafka-verifiable-consumer.sh (성능은 kafka-producer-perf-test.sh)

## 정확히 한 번 1부 — 트랜잭션 (D13)
| 설정 | 기본값 | 메모 |
|---|---|---|
| transactional.id (프로듀서) | null | 직접 적는 고정 이름(재시작해도 같게). 설정 시 멱등성 자동 on, idempotence=false 명시하면 ConfigException |
| transaction.timeout.ms (프로듀서) | 60000 | 이 안에 commit 안 하면 코디네이터가 abort |
| transaction.max.timeout.ms (브로커) | 900000 (15분) | 프로듀서 값이 이보다 크면 initTransactions 실패 |
| isolation.level (컨슈머) | read_uncommitted | read_committed = LSO까지, abort된 것 숨김 |

- API: initTransactions(1번) → beginTransaction → send → sendOffsetsToTransaction(offsets, consumer.groupMetadata()) → commitTransaction / 실패 시 abortTransaction
- ProducerFencedException = 치명적 → close() / 일반 KafkaException → abort 후 재시도
- 멱등성(PID+시퀀스) = 재시도 중복만. 재시작(새 PID)·외부 DB는 못 막음
- 커밋/abort 마커(컨트롤 레코드)가 오프셋 한 칸 차지 → 오프셋 빈칸
- 걸린 트랜잭션: kafka-transactions.sh list / describe --transactional-id / find-hanging / abort

## 정확히 한 번 2부 — 트랜잭션 내부·Streams EOS (D14)
| 설정 | 기본값 | 메모 |
|---|---|---|
| transaction.state.log.num.partitions (브로커) | 50 | transactional.id 해시 → 이 토픽 파티션 리더 = 트랜잭션 코디네이터 |
| transaction.state.log.replication.factor (브로커) | 3 | 브로커 3대 미만이면 트랜잭션 초기화 실패 → 개발용은 낮춤 |
| transaction.state.log.min.isr (브로커) | 2 | "50·3·2" = __consumer_offsets와 같은 패턴 |
| transactional.id.expiration.ms (브로커) | 604800000 (7일) | 오래 안 쓴 transactional.id를 코디네이터가 삭제 |
| processing.guarantee (Streams) | at_least_once | exactly_once_v2 (exactly_once·exactly_once_beta는 4.0에서 제거) |
| commit.interval.ms (Streams) | 30000 | EOS 켜면 100 |

- 커밋 2단계: PrepareCommit 기록(=확정) → 참여 파티션(+__consumer_offsets)에 커밋 마커 → CompleteCommit. 중간에 코디네이터 죽어도 새 코디네이터가 마무리
- 비용은 메시지 수 아닌 **트랜잭션 수** 비례 → 크게 묶으면 처리량↑, read_committed 지연↑
- 프로듀서당 동시 트랜잭션 1개. 외부 DB 미포함
- KIP-447: sendOffsetsToTransaction(offsets, **consumer.groupMetadata()**) → 그룹 세대로 좀비 펜싱 → 인스턴스당 transactional.id 1개 (옛날: 입력 파티션마다 1개)
- KIP-890(4.0): 트랜잭션마다 epoch 증가, 서버 측 hanging 트랜잭션 방어 — 자동
- Connect 소스 EOS는 exactly.once.source.support(KIP-618) ≠ Streams processing.guarantee

## Kafka Connect 1부 — 구조·모드·컨버터·REST (D15)
| 설정 | 기본값 | 메모 |
|---|---|---|
| tasks.max (커넥터) | 1 | **상한**. 실제 태스크 수는 Connector가 일을 나눠 결정 (테이블 3개면 3, Debezium MySQL은 1) |
| group.id (distributed 워커) | 없음(필수) | 같은 값 = 같은 Connect 클러스터 |
| config.storage.topic | 없음(필수) | 커넥터·태스크 설정, **파티션 1개 필수**, compact |
| offset.storage.topic | 없음(필수) | **소스** 오프셋. offset.storage.partitions 기본 **25** |
| status.storage.topic | 없음(필수) | 상태. status.storage.partitions 기본 **5** |
| *.storage.replication.factor | 3 | -1 = 브로커 기본값 |
| offset.storage.file.filename (standalone) | — | 소스 오프셋을 로컬 파일에 |
| offset.flush.interval.ms | 60000 | 소스 오프셋 저장 주기 → 크래시 시 재전송(at-least-once) |
| key.converter / value.converter | — | 워커 기본, 커넥터에서 덮어쓰기 가능 |
| value.converter.schemas.enable (JsonConverter) | true | schema+payload 봉투. 평범한 JSON이면 false |
| value.converter.schema.registry.url | — | Avro/Protobuf/JsonSchema 컨버터에 필요 |
| REST 포트 (listeners) | 8083 | distributed는 REST로만 커넥터 관리 |

- Worker(프로세스) > Connector(일 나누기, 직접 복사 X) > Task(실제 복사)
- 싱크 오프셋 = __consumer_offsets (그룹 connect-<이름>) / 소스 오프셋 = offset.storage.topic
- REST: POST /connectors(생성) · **PUT /connectors/{n}/config(생성·수정, 멱등)** · GET .../status · PUT .../pause|resume · POST .../restart?includeTasks=true&onlyFailed=true · POST .../tasks/{id}/restart · DELETE · GET /connector-plugins · (3.5+) PUT .../stop, GET|PATCH|DELETE .../offsets
- 태스크 FAILED여도 커넥터는 RUNNING일 수 있음, 자동 재시작 없음
- plugin.path: Kafka 3.2+는 FileStream 커넥터 jar가 기본 클래스패스에서 빠짐 → plugin.path에 직접 추가
- 소스 설정 `topic`(단수) / 싱크 설정 `topics`(복수) 또는 `topics.regex`
- 싱크 그룹 이름 바꾸기: 커넥터에 `consumer.override.group.id` (워커 connector.client.config.override.policy가 허용할 때)
- 단일 브로커 실습: *.storage.replication.factor=1로 안 바꾸면 내부 토픽 생성 실패

## Kafka Connect 2부 — SMT·에러 처리·오프셋·EOS 소스 (D16)
| 설정 | 기본값 | 메모 |
|---|---|---|
| transforms / transforms.<a>.type | — | 나열 순서대로 체인. 소스: Task→SMT→Converter / 싱크: Converter→SMT→Task |
| predicates / transforms.<a>.predicate / .negate | — / — / false | 내장: TopicNameMatches · HasHeaderKey · RecordIsTombstone |
| errors.tolerance | **none** | none=태스크 FAILED / all=불량 레코드 건너뜀 |
| errors.retry.timeout | **0** | 재시도 안 함, -1=무한 |
| errors.retry.delay.max.ms | 60000 | 재시도 간 최대 대기 |
| errors.log.enable / errors.log.include.messages | false / false | 불량 일지 |
| errors.deadletterqueue.topic.name | ""(없음) | **싱크 전용** DLQ |
| errors.deadletterqueue.topic.replication.factor | **3** | 단일 브로커면 1로 안 바꾸면 생성 실패 |
| errors.deadletterqueue.context.headers.enable | false | true면 실패 이유를 `__connect.errors.*` 헤더로 |
| exactly.once.source.support (워커) | **disabled** | disabled / preparing / enabled. 기존 클러스터는 preparing 롤링 → enabled 롤링, 새 클러스터는 바로 enabled. distributed만 |
| exactly.once.support (소스 커넥터) | requested | required면 커넥터가 지원 못 할 때 생성 실패 |
| transaction.boundary (소스 커넥터) | **poll** | poll / interval(transaction.boundary.interval.ms) / connector |
| connector.client.config.override.policy (워커) | All | 3.0+ 기본 All (커넥터가 클라이언트 설정 덮어쓰기 허용) |

- SMT = 1건씩·상태 없음 → 조인·집계 불가(Streams). 대표: InsertField, ReplaceField, MaskField, Cast, ValueToKey+ExtractField, RegexRouter, TimestampRouter, Flatten, Filter, InsertHeader/HeaderFrom/DropHeaders. Debezium unwrap = ExtractNewRecordState
- Filter는 predicate와 함께(없으면 전부 버림). 툼스톤 버리기 = Filter + RecordIsTombstone
- DLQ 범위 = Converter·SMT 단계 실패. put() 실패는 기본 FAILED(커넥터가 ErrantRecordReporter 쓰면 DLQ 가능). tolerance=all인데 DLQ·로그 없으면 조용히 사라짐
- 소스 오프셋 = sourcePartition + sourceOffset, 커넥터 **이름** 기준 저장 → 커넥터 DELETE해도 남음, 같은 이름 재생성 시 이어 읽음
- 오프셋 REST: PUT .../stop(STOPPED에서만, PAUSED 아님) → GET(3.5+) | PATCH | DELETE(3.6+) .../offsets → PUT .../resume
- 개발 API: Connector.taskConfigs(maxTasks) / SourceTask.poll() → SourceRecord / SinkTask.put() · flush() · preCommit()
- EOS 소스 = 레코드 전송 + 소스 오프셋을 한 트랜잭션으로. 읽는 쪽 read_committed. 싱크 EOS는 커넥터 구현(멱등 쓰기 등). Streams processing.guarantee와 별개

## MirrorMaker 2 — 클러스터 간 미러링 (D17)
| 설정 | 기본값 | 메모 |
|---|---|---|
| replication.policy.class | **DefaultReplicationPolicy** | 원격 토픽 = `소스별칭.토픽` (출처 표시·루프 방지). IdentityReplicationPolicy = 이름 유지(마이그레이션용, 양방향 금지) |
| replication.policy.separator | **.** | `seoul.orders` |
| replication.factor (MM2 원격 토픽) | **2** | 원본 RF 안 따라감 → 운영은 3 |
| checkpoints/heartbeats/offset-syncs .topic.replication.factor | **3** | 내부 토픽 |
| sync.topic.configs.enabled / sync.topic.acls.enabled | **true / true** | ACL은 WRITE 복제 안 함 |
| refresh.topics.interval.seconds / refresh.groups.interval.seconds | **600 / 600** | 새 토픽·그룹 탐색 10분 |
| emit.checkpoints.enabled / emit.checkpoints.interval.seconds | **true / 60** | `<source>.checkpoints.internal` (대상 클러스터) |
| sync.group.offsets.enabled / .interval.seconds | **false / 60** | true면 번역 오프셋을 대상 `__consumer_offsets`에 직접 씀(그룹 비활성일 때만) |
| offset-syncs.topic.location | **source** | `mm2-offset-syncs.<target>.internal` |
| emit.heartbeats.interval.seconds | **1** | `heartbeats` 토픽 |
| groups.exclude | console-consumer-.*, connect-.*, __.* | topics 기본 `.*` |

- 패턴: Hub-and-Spoke(지역→중앙) / Active-Standby / Active-Active(루프·충돌 주의) / Stretch(클러스터 1개, 미러링 아님). 미러링은 **대상 쪽**에서 실행(원격 consume은 안전)
- MM2 = Connect 위 커넥터 3개: MirrorSourceConnector(데이터·설정·ACL) / MirrorCheckpointConnector(오프셋 번역) / MirrorHeartbeatConnector. 실행: `connect-mirror-maker.sh mm2.properties`(dedicated) 또는 분산 Connect에 REST 등록. `clusters = a, b`, `a->b.enabled = true`, `a->b.topics = ...`
- MM1은 Kafka 4.0에서 제거
- 오프셋은 원본≠대상 → offset-syncs(원본) → checkpoints(대상) → (옵션) sync.group.offsets / 수동은 RemoteClusterUtils.translateOffsets(). 번역은 근사치 → 페일오버 시 중복 가능(유실 X)
- 지표: replication-latency-ms, record-count, checkpoint-latency-ms. EOS 복제 3.5+ dedicated 모드(exactly.once.source.support)
- 대안: Confluent Replicator(Connect 상용) / **Cluster Linking(브로커 내장, 오프셋·이름 보존)** / MSK Replicator

## 보안 — 암호화·인증·인가 (D18)
| 설정 | 기본값 | 메모 |
|---|---|---|
| security.protocol (클라이언트) | PLAINTEXT | SSL / SASL_PLAINTEXT / SASL_SSL |
| listener.security.protocol.map (브로커) | PLAINTEXT:PLAINTEXT,SSL:SSL,SASL_PLAINTEXT:SASL_PLAINTEXT,SASL_SSL:SASL_SSL | 리스너 이름 → 프로토콜 |
| ssl.endpoint.identification.algorithm | https | 호스트 이름 검증. 빈 값 = 끔(위험) |
| ssl.client.auth (브로커) | none | requested / required(mTLS) |
| ssl.keystore.type / ssl.protocol | JKS / TLSv1.3 | keystore=내 인증서, truststore=믿는 CA |
| sasl.mechanism (클라이언트) | GSSAPI | PLAIN / SCRAM-SHA-256·512 / OAUTHBEARER |
| sasl.enabled.mechanisms (브로커) | GSSAPI | 리스너별 지정 가능 |
| sasl.jaas.config | null | 예: ScramLoginModule required username=.. password=..; |
| authorizer.class.name | "" (인가 없음) | KRaft: org.apache.kafka.metadata.authorizer.StandardAuthorizer |
| allow.everyone.if.no.acl.found | false | ACL 없으면 거부 |
| super.users | - | User:admin;User:broker — ACL 무시 |
| connections.max.reauth.ms | 0 | 0 = 재인증 안 함 |
| delegation.token.expiry.time.ms / max.lifetime.ms | 1일 / 7일 | 토큰 인증은 SCRAM으로 |
- ACL: Deny > Allow. 프로듀서 Topic WRITE(+트랜잭션이면 TransactionalId WRITE; 멱등만이면 추가 없음 — 3.0+ KIP-679, IDEMPOTENT_WRITE는 deprecated, 옛 문제 은행 주의), 컨슈머 Topic READ + Group READ. READ/WRITE는 DESCRIBE 포함. `kafka-acls --add --allow-principal User:a --consumer --topic t --group g`
- SCRAM 사용자 추가(재시작 X): `kafka-configs --alter --add-config 'SCRAM-SHA-512=[password=..]' --entity-type users --entity-name alice`
- TLS는 zero-copy(sendfile) 불가 → CPU↑. MSK 포트: 9092 평문 / 9094 TLS / 9096 SCRAM / 9098 IAM

- ssl.principal.mapping.rules (기본 DEFAULT): mTLS principal = 인증서 Subject DN 전체(User:CN=app1,OU=data,O=acme). 짧게: RULE:^CN=([^,]+),.*$/$1/,DEFAULT → User:app1. client.id는 인증 아님, ANONYMOUS는 무인증 리스너
## Schema Registry 심화 (D19)
| 항목 | 기본값 | 메모 |
|---|---|---|
| 호환성 모드 (schema.compatibility.level) | BACKWARD | 컨슈머 먼저 배포. FORWARD=프로듀서 먼저, FULL=순서 무관 |
| BACKWARD 허용 변경 | — | 필드 삭제 / default 있는 필드 추가 |
| *_TRANSITIVE | — | 모든 이전 버전과 검사 |
| value.subject.name.strategy | TopicNameStrategy | `<topic>-value`. 여러 타입 → (Topic)RecordNameStrategy |

## 운영·모니터링 (D20)
| 항목 | 기본값 | 메모 |
|---|---|---|
| 토픽 설정 동적 변경 | — | `kafka-configs --alter --entity-type topics --add-config retention.ms=…` (재시작 없음). 파티션 수는 kafka-topics |
| `--reset-offsets` | dry run | `--execute` 있어야 실제 변경, 그룹 비활성 필요 |
| auto.leader.rebalance.enable | true | 선호 리더(레플리카 목록 첫 번째)로 자동 복귀 |
| ~~leader.imbalance.per.broker.percentage~~ | ~~10~~ | ZooKeeper 모드 전용, Kafka 4.0에서 없어짐 |
| leader.imbalance.check.interval.seconds | 300 | 불균형 점검 주기 |
| 새 브로커 추가 | 자동 이동 없음 | `kafka-reassign-partitions` (generate → execute → verify) |
| UnderReplicatedPartitions / OfflinePartitionsCount / UnderMinIsrPartitionCount | 정상 0 | Offline이 가장 심각(읽기·쓰기 불가) |
| ActiveControllerCount | 클러스터 합 1 | |
| consumer lag | — | 로그 끝 오프셋 − 커밋 오프셋 (메시지 수). records-lag-max는 컨슈머 죽으면 사라짐 |

## Kafka Streams 1부 — 토폴로지·KStream/KTable·상태 없는 변환 (D21)

| 설정 | 기본값 | 메모 |
|---|---|---|
| application.id (Streams) | 없음(필수) | 컨슈머 그룹 ID + 내부 토픽·state.dir 접두어. 바꾸면 새 앱 |
| num.stream.threads | 1 | 병렬성 상한은 입력 파티션 수(=태스크 수) |
| replication.factor (Streams) | -1 (브로커 기본) | 내부 토픽(repartition·changelog) RF. 브로커의 default.replication.factor와 다른 이름 |
| state.dir | ${java.io.tmpdir} 아래 | 로컬 상태 저장소 |
| group.protocol (Streams) | classic | streams = KIP-1071 새 리밸런스 프로토콜 |

- KStream=모든 이벤트(insert) / KTable=키별 최신(upsert, null=삭제) / GlobalKTable=모든 인스턴스에 전체 복제, 코-파티셔닝 불필요
- mapValues·filter·split은 리파티션 없음. map·selectKey·flatMap 뒤에 groupByKey·join이 오면 리파티션 토픽
- branch() deprecated → split()+Branched

## Kafka Streams 2부 — 조인·윈도우·상태 저장소 (D22)

| 설정 | 기본값 | 메모 |
|---|---|---|
| num.standby.replicas | 0 | 상태 예비 사본 수. 처리는 안 하고 따라 적다가 장애 시 빠른 인수 |
| application.server | "" (빈 값) | Interactive Queries용 이 인스턴스의 host:port. 다른 인스턴스가 키 주인을 찾아갈 때 씀 |
| acceptable.recovery.lag | 10000 | 이만큼 이하로 뒤처진 인스턴스를 "따라잡음"으로 보고 active 배정 (D30) |
| max.warmup.replicas | 2 | 리밸런스 중 미리 데우는 임시 사본 수 (D30) |
| statestore.cache.max.bytes | 10485760 (10 MB) | 저장소 앞 레코드 캐시(스레드 합계). 옛 이름 cache.max.bytes.buffering. 0이면 갱신마다 하류로 |
| windowstore.changelog.additional.retention.ms | 86400000 (1일) | 윈도우 changelog 여유 보존 |
| changelog 토픽 | APPID-저장소-changelog | 키-값=compact / 윈도우=compact,delete |

- 조인: 스트림-스트림만 윈도우 필수(JoinWindows), 양쪽 트리거, inner/left/outer / 스트림-테이블은 스트림 쪽만 트리거, inner/left / 테이블-테이블 양쪽 트리거(FK 조인은 코-파티셔닝 불필요) / 스트림-GlobalKTable 코-파티셔닝 불필요
- 코-파티셔닝 = 같은 키 의미 + 같은 파티션 수 + 같은 파티셔너. 입력 파티션 수 다르면 시작 시 TopologyException
- 윈도우: 텀블링(advance=size) / 호핑(advance<size, 겹침) / 슬라이딩(시간 차이) / 세션(비활동 gap, 가변·병합). 4.0: TimeWindows.of() 제거 → ofSizeWithNoGrace / ofSizeAndGrace
- grace 지난 늦은 레코드 = 조용히 drop(지표만). 최종값 1번 = suppress(untilWindowCloses). 시간 = stream time(본 것 중 최대 타임스탬프)

## Kafka Streams 3부 — 처리 보장·Processor API·테스트 (D23)

| 설정/API | 기본값 | 메모 |
|---|---|---|
| processing.guarantee | at_least_once | EOS = exactly_once_v2 (exactly_once·exactly_once_beta는 4.0 제거) |
| commit.interval.ms (Streams) | 30000 | EOS면 기본 100 |
| PunctuationType.STREAM_TIME | — | 레코드 타임스탬프가 늘어야 진행. 입력 끊기면 안 불림 |
| PunctuationType.WALL_CLOCK_TIME | — | 실제 시계. 입력 없어도 불림 |
| kafka-streams-test-utils | test 스코프 | TopologyTestDriver: 브로커 없이 동기 실행 |

- Streams EOS 범위 = 카프카→상태→카프카. process() 안 외부 호출은 보장 밖, 출력 소비자는 read_committed
- Processor: init()에서 getStateStore·schedule, process(Record)는 void → context.forward()로만 하류 전달(안 부르면 drop)
- 4.0: transform()/transformValues()/flatTransform() 제거 → process()/processValues()
- 테스트: createInputTopic→pipeInput(k,v[,ts])→createOutputTopic→readKeyValue/readValuesToList/isEmpty, getKeyValueStore, advanceWallClockTime(벽시계 펑추에이터), 끝나면 close(). 단일 Processor는 MockProcessorContext(forwarded())

## ksqlDB — STREAM/TABLE·쿼리 3종 (D24)

| 항목 | 값/문법 | 메모 |
|---|---|---|
| ksql.service.id | default_ | 같은 값 = 같은 ksqlDB 클러스터. 내부 Streams application.id·command topic 이름의 바탕 |
| persistent query | CREATE STREAM/TABLE ... AS SELECT, INSERT INTO | 서버에서 무기한, 결과를 토픽에 저장 |
| push query | SELECT ... EMIT CHANGES | 구독, 바뀔 때마다 계속 받음, 저장 X |
| pull query | SELECT ... WHERE key = ... | 구체화 테이블의 지금 값 1회, 연결 종료 |
| CREATE STREAM/TABLE ... WITH (KAFKA_TOPIC=...) | — | 기존 토픽에 이름만 붙임(쿼리 안 돎). TABLE은 PRIMARY KEY 필수 |

- 실행 = ksqlDB 서버 안의 Kafka Streams(브로커·Connect 아님). 쿼리 정의는 command topic. headless 모드 = queries.file, REST 제출 불가

## CCDAK 보충 — Headers·REST Proxy (D25)

| 항목 | 값 | 메모 |
|---|---|---|
| Record Header | (String key, byte[] value) | 같은 키 여러 개 허용, 파티셔닝·컴팩션에 영향 없음, KIP-82(0.11) |
| headers().lastHeader(k) / headers(k) | 마지막 1개 / 전부(Iterable) | 헤더는 순서 있는 리스트(Map 아님) — add는 덮어쓰지 않고 뒤에 붙음, send 후 수정 시 IllegalStateException |
| REST Proxy v2 Content-Type | application/vnd.kafka.{binary\|json\|avro\|protobuf\|jsonschema}.v2+json | binary 값은 base64 |
| REST Proxy v3 | /v3/clusters/{id}/topics/{t}/records, application/json | 컨슈머 엔드포인트 없음 |
| REST Proxy 컨슈머 인스턴스 | 만든 노드에 고정 | base_uri로 호출(LB sticky), 다 쓰면 DELETE |
| REST Proxy v2 읽기 순서 | POST /consumers/{g} → POST …/instances/{c}/subscription → GET …/instances/{c}/records | /topics/{t}에서 바로 읽는 API 없음(POST /topics/{t} = produce) |
| replica.lag.time.max.ms | 30000 | ISR 제외 기준 = 시간(개수 아님) |
| records-lag / records-lag-max | — (컨슈머 JMX) | 파티션별 뒤처진 레코드 수 / 그 최댓값(알람용) |
| segment.index.bytes (토픽) | 10485760 | 브로커 log.index.size.max.bytes의 토픽 이름 |

## 컴포넌트 역할 한 장 (D28 아침 질문)
| 컴포넌트 | 정체 | 범위 | 역할 | 장부(내부 토픽) |
|---|---|---|---|---|
| 브로커 | 서버 | 파티션 레플리카 | 메시지 저장·읽기/쓰기 처리 | — |
| KRaft 컨트롤러 | 관리 서버(활성 1 + standby) | **클러스터 전체** | 브로커 생존, 파티션 리더·ISR, 토픽·설정·ACL 결정 | `__cluster_metadata` |
| 그룹 코디네이터 | 브로커(`hash(group.id)%50` 파티션 리더) | **그룹 하나** | 출석(하트비트)·리밸런스 진행·오프셋 저장 | `__consumer_offsets` |
| 그룹 리더 (classic) | **컨슈머(내 앱) 하나** | 그룹 하나 | 파티션 배정 계산(KIP-848에선 없음, 코디네이터가 계산) | — |
| 트랜잭션 코디네이터 | 브로커(`__transaction_state` 파티션 리더) | transactional.id 하나 | 트랜잭션 상태·마커 | `__transaction_state` |
| Connect | Worker 프로세스 | 커넥터별 | 외부 시스템 ↔ 카프카(Converter·SMT) | `connect-configs/offsets/status` |
| Schema Registry | Confluent 서버 | subject별 | 스키마 ID·호환성 검사 | `_schemas` |
- 헷갈리면: "서버냐 내 앱이냐?"(그룹 리더만 내 앱) / "전체냐 그룹 하나냐?"(전체는 컨트롤러뿐)
- `__consumer_offsets`: compact, 50 파티션, RF 3. 키 (group, topic, partition) → 커밋 오프셋·epoch·metadata·시각 / 키 (group) → generation·assignor·리더·멤버·배정 / KIP-848은 그룹 epoch·멤버·목표/현재 배정 / 값 null = 삭제·만료(offsets.retention.minutes 7일). lag·현재 position은 저장 안 함

## 외우기
- (D47) 배치 = 버스: batch.size는 좌석 수(16 KB), linger.ms는 출발 전 기다리는 시간(5 ms), 먼저 되는 쪽에서 출발. pause() = 자리는 지키고 일감만 그만 받기(poll은 계속). 멱등성은 프로듀서가 켜져 있는 동안 스스로 한 재전송만 막는다(send() 두 번·앱 재시작은 못 막음)
- (D46) 프로듀서 타임아웃 **30 · 60 · 120**: 요청 1번 request.timeout.ms 30 s → 막힘 max.block.ms 60 s → 전체 delivery.timeout.ms 120 s(두 배씩). 300000(5분)은 컨슈머 max.poll.interval.ms. 크기 **16 KB → 1 MB → 32 MB** = 바구니 batch.size → 트럭 max.request.size → 창고 buffer.memory(1 KB짜리는 없음). 트랜잭션: 프로듀서 transaction.timeout.ms 1분을 부탁, 브로커 transaction.max.timeout.ms 15분까지 허락
- (D31) 싱크 커넥터 = 평범한 컨슈머 그룹 connect-<name> → 진도는 __consumer_offsets / offset.storage.topic은 Kafka 밖 위치(소스: binlog 등). --reset-offsets는 기본 미리보기(dry run) → --execute 도장 + 그룹 비활성. 자동 커밋은 '처리 끝'이 아니라 '받은 것까지' → 다른 스레드로 넘기면 유실. auto.offset.reset=none = '알아서 하지 마' → 예외. Revoked=아직 내 것(커밋 OK) / Lost=이미 남의 것(커밋 금지)
- (D27 저녁) 인덱스 = 목차 공책: interval 4KB마다 한 줄(간격), size.max 10MB 공책 두께(꽉 차면 새 권=roll), 세그먼트마다 공책 따로(.index/.timeindex). MM2 Source=짐+대응표(재료), Checkpoint=책갈피 번역. small table + no co-partitioning → GlobalKTable. lag=건수(records-lag-max), latency=시간, rate=속도. ksqlDB 판별: CREATE AS→persistent / EMIT CHANGES→push / 둘 다 없음→pull
- (D26 저녁) 토폴로지 = 공장 설계도(입고 source → 작업대 processor·창고 store → 출고 sink), 태스크 = 파티션별 설계도 복사본. 테스트 드라이버: 번호표는 레코드로 밀고, 벽시계는 advanceWallClockTime으로 돌린다. 컴팩션은 키만 본다(헤더 무관)
- (D25) REST Proxy 컨슈머 = 은행 창구 번호표(받은 창구=base_uri로). Content-Type = vnd.kafka.**형식**.v2+json. 윈도우 grace = 시험 종료 + 추가 제출 시간, 닫힌 뒤 답안지는 버림(새 칸 X). log.roll.hours = 새 봉투 꺼내기 / log.retention.hours = 봉투 버리기(둘 다 168). 3.0+ 프로듀서는 멱등·acks=all이 기본
- (D24 저녁) MM2 커넥터 = Source 짐(레코드·설정·ACL) / Checkpoint 책갈피(us.checkpoints.internal) / Heartbeat 맥박. 비리더 브로커는 '여기 아니에요'만(NOT_LEADER_OR_FOLLOWER → 클라이언트가 재시도, 브로커 전달 X)
- (D24) push = 알림 구독(EMIT CHANGES, 계속 옴), pull = 한 번 검색(답 받고 끝). metadata.max.age.ms = 메타데이터 유통기한 5분. forward = 우체통(process()는 void)
- (D23) 브로커는 message로 시작(message.max.bytes), 토픽은 max로 시작(max.message.bytes). 네트워크 3 받고 I/O 8 처리, 요청 큐 500. "Values"가 붙으면 리파티션 없음(mapValues·flatMapValues·processValues). STREAM_TIME=손님 와야 넘어가는 번호표 / WALL_CLOCK=벽시계. forward=우체통에 넣어야 배달. 테스트 드라이버 벽시계는 가짜 → advanceWallClockTime
- (D22) retention.bytes = 창고(토픽)가 아니라 선반 하나(파티션) 한도, 기본 -1(무제한) — 1 GiB는 segment.bytes. EOS commit.interval.ms 100ms = 택배 봉인 주기(키우면 처리량↑, read_committed 지연↑). 스트림-테이블 조인 = 상자 올 때만 주소록 펼침(주소록 갱신은 출력 없음)
- (D20) 구조(파티션)=kafka-topics / 설정=kafka-configs. 리더만 몰림=완장 돌려주기(선호 리더 선출), 새 브로커=빈 교실이라 전학(재할당) 필요. Connect에선 serializer라는 말 없음 → converter(워커 기본, 커넥터 덮어쓰기). MM2 checkpoints=컨슈머 책갈피 / mm2-offsets=복사기 진행 위치. 위임 토큰=카프카가 찍은 임시 출입증 → SCRAM 창구. FULL=모든 변경에 default 보험. acks=all=ISR 페이지 캐시(fsync 아님, 복제로 지킴). broker.heartbeat 2초 보내고 9초면 끊김. process.roles=이 프로세스의 역할들
- (D19) BACKWARD = 뒤(옛 데이터)를 돌아보는 쪽 = 컨슈머 먼저 / FORWARD = 앞으로 나가는 쪽 = 프로듀서 먼저. send.buffer.bytes 128KB vs 컨슈머 receive.buffer.bytes 64KB = "보내는 게 두 배". 쿼터 초과 = 에러가 아니라 톨게이트 대기(throttle)
- (D18) ssl.client.auth: none=안 물어봄 / requested=없어도 익명(ANONYMOUS) 통과 / required=문전박대. PLAIN=평문(SSL 필수) vs SCRAM=계산 결과만·재시작 없이 추가. 컨슈머 ACL = 책(Topic READ) + 독서모임 출입증(Group READ). max.partition.fetch.bytes = "파티션마다 fetch" (fetch.max.bytes와 순서 반대)
- 이름 패턴(D9 점심 질문): `~.timeout.ms`=상대가 조용하면 죽음/실패 판정(session.timeout, request.timeout, broker.session.timeout) / `max.~`=내가 지킬 한도(max.poll.interval, max.request.size) / `그룹명.max.~`=기능 그룹 상한(fetch.max.bytes, replica.lag.time.max.ms) / `~.interval.ms`=주기(heartbeat, auto.commit)
- describe 필터 신호등: 🟡`--under-replicated-partitions`(ISR<Replicas) 🟠`--under-min-isr-partitions` 🔴`--unavailable-partitions`(리더 없음)
- 층 구분: 데이터(파티션·ISR)=kafka-topics.sh / 메타데이터(controller·quorum·voter)=kafka-metadata-quorum.sh
- 타임아웃 30 → 60 → 120: request → max.block → delivery
- 심판 1명 = partitioner.class / 검색대 여러 개 = interceptor.classes
- 하트비트 45초·3초 vs 처리 5분·500건
- 커밋 값 = 마지막 처리 +1 (책갈피는 다음에 펼 쪽에)
- commitAsync는 재시도 안 함(옛 커밋이 새 커밋 덮음) → 루프 async, finally sync
- 리스너 = onPartitions + 과거분사: Revoked(커밋) / Assigned(seek) / Lost(커밋 금지)
- 프로듀서 batch.size+linger.ms ↔ 컨슈머 fetch.min.bytes+fetch.max.wait.ms = "1바이트, 반 초"
- fetch = 버스 출발 규칙: "1명(1바이트) 타면 출발, 아무리 안 차도 0.5초 뒤 출발" — 먼저 오는 쪽
- 브로커 설정 = log. + 토픽 이름(log.retention.ms ↔ retention.ms). 예외: 브로커 M-M-B(message.max.bytes) ↔ 토픽 뒤집기(max.message.bytes)
- seek = 어디서(파티션) + 어디로(오프셋)
- 범위 밖: latest=끝으로 점프(조용한 유실) / earliest=남은 처음 / none=예외
- 주차장: buffer.memory = 주차장 크기 32MB / max.block.ms = 만차 때 입구 대기 60초 (크기는 memory, 기다림은 block)
- fetch 대기 짝: "바이트는 min, 시간은 max" — fetch.min.bytes=1 / fetch.max.wait.ms=500 (시간 설정에만 wait). fetch.max.bytes는 크기 상한
- 이사 비유: Revoked = 열쇠 건네며 정리(커밋) / Lost = 자물쇠 이미 바뀜(커밋 불가)
- 1MB 3형제: max.request.size(프로듀서) / message.max.bytes(브로커) / max.partition.fetch.bytes(컨슈머) — 키울 땐 같이
- 토픽 설정 = 브로커 기본값 위 포스트잇: 떼기 = OpType.DELETE (SET "" 아님), incremental = 조금씩 바꾸기
- NewTopic(이름, 파티션 수, (short) RF) = kafka-topics --create --topic --partitions --replication-factor
- Admin = 리모컨, 버튼 누르면 영수증(Future)만 받음 → .get()에서야 결과·에러
- seek 책갈피: 어느 책·몇 권(TopicPartition) + 몇 쪽(long) → seek(new TopicPartition("orders",0), 42L)
- 컨슈머 시간 3형제 3·45·300: heartbeat.interval 3초(연락 간격) / session.timeout 45초(연락 끊김 판정) / max.poll.interval 5분(일 안 함 판정)
- "보내는 간격 = interval, 끊기는 기준 = session.timeout" — 컨슈머 3초/45초, 브로커(KRaft) 2초/9초
- max.request.size 철자: max가 맨 앞, size가 맨 뒤 (프로듀서 크기 설정은 bytes 아니라 size)
- HW = 마라톤 ISR 그룹에서 가장 느린 사람 위치, 그룹에서 빠진 사람은 안 셈
- "누가 맡나"(assignor) vs "어디서 읽나"(rack 3종: client.rack + broker.rack + RackAwareReplicaSelector) — 위치 둘 + 규칙 하나
- 환자 비유(D9 저녁): 맥박(하트비트, 백그라운드 스레드)이 45초 안 잡힘 = session.timeout.ms / 5분 동안 말(poll) 없음 = max.poll.interval.ms. "heartbeat keeps running + 처리 느림" → 항상 max.poll.interval.ms. 해결: 값 늘리기 or max.poll.records 줄이기
- max.poll.interval.ms는 poll 주기가 아니라 poll 사이 **최대 허용** 간격(상한)
- group.protocol = 규칙서 종류(classic/consumer) / partition.assignment.strategy = 나눠주는 방법(assignor). 둘 다 컨슈머 설정
- 시험에서 "per topic / topic-level / --entity-type topics" 보이면 → max.message.bytes (브로커 message.max.bytes와 순서 뒤집힘)
- 식당 비유(D10): 홀 직원 num.network.threads 3 / 주방장 num.io.threads 8 / 대기 선반 purgatory — I/O = 디스크 일이라 사람 더 많음
- 저트래픽 토픽 리텐션 안 먹힘 → 토픽 segment.ms 낮추기 (브로커=log. 붙음, 토픽=log. 없음)
- 컴팩션 지연: min = 브레이크("너무 빨리 지우지 마", 0) / max = 마감일("너무 늦게 지우지 마", 무한)
- delete.retention.ms = 삭제 메모(delete)를 보관(retention)하는 하루(24h)
- partition.assignment.strategy = "파티션 할당 전략" 직역
- 접수 도장 비유: min.insync.replicas = 접수 완료로 인정할 최소 도장 수, 부족하면 접수 거절. acks=all일 때만 도장 검사
- unclean = 회의록 뒤처진 사람을 의장으로(가용성) vs 기다림(일관성, 기본)
- on/off 스위치는 enable.로 시작: enable.idempotence, enable.auto.commit, unclean.leader.election.enable(예외적으로 끝에)
- fsync = file synchronize: 메모장(페이지 캐시)→일기장(디스크) 강제 동기화. 카프카는 기본으로 안 함
- 리더 쏠림 복구 = `kafka-leader-election.sh --election-type preferred`(반장에게 완장 돌려주기, 데이터 이동 없음) / 복제본을 다른 브로커로 옮김 = `kafka-reassign-partitions.sh`(전학, 데이터 복사) / unclean = 유실 감수 비상 수단
- 멱등성 충돌: 미설정+acks=1 → 조용히 off(부탁 안 한 덤은 빼줌) / 명시 true+acks=1 → ConfigException(주문한 메뉴 못 만들면 주문 거절)
- 컴팩션 토픽 툼스톤은 retention.ms가 아니라 delete.retention.ms(1일). retention.ms는 delete 정책용
- 식당 비유 EOS: 멱등성 = 같은 서버의 재주문 중복 체크(교대하면 번호 리셋) / transactional.id = 서버 명찰(사람이 바뀌어도 그대로, epoch로 옛 사람 거절) / 트랜잭션 = 음식 내기 + 주문서 도장을 한 번에 / read_committed = 완성된 접시만
- sendOffsetsToTransaction = "보내기+오프셋+트랜잭션으로" 직역, 짝꿍은 그룹 이름표 consumer.groupMetadata()
- fetch.max.wait.ms(브로커가 0.5초 기다림) ≠ max.poll.interval.ms(컨슈머가 5분 안에 poll) — fetch는 버스(브로커), poll은 손님(컨슈머)
- 정적 멤버십 = group.instance.id(고정 사원증) / group.protocol = 규칙서 종류(classic·consumer)
- 묘비는 하루 세워 둔다: 툼스톤(value=null) 보존 = delete.retention.ms 24h (일반 데이터 retention.ms 7일과 구분)
- 쓰레기봉투 = 세그먼트: 꽉 차거나(segment.bytes 1GB) 수거일(segment.ms 7일)에 묶음. 쓰는 중인 봉투(활성 세그먼트)는 수거 안 함 → 저트래픽 토픽은 segment.ms
- 토픽 하나만 고치라면 log. 없는 토픽 설정(kafka-configs --entity-type topics)
- 책장 vs 쪽: assign(파티션 배정) / seek(TopicPartition, long) = 그 안의 몇 번으로 이동
- 트랜잭션: 오프셋은 보내고(sendOffsetsToTransaction) 확정은 마지막에 한 번(commitTransaction)
- ~.interval.ms = 주기: auto.commit.interval.ms 5초 = 스위치(enable.auto.commit)가 켜졌을 때 커밋 주기
- "책갈피는 5초, 버스는 반 초": auto.commit.interval.ms 5000 / fetch.max.wait.ms 500
- 펜싱 두 신분증: 번호판 = transactional.id(프로듀서, 코디네이터에 initTransactions로 등록·epoch+1, 재시작 좀비) / 배차표 버전 = consumer.groupMetadata()(컨슈머 그룹 세대, 리밸런스 좀비). 옛날엔 번호판뿐이라 번호판을 구역(파티션) 이름으로 달았음
- 트랜잭션 커밋 = 결혼식: 혼인신고(PrepareCommit) 순간 확정 → 테이블마다 팻말(마커) → 식 완료
- 3·45·300: heartbeat 3초 / session.timeout 45초 / max.poll.interval 300초 (0.5초는 fetch.max.wait.ms — 버스)
- "맥스 폴" 형제: max.poll.records(500) / max.poll.interval.ms(5분) — 둘 다 max.poll.로 시작
- Connect 내부 토픽 숫자 1 · 25 · 5 (config는 순서 때문에 1파티션 / offset / status)
- (D15 저녁) kafka-topics --describe 신호등: 🟡--under-replicated-partitions 🟠--under-min-isr-partitions(min.insync에서 'min-isr') 🔴--unavailable-partitions / --at-min-isr-partitions = 딱 최소치
- (D15 저녁) 툼스톤 보존 = **delete**.retention.ms(삭제 표시의 retention), 1일 — 컴팩션 토픽에서 retention.ms(7일)는 무관
- (D15 저녁) 저트래픽 토픽이 안 지워짐 → "토픽이면 log. 빼고, 한가하면 ms" → 토픽 segment.ms
- (D15 저녁) 트랜잭션 커밋 = 각 파티션에 commit marker(control record) 도장 — 오프셋 1개 차지, 앱엔 안 보임(41→43 구멍)
- (D15 저녁) 사망 판정 45초는 옛(session.timeout.ms)·새(브로커 group.consumer.session.timeout.ms) 둘 다 같음. 새 방식 하트비트만 5초
- (D15 저녁) seek(TopicPartition 봉투, long 쪽번호) — 인자 2개. assign=책 꽂기(오프셋 없음)
- (D16 아침) fetch 크기: 🚚 트럭 전체 = fetch.max.bytes 50MB / 📦 상자(파티션) 하나 = max.partition.fetch.bytes 1MB — 이름에 partition 있으면 상자
- (D16 아침) KIP-848 세션 타임아웃은 브로커로 이사 → group.consumer.session.timeout.ms (값은 45초 그대로)
- (D16 아침) Predicate = "누구를?", Filter = "버린다" — 툼스톤 버리기 = Filter + RecordIsTombstone
- (D16 아침) DLQ도 평범한 토픽 → 내부 토픽처럼 RF 기본 3 (단일 브로커면 실패). errors.log.enable은 불량 일지일 뿐
- (D16 아침) EOS 소스 롤링 = 결재 방식 바꾸기: 전원 교육(preparing) → 전원 적용(enabled)
- (D16 저녁) 소스 오프셋 저장 위치 판단: standalone → 🏠 서랍(로컬 파일 offset.storage.file.filename, 디스크 날아가면 처음부터) / distributed → 🏢 게시판(offset.storage.topic) / 싱크 → __consumer_offsets(connect-<이름>)
- (D16 저녁) 오프셋 리셋 리모컨: ⏹ PUT .../stop → 👀 GET .../offsets → 🧹 DELETE(또는 PATCH) .../offsets → ▶️ PUT .../resume. ⏸ pause로는 안 됨. seek()는 컨슈머 Java API(Connect 아님)
- (D16 저녁) 문제에 **controller**가 나오면 → kafka-metadata-quorum.sh ("누가 리더?" --status / "누가 lag?" --replication). kafka-configs=설정값, kafka-topics=파티션
- (D16 저녁) ISR이 시간 기준인 두 이유: 폭주 땐 건강한 팔로워가 개수로 뒤처져 들락날락(flapping) / 한가할 땐 멈춘 팔로워가 개수 차이가 작아 안 잡힘 (옛 replica.lag.max.messages 폐지)
- (D16 저녁) transactional.id 규칙: 동시에 살아 있는 인스턴스끼리는 다르게, 같은 자리를 이어받는 재시작은 같게 → K8s StatefulSet 파드 이름(-0,-1,-2) 사용. 재등록마다 epoch+1 → 옛 epoch 좀비 ProducerFencedException
- (D16 저녁) Connector 인스턴스(팀장 1명, taskConfigs로 일 나눔, 데이터 안 옮김) ≠ Task(직원 N명, poll/put). status에 connector와 tasks가 따로, tasks/{id}/restart 가능
- (D16 저녁) at-most-once를 일부러 쓰는 곳: 중복이 유실보다 나쁠 때(푸시·SMS), 금방 상하는 데이터(위치·시세). 실수형: auto commit + 다른 스레드 비동기 처리
- MM2 오프셋: "기록은 켜져 있고(emit.checkpoints true), 써 주기는 꺼져 있다(sync.group.offsets false)"
- 원격 토픽 이름 = 지점 사본 도장(`seoul.orders`) → 도장 있으면 고향으로 안 돌려보냄(루프 방지). 정책 이름은 Replication(복제)Policy
- 세션 타임아웃 구분 = 누가 누구를 감시하나: broker.session.timeout.ms(브로커→컨트롤러 9초) vs group.consumer.session.timeout.ms(컨슈머→코디네이터 45초, group.+consumer.+원래 이름)
- "per partition"이면 이름에도 partition: max.partition.fetch.bytes(1MB)
- KIP 번호 짝: 447 = 그룹 세대 넘겨서 인스턴스당 transactional.id 하나 / 890 = 4.0 Transactions V2, 트랜잭션마다 epoch+1(회차 번호 바뀐 표는 입장 불가) → hanging 방어
- 하트비트 2초 / 세션 9초 (KRaft 브로커): "2초마다 살아있어요, 9초 조용하면 아웃". 컨슈머는 3초 / 45초
- 브로커 기본값은 default. 접두어: default.replication.factor=1, num.partitions=1 (3은 MSK 기본)
- Values가 붙으면 키는 안전: mapValues·flatMapValues → 리파티션 없음
- 일시적 오류: sleep 금지(max.poll.interval.ms) → 재시도 토픽 또는 pause()+poll 유지+resume()
- (D21 저녁) 브로커 지표 신호등: 🔴 OfflinePartitionsCount(리더 없음) > 🟠 UnderMinIsrPartitionCount(리더 있음·ISR 부족) > 🟡 UnderReplicatedPartitions(팔로워 지연)
- (D21 저녁) 리밸런스 콜백 = 이사: Revoked(나가기 전, 커밋 O) / Lost(이미 쫓겨남, 커밋 X) / Assigned(새 집, seek)
- (D21 저녁) Streams 태스크 수 = 입력 파티션 수 (작업표 수 = 일감 수, 직원 수 무관 → 남는 스레드는 논다)
- ~~(D21 저녁) leader.imbalance.per.broker.percentage=10: "10% 넘으면 300초마다 완장 회수"~~ → ZooKeeper 모드 전용, 4.0에서 없어짐(2026-12-30 정정)
- (D21 저녁) 위임 토큰 = 임시 출입증: 같은 SCRAM 게이트(ScramLoginModule) + tokenauth="true" 스티커, 카프카가 직접 발급(OAuth 서버 X)
- (D28 아침) 기본값 삼총사는 전부 1: num.partitions=1, default.replication.factor=1, min.insync.replicas=1 (2는 실무 권장, 3/2는 MSK)
- (D28 아침) 키 없는 메시지 = "한 바구니 꽉 채우고 다음 바구니"(sticky). 레코드별 round-robin은 2.3 이전 또는 RoundRobinPartitioner 명시
- (D28 아침) 본문 공책 log.segment.bytes 1GB / 목차 공책 log.index.size.max.bytes 10MB / 목차 줄 간격 log.index.interval.bytes 4KB — 이름에 index 있어야 목차
- (D28 아침) ACL: 멱등은 공짜(Topic WRITE면 끝), 트랜잭션은 출입증 추가(TransactionalId WRITE)
- 트랜잭션 타임아웃: "프로듀서는 1분짜리 시험 신청(transaction.timeout.ms 60 s), 학교(브로커)는 최대 15분만 허락(transaction.max.timeout.ms)" — max 붙으면 브로커 상한, 넘으면 initTransactions() 실패
- flush = 변기 물 내리기: Kafka는 직접 안 누름(log.flush.interval.messages = Long.MAX) → OS가 write-back(dirty 페이지 ~30초 안), 내구성은 복제. acks=all ≠ fsync
- 트랜잭션 = 장바구니: 담기(출력 쓰기 + 오프셋, '결제 전') → 결제(commit) 때 트랜잭션 코디네이터가 목록에 있는 파티션 전부에 ✅ 도장. hanging = 목록 밖에 늦게 들어온 '결제 전' → 도장 영원히 없음 → LSO 정지
- (D29) Streams 상태 두 설정: **standby = 예비 메모장**(남의 메모장 복사본 → 장애 복구 빠름, 기본 0) / **application.server = 내 명함**(내 host:port → 다른 서버에 있는 키를 찾아감). bootstrap.servers는 브로커 주소, state.dir은 로컬 폴더
- (D29) 커밋 주기 삼형제: 컨슈머 auto.commit.interval.ms 5초 / Connect offset.flush.interval.ms 60초 / Streams commit.interval.ms 30초(EOS v2면 100ms)
- (D30) ACL DENY = **거부권(veto)**: 같은 요청에 DENY 하나라도 맞으면 ALLOW(와일드카드 User:* 포함)와 순서 상관없이 거부. 팀 전체 ALLOW + 특정 사용자 DENY로 예외 처리
- (D30) cleanup.policy 기본 = **delete** — "청소 기본은 버리기, 정리(compact)는 따로 신청"
- (D30) TopologyTestDriver = 가짜 카프카(브로커 X, 상태 저장 연산도 OK). 실제 클러스터 테스트는 EmbeddedKafka·Testcontainers(통합 테스트)
- 쫓겨날 때 원인 가르기: "죽었나? = session.timeout.ms(45초, 하트비트 끊김) / 멍때리나? = max.poll.interval.ms(5분, poll 사이 처리 너무 김)" → 처리 느림이면 max.poll.records 줄이기
- 압축 토픽 = 키 없으면 입장 불가(key=null → 브로커가 InvalidRecordException으로 거부). 톰스톤은 키 있음 + 값 null
- 프로듀서 버퍼 가득: 넣는 속도 > 빼는 속도(브로커 다운·느린 네트워크·쿼터·버스트) → send()가 max.block.ms(60초) 막힌 뒤 TimeoutException(BufferExhaustedException)
- (D33 저녁) 타임아웃 3형제: 예외가 send() 줄에서 = max.block.ms(60s, 메타데이터·버퍼 꽉) / 콜백 'Expiring' = delivery.timeout.ms(120s, 전체 기한) / 요청 1회 = request.timeout.ms(30s, 재시도됨). GC 정지 = 온몸이 멈춤 → 심장(하트비트)도 멈춤 → session.timeout.ms / 손만 느림 → max.poll.interval.ms. 호핑 창 수 = size ÷ advance. 파티션 '만들기'=createPartitions, '설정'=alterConfigs(num.partitions는 새 토픽 기본값). 인증서=여권 → 풀네임(DN)이 이름
- (D34 저녁) describe 필터 = **Isr 개수를 두 기준선에 대기**: Isr<RF → under-replicated / Isr=min → at-min-isr / Isr<min → under-min-isr(NotEnoughReplicas) / 리더 없음 → unavailable. 끝은 다 `-partitions`. "replication"은 metadata-quorum 쪽 옵션이니 섞지 말 것
- (D34 저녁) metadata-quorum은 **동사+옵션**: `describe --status`(대장·epoch·HW 요약 한 장) / `describe --replication`(노드별 LogEndOffset·Lag 표)
- (D34 저녁) 매핑 규칙 = 세 칸 그대로 읽기: 정규식 / 치환($숫자=괄호 번호, 쓰인 순서대로) / L·U. 앞에 User: 붙이기
- (D34 저녁) grace 판정 = 늦은 레코드가 **도착한 순간의 stream time** < 창 끝+grace 이면 받음. suppress(untilWindowCloses)는 닫힐 때 1번만
- (D34 저녁) 오프셋 순서 LogStart ≤ LSO(Last Stable) ≤ HW ≤ LEO. read_uncommitted→HW, read_committed→LSO까지
- (D34 저녁) buffer.memory 32 MB = 주차장 / max.request.size 1 MB = 트럭 한 대(브로커 1곳, 파티션당 배치 1개) / 브로커 socket.request.max.bytes 100 MB = 모든 요청의 문
- (D34 저녁) 경계는 **send() 리턴**: 호출→리턴 = max.block.ms 60s(넘으면 send() 줄에서 예외) / 리턴→콜백 = delivery.timeout.ms 120s(넘으면 콜백으로 예외). delivery ≥ linger + request.timeout
- (D35 아침) 내부 토픽 쌍둥이 = **50·3·2**: offsets.topic.num.partitions 50 / transaction.state.log.num.partitions 50, RF 3, transaction.state.log.min.isr 2. 트랜잭션 시간 3형제: 1개 = transaction.timeout.ms 60 s / 상한 = transaction.max.timeout.ms 15 min / **ID 비활성** = transactional.id.expiration.ms 7일. Connect EOS: **워커=source.support, 커넥터=support**. 위임 토큰 = 카프카 직접 발급·SCRAM+tokenauth·브로커 secret.key·토큰 연결로 새 토큰 불가. metadata-quorum: 한 덩어리=status / 표(every node·Lag)=replication. 매핑 규칙은 슬래시 세 칸 — 마지막 /L·/U 확인
- (D38 저녁) metadata-quorum: 대장 누구?=--status(현황판 한 장) / 누가 뒤처졌나?=--replication(출석부, 노드별 Lag). 파티션 결정: 손으로 쓴 주소(record.partition) > 분류기 > 우편번호 > 아무 칸. application.id: 그대로=group.id, 앞에 붙임=내부 토픽, 뒤에 붙음=client.id·transactional.id. TTD=레코드마다 출력. …Values = 키 안 건드림 = repartition 없음.
- (D40 저녁) Connect: **컨슈머 오토커밋 5초, Connect 오프셋 플러시 1분**(offset.flush.interval.ms 60000). JsonConverter schemas.enable = **기본은 무겁게**(true, schema+payload 봉투). offsets.retention.minutes 10080 = **오프셋도 로그도 7일** → 7일 넘게 빈 그룹은 auto.offset.reset으로 시작. Streams 내부 토픽 `<app.id>-<이름>-changelog/repartition`(접미사는 맨 뒤). commit.interval.ms **EOS는 자주 100 ms, ALO는 느긋하게 30 s**. hopping 창 개수 = size ÷ advance. REST Proxy 컨슈머 = **만들고 → 구독 → 읽고 → 지운다**
- 7일짜리는 '보존' 둘(retention.ms·offsets.retention.minutes=10080분), 하루짜리는 '묘비' 하나(delete.retention.ms) (D43)
- metadata-quorum: --status = 반장 보고서 한 장(LeaderId·Epoch·HW·voters), --replication = 출석부(노드마다 LEO·Lag). 쿼럼 로그는 __cluster_metadata 하나라 LEO도 노드마다 하나 (D43)
- REST Proxy: 쓰기는 /topics/{t}, 읽기·구독·커밋은 내 이름표 주소 /consumers/{g}/instances/{c}/ 아래 (D43)
- (D44) 멱등성은 기본 장착(3.0+ true, transactional.id 없어도 ON), 트랜잭션은 이름표 달면 추가 장착 — 트랜잭션 → 멱등성 필요, 반대 아님. 리더 아닌 브로커 = "여기 아니에요" 창구(NOT_LEADER_OR_FOLLOWER), 다른 창구로 가는 건 클라이언트
