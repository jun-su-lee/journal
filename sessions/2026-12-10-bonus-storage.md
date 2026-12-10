---
day: 24
slot: bonus (사용자 질문 세션)
topics: [record-batch-format, page-cache-mmap, batching-throughput-latency, produce-request-wire]
review_of: []
note: "D24 중 사용자 질문으로 진행한 저장 구조 딥다이브. 6장 '물리 저장'·'인덱스', 3장 배치, 1장 요약을 바이트·OS 수준까지 내려가 본 기록. 문제 출제 없음"
---

# D24 보너스 — 메시지는 디스크와 네트워크에서 어떻게 생겼나 (Kafka 4.x 기준)

질문 순서대로 정리했다. 6장 노트의 [물리 저장](../notes/kafka/06-internals.md#물리-저장-파티션-디렉터리와-세그먼트)·[인덱스](../notes/kafka/06-internals.md#인덱스-index와-timeindex) 절을 바이트·OS 수준으로 보충한다.

## 1. "메시지는 바이트 배열"이면 실제로 어떻게 저장되나

- **직렬화는 클라이언트 몫**이다. 브로커는 key/value 안이 JSON인지 Avro인지 모른다.
- 다만 바이트를 그냥 쏟아붓지 않는다. **RecordBatch(v2)** 로 감싸서 `토픽-파티션/<base offset>.log`에 append-only로 붙인다.
- 흐름: `객체 → Serializer → byte[] → (파티션별) RecordBatch → 압축 → 전송 → 브로커가 오프셋 기록 → .log 끝에 append`

## 2. 실제 바이트 — 레코드 2개짜리 배치 hexdump (123B)

key `user-1`/`user-2`, value `{"name":"kim"}`/`{"name":"lee"}`, 두 번째 레코드에 헤더 `src=web`, 압축 없음. 스펙대로(CRC32C, zigzag varint) 직접 만든 바이트다(브로커가 쓴 파일은 아님).

```
00000000: 00 00 00 00 00 00 00 00 00 00 00 6f 00 00 00 00  ...........o....
00000010: 02 3a c6 7f 6a 00 00 00 00 00 01 00 00 01 9b 05  .:..j...........
00000020: 8e c0 00 00 00 01 9b 05 8e c0 05 ff ff ff ff ff  ................
00000030: ff ff ff ff ff ff ff ff ff 00 00 00 02 34 00 00  .............4..
00000040: 00 0c 75 73 65 72 2d 31 1c 7b 22 6e 61 6d 65 22  ..user-1.{"name"
00000050: 3a 22 6b 69 6d 22 7d 00 44 00 0a 02 0c 75 73 65  :"kim"}.D....use
00000060: 72 2d 32 1c 7b 22 6e 61 6d 65 22 3a 22 6c 65 65  r-2.{"name":"lee
00000070: 22 7d 02 06 73 72 63 06 77 65 62                 "}..src.web
```

**배치 헤더 (61B 고정)**

| 위치 | 필드 | 크기 | 예시 값 |
|---|---|---|---|
| 0x00 | baseOffset | int64 | 0 (브로커가 기록) |
| 0x08 | batchLength | int32 | 111 (이 뒤 바이트 수) |
| 0x0C | partitionLeaderEpoch | int32 | 0 |
| 0x10 | **magic** | int8 | 2 = v2 |
| 0x11 | crc | uint32 | attributes~끝의 CRC32C |
| 0x15 | attributes | int16 | 압축 코덱(하위 3비트)·트랜잭션·컨트롤 배치 |
| 0x17 | lastOffsetDelta | int32 | 1 |
| 0x1B | baseTimestamp / maxTimestamp | int64 ×2 | |
| 0x2B | producerId / producerEpoch / baseSequence | int64·int16·int32 | -1 (멱등 아님) |
| 0x39 | recordsCount | int32 | 2 |

**레코드 (가변)**: `length · attributes · timestampDelta · offsetDelta · keyLength · key · valueLength · value · headers[]`
- 숫자는 전부 **zigzag varint**. `0x34` = 52 → 52/2 = 26바이트. key가 null이면 keyLength = `01`(-1).
- 오프셋·타임스탬프는 절댓값이 아니라 **배치 기준 delta** → 보통 1바이트.
- 압축하면 0x3D 이후 레코드 영역 전체가 압축되고, 61B 헤더만 평문으로 남는다.
- Schema Registry를 쓰면 value 앞 5바이트가 `00` + schema ID(4B). 카프카에겐 그냥 바이트.
- 확인 도구: `kafka-dump-log.sh --files 00000000000000000000.log --print-data-log`

## 3. RecordBatch라는 포맷이 정확히 뭔가

- 카프카가 자체 정의한 바이너리 레이아웃(`DefaultRecordBatch.java`, `DefaultRecord.java`). Avro·Protobuf 같은 범용 포맷이 아니다.
- **프로듀서 메모리 = 네트워크 = 브로커 디스크 = 컨슈머 응답이 바이트 단위로 같은 포맷**. 그래서 브로커는 변환 없이 붙이고(오프셋 등 몇 필드만 수정), `sendfile()`로 그대로 내보낸다. 압축된 배치는 컨슈머까지 압축된 채로 간다.
- 배치가 단위인 것들: 압축, CRC, 오프셋(base + delta), 멱등성(producerId·epoch·sequence), 트랜잭션 플래그·컨트롤 배치, 복제.
- 버전: v0(0.8, 메시지마다 오프셋·CRC) → v1(0.10, 타임스탬프 추가) → **v2(0.11, KIP-98)**. EOS를 넣으면서 배치 헤더로 재설계. 4.0부터 v0/v1 쓰기 지원 제거.

## 4. 페이지 캐시와 mmap

**페이지 캐시**: 커널이 남는 RAM에 파일 내용을 4KB 페이지로 들고 있는 것(`free -h`의 `buff/cache`).
- `write()`는 페이지 캐시에 복사되면 반환(dirty page) → 디스크 기록은 커널이 나중에.
- `read()`는 캐시에 있으면 RAM에서 바로.

**카프카가 JVM 힙 대신 페이지 캐시에 맡기는 이유**
1. 이중 캐싱 없음 2. GC 부담 없음(힙 밖) 3. 자바 객체 오버헤드 없음 4. 브로커 재시작해도 캐시 유지 5. `sendfile` zero-copy와 맞물림
- tail을 읽는 컨슈머는 방금 쓴 데이터 = 캐시에 있는 데이터 → **정상 상태에선 디스크 읽기 ≈ 0**.
- 실무: 힙은 작게(6GB 안팎), 나머지 RAM은 비워서 페이지 캐시로. 오래된 데이터를 읽는 lagging 컨슈머는 디스크 I/O를 일으키고 캐시를 오염시킨다.
- 기본으로 fsync하지 않는다. 전원 장애 대비는 디스크가 아니라 **복제**(`acks=all` + `min.insync.replicas`).

**mmap**: 파일(=페이지 캐시)을 프로세스 주소 공간에 붙여서 배열처럼 접근. 시스템 콜·복사 없음. 없는 페이지를 건드리면 page fault로 커널이 채움.
- `.index`/`.timeindex`는 `MappedByteBuffer`로 연다. 이유: **이진 탐색**은 랜덤 접근이 많고, 엔트리가 고정 크기(8B/12B)라 배열처럼 다루기 좋고, 파일이 작아 거의 항상 캐시에 있다. 활성 세그먼트 인덱스는 10MB로 미리 잡고 롤링 때 잘라낸다. 최신 엔트리 쪽을 먼저 탐색하는 최적화(KAFKA-6432).
- `.log`는 mmap 안 함: 쓰기는 순차 append, 읽기는 `sendfile`이라 애플리케이션이 바이트를 볼 일이 없다.

## 5. "리눅스가 JVM에 바로 써주면 되지 않나?"

- 바로 쓰는 방법은 있다: **mmap**, **O_DIRECT**(페이지 캐시 우회, DMA로 프로세스 버퍼에 직접 — Oracle·InnoDB·ScyllaDB 방식).
- 하지만 **JVM 힙에는 못 쓴다**. GC가 객체를 옮기므로(compaction) 커널·DMA가 쓸 고정 주소가 없다. 힙 ByteBuffer로 I/O하면 JVM이 임시 DirectByteBuffer를 거쳐 **한 번 더 복사**한다 → 고성능 I/O는 off-heap(Direct/Mapped)을 쓴다.
- 카프카가 O_DIRECT + 자체 캐시를 안 쓰는 이유: `sendfile` 불가(페이지 캐시가 전제), readahead·write-behind를 직접 구현해야 함, 재시작 시 캐시 소실. 순차 쓰기·tail 읽기는 OS가 제일 잘하는 패턴.
- 핵심: 브로커는 내용을 해석하지 않으므로 **데이터가 JVM을 지나갈 이유가 없다**. `디스크 → 페이지 캐시 → NIC`가 가장 짧은 경로. 브로커가 내용을 직접 봐야 하는 건 인덱스(이진 탐색)뿐 → 그래서 인덱스만 mmap.

## 6. 1장 요약 — 카프카 시작하기

(책 본문 없이 원서 2판 1장 구성을 기억으로 정리한 것. 개념 상세는 [1장 노트](../notes/kafka/01-kafka-basics.md))
- **Pub/Sub 등장 배경**: 직접 연결의 거미줄 → 중간 서버 → 용도별 큐 시스템 난립 → 범용 중앙 시스템 필요.
- **기본 개념**: 메시지·배치, 스키마(Avro 권장), 토픽·파티션(순서는 파티션 안에서만), 프로듀서·컨슈머·오프셋·컨슈머 그룹, 브로커·클러스터·컨트롤러·리더/팔로워, 보존·컴팩션, 다중 클러스터와 MirrorMaker.
- **왜 카프카**: 다중 프로듀서, 다중 컨슈머(읽어도 안 사라짐), 디스크 기반 보존, 확장성, 고성능, 플랫폼(Connect·Streams).
- **이용 사례**: 활동 추적, 메시지 교환, 지표·로그 수집, 커밋 로그(CDC), 스트림 처리.
- **기원**: 링크드인의 지표·활동 추적 문제 → 제이 크렙스·네하 나크헤데·준 라오 → 2010 공개, 2011 아파치 인큐베이터, 2012 졸업, 2014 Confluent. 이름은 "쓰기에 최적화된 시스템"이라 작가 이름에서.

## 7. 처리량은 늘고 지연도 늘어난다 — 모순 아닌가

- **처리량** = 단위 시간에 총 몇 개(msg/s), **지연** = 메시지 하나가 도착하기까지 걸린 시간(ms). 다른 것을 잰다.
- 비유: **택시 vs 버스**. 버스는 40명 찰 때까지 기다려서 각자는 늦게 도착(지연↑)하지만 시간당 더 많이 옮긴다(처리량↑).
- 숫자: 요청 고정비 1ms + 메시지당 0.01ms, 메시지 0.1ms마다 생성
  - 1개씩: 1.01ms/요청 → 약 990 msg/s, 지연 약 1ms
  - 100개씩: 2ms/요청 → 5,000 msg/s, 대신 첫 메시지는 모이는 동안 ~10ms 대기 → 지연 최대 ~12ms
- 조절: `linger.ms`(4.0부터 기본 5, 이전 0), `batch.size`(차면 즉시 전송).
- **직관이 맞는 경우도 있다**: 과부하로 요청이 줄 서서 늘어난 지연은 처리량 저하와 같이 온다. 책의 트레이드오프는 "일부러 기다린" 지연 이야기.

## 8. 배치 헤더 vs 데이터 비율

key 10B, 레코드 간격 1ms, 압축·사용자 헤더 없음으로 실제 바이트를 만들어 잰 값.

| value | 레코드 수 | 배치 크기 | 레코드당 오버헤드 | **데이터 비율** |
|---:|---:|---:|---:|---:|
| 10B | 1 | 88B | 7.0B | 22.7% |
| 10B | 10 | 331B | 7.0B | 60.4% |
| 10B | 100 | 2.8KB | 7.7B | 70.6% |
| 10B | 1000 | 28.9KB | 8.9B | 69.1% |
| 100B | 1 | 180B | 9.0B | 61.1% |
| 100B | 10 | 1.3KB | 9.0B | 87.9% |
| 100B | 100 | 12KB | 9.7B | 91.4% |
| 1KB | 1 | 1.1KB | 9.0B | 93.5% |
| 1KB | 100 | 102KB | 9.7B | 99.0% |

- 61B 헤더는 10개만 묶어도 무시할 만해진다. 그다음은 **레코드당 7~11B**가 비율을 정한다.
- 레코드 수를 늘려도 비율이 조금 떨어지는 이유: varint는 값이 커지면 길어진다(offsetDelta 64번째부터 2B, 8192번째부터 3B. value 64B 넘으면 길이 2B).
- 결국 **메시지 크기**가 가장 중요: 수십 B 메시지는 70% 근처가 한계, 수백 B 이상은 90%+.
- 비교: v0/v1은 메시지당 약 34B 오버헤드 → v2에서 7~11B로.

## 9. 네트워크 수준 — RecordBatch를 감싸는 포장

```
이더넷(14B+4B) > IP(20B) > TCP(20~32B) > [TLS 약 29B] >
  카프카 size(4B) > 요청 헤더(api_key, api_version, correlation_id, client_id) >
    ProduceRequest(transactional_id, acks, timeout_ms, topics[name, partitions[index, records]])
      └ records = RecordBatch 통째로
```

- 카프카는 HTTP가 아니라 **TCP 위 자체 바이너리 프로토콜**.
- **토픽 이름·파티션 번호는 RecordBatch가 아니라 요청 본문에 있다** → `.log`에는 토픽 이름이 없고 디렉터리 이름(`orders-0/`)이 그 역할.
- **두 단계 배치**: 레코드 → 파티션별 RecordBatch → 같은 브로커(리더)로 가는 배치들 → ProduceRequest 하나.
- 바이트 근사: 100B 레코드 1개 단독 전송 ≈ 290B(데이터 약 38%), 100개 묶으면 약 87%(MTU 1500 단위 패킷마다 TCP/IP 약 70B).
- **진짜 비용은 바이트보다 요청 횟수**: `acks=all` 복제 대기, 브로커 네트워크/I/O 스레드 처리, 시스템 콜·패킷 처리가 요청마다 든다.
- 관련 설정: `max.in.flight.requests.per.connection`(기본 5, 왕복 대기를 겹침), `max.request.size`(기본 1MB).
- 반대 방향 **FetchResponse**도 `records`에 디스크 RecordBatch가 그대로 → 응답 헤더만 브로커가 쓰고 records는 `sendfile`. 컨슈머 쪽 배치 조절은 `fetch.min.bytes` + `fetch.max.wait.ms`.

## 시험 포인트로 다시 보기
- 압축 단위는 **배치**, 압축 해제는 **컨슈머**. 토픽 `compression.type`이 프로듀서와 다르면 브로커가 재압축(기본 `producer`면 그대로).
- 처리량↑ 지연↑: `linger.ms`↑, `batch.size`↑, 압축 사용 / 지연↓: `linger.ms=0`(4.0 기본은 5ms).
- TLS를 켜면 zero-copy(`sendfile`)가 깨진다.
- `kafka-dump-log.sh` = 세그먼트 배치 출력, `kafka-log-dirs.sh` = 디스크 사용량.

## 출처
- Record batch format: https://kafka.apache.org/documentation/#recordbatch
- Protocol guide (요청 헤더·ProduceRequest·FetchResponse): https://kafka.apache.org/protocol
- KIP-98 (v2 포맷, EOS): https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging
- Persistence·efficiency 설계(페이지 캐시, sendfile): https://kafka.apache.org/documentation/#design_filesystem
- KAFKA-6432 (인덱스 cache-friendly 탐색): https://issues.apache.org/jira/browse/KAFKA-6432
- Producer configs (linger.ms 기본값 4.0): https://kafka.apache.org/40/configuration/producer-configs/

## 내 답 / 메모
