# 11장 · Securing Kafka — 카프카 보안

🎬 [영상](https://claude.ai/artifact/V3NY5kgPD9tKumMqtHnQKE) · 🃏 [그림카드](https://claude.ai/artifact/QzVmPF9TduasHzcbJvaBpK) — claude.ai에서 열려요

!!! abstract "이 장 한 줄"
    카프카 보안은 세 질문으로 나뉘어요: **엿들리나?**(암호화·TLS), **누구냐?**(인증·TLS 인증서 또는 SASL), **해도 되나?**(인가·ACL). 여기에 위임 토큰·재인증·감사 로그, 그리고 저장 데이터 보호와 운영 보안을 얹어요. 이 장은 "리스너 하나 = 보안 프로토콜 하나"라는 구조에서 출발해요.

**읽는 시간**: 5분 · **기준**: 책 2판 흐름을 따라가되 Kafka 4.x(KRaft 전용, ZooKeeper 보안 절 삭제, StandardAuthorizer)로 고쳐 적었어요.

## 장의 흐름

```mermaid
flowchart LR
  A["① 위협과<br/>보안 계층"] --> B["② 리스너·<br/>프로토콜 4종"]
  B --> C["③ TLS 암호화·<br/>mTLS 인증"]
  C --> D["④ SASL<br/>메커니즘 4종"]
  D --> E["⑤ 재인증·<br/>위임 토큰"]
  E --> F["⑥ 인가(ACL)·<br/>감사"]
  F --> G["⑦ 메타데이터·<br/>플랫폼 보안"]
```

---

## ① 무엇을 지키나 — 데이터가 지나가는 길

책은 메시지 한 건이 프로듀서 → 브로커 → 복제 → 컨슈머로 흘러가는 길을 따라가며, 길목마다 무엇이 위험한지 짚어요.

```
 프로듀서 ──(네트워크)──▶ 리더 브로커 ──(복제)──▶ 팔로워 ──(네트워크)──▶ 컨슈머
    │ 누가 보냈나?          │ 디스크에 평문?        │                    │ 읽어도 되나?
    └ 인증                 └ 저장 데이터 보호       └ 브로커 간 TLS       └ 인가(ACL)
```

| 보안 요소 | 묻는 질문 | 카프카에서 |
|---|---|---|
| **암호화**(전송 중) | 엿들리나? | TLS |
| **인증** | 너 누구야? | TLS 인증서(mTLS) 또는 SASL → **Principal**(`User:alice`) |
| **인가** | 이걸 해도 돼? | Authorizer + ACL |
| **무결성·감사** | 바뀌지 않았나? 누가 했나? | TLS 무결성, 인가 로그 |
| **가용성** | 남용으로 죽지 않나? | 쿼터(3장·12장) |

## ② 리스너와 보안 프로토콜 4종

브로커는 **리스너(포트)마다** 프로토콜을 하나 골라요. 내부망·외부망·브로커 간 통신을 다른 리스너로 나눌 수 있어요.

| 프로토콜 | 암호화 | 인증 |
|---|---|---|
| `PLAINTEXT` | ✗ | ✗ |
| `SSL` | ✓ TLS | (선택) 클라이언트 인증서 |
| `SASL_PLAINTEXT` | ✗ | ✓ SASL |
| `SASL_SSL` | ✓ TLS | ✓ SASL |

```properties
listeners=INTERNAL://:9092,EXTERNAL://:9094,CONTROLLER://:9093
listener.security.protocol.map=INTERNAL:SASL_SSL,EXTERNAL:SSL,CONTROLLER:SSL
inter.broker.listener.name=INTERNAL
controller.listener.names=CONTROLLER
```

리스너 **이름**(INTERNAL)과 **프로토콜**(SASL_SSL)은 다른 것이고, map이 둘을 이어요. 클라이언트는 `security.protocol`로 같은 프로토콜을 골라요(기본 PLAINTEXT).

## ③ TLS — 암호화, 그리고 인증서로 인증(mTLS)

```
클라이언트                                   브로커
 truststore(믿는 CA) ──── 브로커 인증서 검증 ──▶ keystore(브로커 인증서+개인키)
 keystore(내 인증서) ◀─── 클라이언트 인증서 요구 ── ssl.client.auth=required  ← mTLS
```

| 포인트 | 내용 |
|---|---|
| 이름 | 설정 이름은 아직 `ssl.*`이지만 실제로는 TLS(4.x 기본 TLSv1.3) |
| 호스트 검증 | `ssl.endpoint.identification.algorithm=https`(기본) — 인증서 이름이 접속 주소와 맞는지 확인 |
| 클라이언트 인증 | `ssl.client.auth` = none(기본) / requested / required |
| Principal | 인증서의 DN에서 나오고, `ssl.principal.mapping.rules`로 줄여 쓸 수 있음 |
| 비용 | CPU 사용 증가, **zero-copy(sendfile)를 못 씀**(브로커가 직접 암호화해야 해서) |

자세한 비유(경비원의 신분증 확인 세 단계)는 [11장 개념 노트 §2](../../notes/kafka/11-security.md#2-ssltls--mtls)에 있어요.

## ④ SASL — 로그인 방식을 끼워 넣는 틀

| 메커니즘 | 한 줄 | 쓰는 곳 |
|---|---|---|
| **GSSAPI** | Kerberos | 기업 AD 환경 (클라이언트·브로커 기본값) |
| **PLAIN** | 아이디·비번을 그대로 보냄 → TLS 위에서만 | 단순 환경, 외부 콜백으로 검증 |
| **SCRAM-SHA-256/512** | 비번 대신 계산 결과만 주고받는 챌린지-응답, 자격증명은 KRaft 메타데이터에 | 재시작 없이 사용자 추가 (`kafka-configs`) |
| **OAUTHBEARER** | OAuth 2 / OIDC 토큰 | 외부 IdP, MSK IAM 계열 |

```properties
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="alice" password="...";
```

## ⑤ 재인증과 위임 토큰

| 기능 | 푸는 문제 | 요점 |
|---|---|---|
| **재인증** | 한번 붙은 연결은 비번이 바뀌거나 토큰이 만료돼도 계속 살아 있음 | `connections.max.reauth.ms`(기본 0 = 안 함)를 켜면 주기적으로 다시 인증 |
| **위임 토큰** | 수백 개 단기 작업자(Spark executor 등)에 keytab·인증서를 다 뿌리기 어려움 | 강하게 인증한 프로세스가 토큰을 받아 나눠 줌. 작업자는 SCRAM으로 토큰 인증, 권한은 토큰 소유자의 ACL |

```
팀장(Kerberos 인증) ──▶ 브로커: "토큰 주세요" ──▶ 토큰
   └▶ 작업자 1·2·3 … 토큰으로 접속 (SCRAM, 수명: 갱신 1일 / 최대 7일)
```

## ⑥ 인가(ACL)와 감사

ACL 한 줄 = "**Principal** P가 **Host** H에서 **Resource** R에 **Operation** O를 **Allow/Deny**".

| 항목 | 내용 |
|---|---|
| 인가자 | KRaft: `StandardAuthorizer` (ACL은 메타데이터 로그에 저장) |
| 리소스 | Topic, Group, Cluster, TransactionalId, DelegationToken, User |
| 패턴 | LITERAL, PREFIXED |
| 판정 | ① Deny가 Allow보다 우선 ② 맞는 ACL 없으면 거부(`allow.everyone.if.no.acl.found=false`) ③ `super.users`는 ACL 무시 |
| 최소 권한 | 프로듀서 Topic WRITE(+트랜잭션이면 TransactionalId WRITE), 컨슈머 Topic READ + Group READ |

```bash
kafka-acls.sh --bootstrap-server b:9092 --command-config admin.properties \
  --add --allow-principal User:app1 --consumer --topic orders --group billing
```

**감사**: 인가 결과는 `kafka.authorizer.logger`로 남아요. 거부(Deny)는 기본으로 기록되고, 허용까지 남기면 양이 많아서 보통 필요할 때만 켜요. 인증 실패·요청 로그도 감사 자료가 돼요.

## ⑦ 메타데이터·플랫폼 보안

| 2판 | 4.x |
|---|---|
| ZooKeeper를 따로 지켜야 했음(SASL·TLS·znode ACL) | **ZooKeeper 없음** → 컨트롤러 리스너(`controller.listener.names`)를 TLS·인증으로 지키면 됨 |
| | 저장 데이터: 카프카는 디스크 암호화를 직접 하지 않음 → 볼륨 암호화(MSK는 KMS) 또는 **종단간(애플리케이션) 암호화** |
| | 비밀번호 보호: 설정 파일에 평문 대신 `ConfigProvider`(파일·환경변수·외부 비밀 저장소) |
| | OS·네트워크: 방화벽, 최소 권한 계정, 로그·keystore 파일 권한 |

!!! warning "2판 → 4.x에서 달라진 점"
    - **ZooKeeper 보안 절이 통째로 사라졌어요.** 4.0은 KRaft 전용이라 메타데이터 보호는 컨트롤러 리스너 보안이에요.
    - 인가자는 ZK 기반 `AclAuthorizer`가 제거되고 **`StandardAuthorizer`**(KIP-801)만 남았어요. SCRAM 자격증명도 KRaft 메타데이터에 저장돼요.
    - 기본 TLS가 TLSv1.3이고, OAUTHBEARER는 OIDC(KIP-768)를 지원해요.
    - 3.0+부터 멱등 프로듀서는 Topic WRITE면 되고 `IDEMPOTENT_WRITE` 권한은 deprecated예요.

!!! tip "실무 연결"
    MSK의 포트가 갈리는 이유가 ② 구조예요: 9092 평문 · 9094 TLS(mTLS) · 9096 SASL/SCRAM(비밀번호는 Secrets Manager) · 9098 IAM(OAUTHBEARER 계열). Debezium·Iceberg sink 커넥터 설정에 `security.protocol=SASL_SSL`과 `sasl.mechanism`을 적고, sink 계정에는 Topic READ + Group `connect-<이름>` READ, Debezium 계정에는 대상 토픽 WRITE와 Connect 내부 토픽 권한을 줘요. MSK 저장 데이터는 KMS 볼륨 암호화로 처리돼요.

## 시험 포인트 (CCDAK)

1. "아이디/비번 + 전 구간 암호화" = `SASL_SSL`. `SASL_PLAINTEXT`는 암호화가 없어요.
2. `ssl.client.auth` 세 값(none / requested / required)의 차이.
3. SASL 메커니즘 4종의 특징(특히 SCRAM vs PLAIN), 클라이언트·브로커 기본값은 GSSAPI.
4. ACL 판정: Deny 우선, ACL 없으면 거부, super user 예외. 컨슈머는 Group READ도 필요.
5. 위임 토큰은 SCRAM으로 인증하고, 재인증은 `connections.max.reauth.ms`.

## 더 보기

- 개념 노트: [11장 보안](../../notes/kafka/11-security.md) · 관련: [2장 브로커·리스너](../../notes/kafka/02-broker-topic-kraft.md), [6장 내부(zero-copy)](../../notes/kafka/06-internals.md), [8장 트랜잭션(TransactionalId)](../../notes/kafka/08-exactly-once.md)
- 다음 요약: 12장 Administering Kafka (토픽·그룹·설정·파티션 관리)
- 출처: [O'Reilly — Kafka: The Definitive Guide, 2nd ed. 목차](https://www.oreilly.com/library/view/kafka-the-definitive/9781492043072/) · [Apache Kafka — Security](https://kafka.apache.org/documentation/#security) · [Apache Kafka — Broker configs](https://kafka.apache.org/documentation/#brokerconfigs) · [KIP-801 StandardAuthorizer](https://cwiki.apache.org/confluence/display/KAFKA/KIP-801%3A+Implement+an+Authorizer+that+stores+metadata+in+__cluster_metadata) · [Amazon MSK 포트 정보](https://docs.aws.amazon.com/msk/latest/developerguide/port-info.html)
