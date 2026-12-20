---
title: "11장 카프카 보안 — 암호화 · 인증 · 인가"
chapter: 11
days: [D18]
updated: 2026-12-05
---

# 11장 카프카 보안 — 암호화 · 인증 · 인가

## 개요
카프카 보안은 세 가지 질문에 답하는 일이다. 대화가 엿들리는가(**암호화**, TLS), 너는 누구인가(**인증**, SSL 인증서나 SASL), 이 방에 들어가도 되는가(**인가**, ACL). 브로커는 리스너(포트)마다 보안 프로토콜을 고르고, 클라이언트는 `security.protocol`과 `sasl.mechanism`을 맞춘다. 인가는 KRaft의 `StandardAuthorizer`가 맡는다. 기본 규칙은 "ACL이 없으면 거부, Deny가 우선"이다. 그 밖에 delegation token, 재인증, 감사 로그를 가볍게 다룬다. MSK에서 포트 9094/9096/9098이 갈리는 이유가 바로 이 구조다.

## 그림으로 보기

```mermaid
flowchart LR
  C["클라이언트"] -- "① 암호화: SSL/TLS" --> L["브로커 리스너<br/>SASL_SSL / SSL / ..."]
  L -- "② 인증: SASL(SCRAM·OAUTHBEARER·GSSAPI·PLAIN)<br/>또는 mTLS 인증서" --> PR["Principal<br/>User:alice"]
  PR -- "③ 인가: ACL 확인" --> AZ{"Authorizer<br/>(StandardAuthorizer)"}
  AZ -- "Allow" --> OK["토픽 Read/Write"]
  AZ -- "Deny / ACL 없음" --> NO["AuthorizationException"]
```

## 목차
1. [보안 개요 · 리스너 프로토콜](#1-보안-개요--리스너-프로토콜)
2. [SSL/TLS · mTLS](#2-ssltls--mtls)
3. [SASL 메커니즘 (GSSAPI / PLAIN / SCRAM / OAUTHBEARER)](#3-sasl-메커니즘-gssapi--plain--scram--oauthbearer)
4. [인가 · ACL](#4-인가--acl)
5. [Delegation token · 재인증 · 감사](#5-delegation-token--재인증--감사)

---

## 1. 보안 개요 · 리스너 프로토콜

**한 줄 정의**: 리스너마다 `PLAINTEXT` / `SSL` / `SASL_PLAINTEXT` / `SASL_SSL` 중 하나를 골라 암호화와 인증 방식을 정한다.

**비유**: 회사 건물.
- 대화가 엿들리나? → 암호화
- 너 누구야? → 인증(authentication)
- 이 방 들어가도 돼? → 인가(authorization)

**동작 원리**
- 프로토콜 4종
  - `PLAINTEXT`: 암호화도 인증도 없다(기본값).
  - `SSL`: TLS 암호화. 인증서 인증은 선택이다.
  - `SASL_PLAINTEXT`: SASL 인증만 하고 암호화는 하지 않는다.
  - `SASL_SSL`: SASL 인증 + TLS 암호화.
- 브로커 설정
  - `listeners=INTERNAL://:9092,EXTERNAL://:9094`
  - `listener.security.protocol.map=INTERNAL:SASL_SSL,EXTERNAL:SSL`
  - `inter.broker.listener.name`
  - KRaft 컨트롤러는 `controller.listener.names`
- 클라이언트는 `security.protocol`을 설정한다(기본 PLAINTEXT).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `security.protocol` (클라이언트) | PLAINTEXT | SSL / SASL_PLAINTEXT / SASL_SSL |
| `listener.security.protocol.map` (브로커) | PLAINTEXT:PLAINTEXT,SSL:SSL,SASL_PLAINTEXT:SASL_PLAINTEXT,SASL_SSL:SASL_SSL | 리스너 이름 → 프로토콜 |

**시험 함정**
- "아이디/비번 인증 + 전 구간 암호화"라면 답은 `SASL_SSL`이다.
  - `SASL_PLAINTEXT`는 암호화가 없다.
  - `SSL`에는 SASL 로그인이 없다.
- 리스너 이름(INTERNAL 등)과 프로토콜(SASL_SSL 등)은 다른 개념이다. map이 둘을 잇는다.

**실무 연결**
- MSK 포트: 9092 평문, 9094 TLS, 9096 SASL/SCRAM, 9098 IAM.
- Debezium과 Iceberg sink 커넥터 설정에 `security.protocol=SASL_SSL`을 적는 이유가 이것이다.

---

## 2. SSL/TLS · mTLS

**한 줄 정의**: TLS는 통신을 암호화하고 인증서로 상대를 확인한다. mTLS는 브로커가 **클라이언트 인증서까지** 요구하는 방식이다.

**비유**: 건물 출입구 경비원.
- `ssl.client.auth=none`: 신분증을 묻지 않는다.
- `requested`: 신분증이 있으면 보여 달라고 하고, 없으면 "방문객(ANONYMOUS)" 이름표를 달고 들어간다.
- `required`: 신분증이 없으면 문전박대한다.

**동작 원리**
- 이름은 아직 "SSL"로 남아 있지만 실제 프로토콜은 TLS다.
- 클라이언트는 **truststore**(믿는 CA 목록)로 브로커 인증서를 검증한다.
  - `ssl.endpoint.identification.algorithm=https`(기본)이면 인증서의 호스트 이름(SAN)이 접속 주소와 맞는지도 확인한다.
- mTLS에서는 클라이언트도 **keystore**(내 인증서 + 개인키)가 필요하다.
  - 주체(principal)는 인증서 DN(`CN=app1,OU=...`)이고, `ssl.principal.mapping.rules`로 줄일 수 있다.
- TLS의 비용
  - CPU를 더 쓴다.
  - **zero-copy(sendfile)를 쓸 수 없다**. 브로커가 데이터를 직접 암호화해야 하기 때문이다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `ssl.client.auth` (브로커) | **none** | requested / required(mTLS) |
| `ssl.endpoint.identification.algorithm` | https | 호스트 이름 검증. 빈 값이면 꺼짐(중간자 공격 위험) |
| `ssl.keystore.type` | JKS | PKCS12/PEM 가능 |
| `ssl.protocol` | TLSv1.3 | |

```properties
# 클라이언트 (mTLS)
security.protocol=SSL
ssl.truststore.location=/certs/truststore.jks
ssl.keystore.location=/certs/app1.keystore.jks
```

**시험 함정**
- "SSL을 켰으니 클라이언트 인증도 된다"는 틀렸다. `ssl.client.auth=required`여야 인증까지 한다.
- `requested`에서 인증서 없이 접속하면 연결은 **성공**하고, 주체는 `User:ANONYMOUS`가 된다. 접근 허용 여부는 이후 ACL이 판단한다.
- TLS 리스너에서는 zero-copy 이점이 사라진다.

**실무 연결**
- MSK TLS 클라이언트 인증(9094)이 mTLS다. 이때 ACL principal은 인증서 DN이다.

**내가 헷갈렸던 점**
- 클라이언트 인증서가 없으면 거부하는 설정의 **이름을 몰랐다**.
  - 바로잡기: `ssl.client.auth=required`.
- 틀린 생각: `requested`에서 인증서가 없으면 거부된다.
  - 바로잡기: 거부되지 않고 **ANONYMOUS로 연결된다**. 정리하면 none은 안 물어봄, requested는 없어도 익명 통과, required는 문전박대.

---

## 3. SASL 메커니즘 (GSSAPI / PLAIN / SCRAM / OAUTHBEARER)

**한 줄 정의**: SASL은 "로그인 방법"을 끼워 넣는 틀이다. 메커니즘은 Kerberos(GSSAPI), 평문 비번(PLAIN), 챌린지-응답(SCRAM), OAuth 토큰(OAUTHBEARER) 중에서 고른다.

**비유**: 비밀번호를 말하는 방식의 차이.
- PLAIN은 비번을 그대로 불러 준다(그래서 반드시 암호 통화(TLS) 위에서만).
- SCRAM은 비번으로 **계산한 결과만** 보여 준다.

**동작 원리**
- 클라이언트는 `sasl.mechanism`, 브로커는 `sasl.enabled.mechanisms`(리스너별 지정 가능)를 쓴다. 둘 다 기본값은 GSSAPI다. 계정 정보는 `sasl.jaas.config`에 넣는다.
- **GSSAPI**: Kerberos. 기업 AD 환경에서 쓴다.
- **PLAIN**
  - 아이디와 비번을 그대로 보낸다 → **반드시 SASL_SSL**과 함께 써야 한다.
  - 브로커의 사용자 목록은 정적(JAAS 파일)이거나 콜백 핸들러로 가져온다.
- **SCRAM-SHA-256/512**
  - 비번을 직접 보내지 않는 챌린지-응답 방식이다.
  - 자격증명은 KRaft 메타데이터에 저장된다.
  - `kafka-configs`로 **재시작 없이** 사용자를 추가할 수 있다.
- **OAUTHBEARER**
  - OAuth 2 토큰을 쓴다(KIP-768로 OIDC 지원).
  - MSK IAM 인증도 이 계열이다(SASL_SSL + 클라이언트 라이브러리).

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `sasl.mechanism` (클라이언트) | GSSAPI | PLAIN / SCRAM-SHA-256·512 / OAUTHBEARER |
| `sasl.enabled.mechanisms` (브로커) | GSSAPI | 리스너별 지정 가능 |
| `sasl.jaas.config` | null | 로그인 모듈 + 계정 |

```properties
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="alice" password="...";
```
```bash
# SCRAM 사용자 추가 (브로커 재시작 없음)
kafka-configs --alter --add-config 'SCRAM-SHA-512=[password=...]' \
  --entity-type users --entity-name alice
```

**시험 함정**
- "비번을 평문으로 보내지 않음 + 재시작 없이 사용자 추가"라면 답은 **SCRAM**이다. PLAIN이 아니다.
- PLAIN을 쓰려면 SASL_SSL이 필수다.
- 클라이언트 `sasl.mechanism`의 기본값은 GSSAPI다. PLAIN이 아니다.

**실무 연결**
- MSK SASL/SCRAM(포트 9096, 자격증명은 Secrets Manager)은 `sasl.mechanism=SCRAM-SHA-512` + `security.protocol=SASL_SSL`이다.
- MSK IAM(포트 9098)은 OAUTHBEARER 계열이다.

**내가 헷갈렸던 점**
- 틀린 생각: 평문 미전송 + 재시작 없이 사용자 추가가 되는 건 PLAIN이다.
  - 바로잡기: **SCRAM-SHA-512**다. PLAIN은 비번을 평문으로 보내고(SSL 필수), 사용자 목록도 정적 JAAS다. SCRAM은 계산 결과만 보내고 `kafka-configs`로 재시작 없이 사용자를 추가한다.

---

## 4. 인가 · ACL

**한 줄 정의**: ACL 한 줄은 "**Principal** P가 **Host** H에서 **Resource** R에 **Operation** O를 **Allow/Deny**한다"는 규칙이다. KRaft에서는 `StandardAuthorizer`가 이를 판정한다.

**비유**: 도서관 출입.
- 책을 읽으려면 책(Topic READ) 권한과 독서모임 출입증(Group READ)이 둘 다 필요하다.
- 관장(super user)은 아무 데나 들어간다.

**동작 원리**
- 리소스 타입: Topic, Group, Cluster, TransactionalId, DelegationToken, User.
- 패턴: LITERAL, PREFIXED(`--resource-pattern-type prefixed`).
- 인가자: `authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer`(KIP-801).
  - ACL은 메타데이터 로그에 저장된다.
  - ZK 시절의 AclAuthorizer는 4.0에서 제거됐다.
- 판정 규칙
  1. **Deny가 Allow보다 우선**한다.
  2. 맞는 ACL이 없으면 **거부**한다.
  3. `super.users`는 ACL을 무시한다. 브로커 간 통신 주체는 보통 super user로 둔다.
- 최소 권한
  - 프로듀서: Topic WRITE. 트랜잭션을 쓰면 **TransactionalId WRITE**도 필요하다.
  - 컨슈머: Topic READ + **Group READ**.
  - read-process-write 앱은 위 둘을 합친 권한이 필요하다.
  - READ, WRITE, DELETE, ALTER는 DESCRIBE를 자동으로 포함한다.
  - 편의 옵션 `--producer`/`--consumer`를 쓰면 필요한 권한을 한 번에 준다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `authorizer.class.name` | "" (인가 없음) | KRaft: StandardAuthorizer |
| `allow.everyone.if.no.acl.found` | **false** | ACL 없으면 거부 |
| `super.users` | - | `User:admin;User:broker`, ACL 무시 |

```bash
kafka-acls --bootstrap-server b:9092 --command-config admin.properties \
  --add --allow-principal User:app1 --consumer --topic orders --group billing
```

**시험 함정**
- ACL이 하나도 없는 토픽에 super user가 아닌 사용자가 접근하면 **거부**된다.
- 컨슈머에 Group READ가 없으면 `GroupAuthorizationException`이 난다. 토픽 권한만으로는 부족하다.
- 트랜잭션 프로듀서는 Topic WRITE만으로는 부족하다. TransactionalId WRITE도 필요하다.
- Allow와 Deny가 겹치면 Deny가 이긴다.

**실무 연결**
- Iceberg sink 커넥터의 principal에는 Topic READ + Group `connect-<이름>` READ가 필요하다.
- Debezium(소스)에는 대상 토픽 WRITE와 Connect 내부 토픽 권한을 준다.
- MM2의 ACL 동기화는 WRITE ACL을 제외한다([10-mirroring.md](10-mirroring.md) 참고).

**내가 헷갈렸던 점**
- 틀린 생각: 컨슈머의 최소 권한은 Topic READ뿐이다.
  - 바로잡기: **Topic READ + Group READ**가 필요하다. 책 읽기 권한과 독서모임 출입증이 모두 있어야 한다. `--consumer --topic t --group g`로 한 번에 줄 수 있다.
- (D30 아침 모의고사 Q31 Don't know → 변형 ✅) 같은 사용자·토픽에 ALLOW READ와 DENY READ가 함께 있으면? → **DENY가 이긴다**(만든 순서 무관). 판단 순서: 맞는 DENY 있으면 거부 → 맞는 ALLOW 있으면 허용 → 없으면 거부(allow.everyone.if.no.acl.found=false). 요령: 거부는 거부권(veto).

---

## 5. Delegation token · 재인증 · 감사

**한 줄 정의**: delegation token은 한 번 강하게 인증한 프로세스가 받아 많은 단기 작업자에게 나눠 주는 가벼운 자격증명이다. 재인증은 오래 연결된 세션을 다시 확인하는 기능이고, 감사는 인가 결과를 로그로 남기는 기능이다.

**비유**: 정문에서 사원증으로 한 번 확인받은 팀장이 일일 방문증 여러 장을 받아 아르바이트생들에게 나눠 준다. 아르바이트생에게 사원증(keytab)을 복사해 줄 필요가 없다.

**동작 원리**
- Delegation token
  - Kerberos나 SSL로 인증한 프로세스가 브로커에서 토큰을 받는다.
  - 작업자(Spark executor 등)는 **SCRAM 메커니즘**으로 그 토큰을 써서 인증한다.
  - 인가는 여전히 ACL이 하고, 토큰 소유자를 기준으로 판정한다.
  - 브로커에 `delegation.token.secret.key`가 설정되어 있어야 한다.
- 재인증
  - `connections.max.reauth.ms`를 설정하면 오래 붙어 있는 연결도 주기적으로 다시 인증한다.
  - 토큰 만료나 권한 회수가 이미 열린 연결에도 반영된다.
- 감사
  - 인가자 로거(`kafka.authorizer.logger`)가 거부와 허용을 기록한다.
  - 운영 팁: 처음에는 Deny 로그만 남긴다.

**핵심 설정·기본값**

| 설정 | 기본값 | 메모 |
|---|---|---|
| `delegation.token.expiry.time.ms` | 1일 | 갱신 주기 |
| `delegation.token.max.lifetime.ms` | 7일 | 최대 수명 |
| `connections.max.reauth.ms` | 0 | 0이면 재인증 안 함 |

**시험 함정**
- delegation token이 푸는 문제는 "많은 단기 작업자가 keytab이나 인증서 배포 없이 인증하는 것"이다. 저장 데이터 암호화나 ACL 대체가 아니다.
- 토큰 인증은 SCRAM 메커니즘으로 한다.
- `connections.max.reauth.ms` 기본 0에서는 이미 연결된 클라이언트가 권한이 회수된 뒤에도 재인증 없이 계속 붙어 있을 수 있다.

**실무 연결**
- OAUTHBEARER나 MSK IAM처럼 토큰이 만료되는 방식에서는 재인증이 있어야 오래 사는 Connect 워커 연결에도 권한 변경이 반영된다.

---

## 복습에서 새로 헷갈린 점

- (D20 저녁 복습) 위임 토큰 인증 메커니즘을 OAUTHBEARER로 고름 → **SCRAM**(토큰 ID + HMAC을 SCRAM 사용자명·비밀번호처럼, `tokenauth=true`). OAUTHBEARER는 외부 IdP의 JWT.
- (D21 저녁 복습, 2회째) 또 OAUTHBEARER, JAAS 옵션도 `oauth.token`으로 고름 → 임시 출입증 비유: 같은 SCRAM 게이트(`ScramLoginModule`) + `tokenauth="true"` 스티커. 토큰은 **카프카가 직접 발급·검증**(외부 OAuth 서버 없음).
- (D28 아침 모의고사) 4.x 기본(멱등) 프로듀서 최소 ACL에 IDEMPOTENT_WRITE를 넣음 → 3.0+(KIP-679)부터 **Topic WRITE면 멱등 쓰기 허용**, IDEMPOTENT_WRITE는 deprecated. 트랜잭션이면 TransactionalId WRITE 추가. "멱등은 공짜, 트랜잭션은 출입증 추가".

## 관련 노트
- [01-kafka-basics.md](01-kafka-basics.md)
- [02-broker-topic-kraft.md](02-broker-topic-kraft.md) — listeners / advertised.listeners, KRaft 컨트롤러 리스너
- [03-producer.md](03-producer.md)
- [04-consumer.md](04-consumer.md) — 컨슈머 그룹(Group ACL 대상)
- [05-admin-client.md](05-admin-client.md)
- [06-internals.md](06-internals.md) — zero-copy(sendfile)
- [07-reliability.md](07-reliability.md)
- [08-exactly-once.md](08-exactly-once.md) — transactional.id(TransactionalId ACL)
- [09-connect.md](09-connect.md)
- [10-mirroring.md](10-mirroring.md) — MM2 ACL 동기화

## 출처
- Apache Kafka Security: https://kafka.apache.org/documentation/#security
- Apache Kafka Broker/Client configs: https://kafka.apache.org/documentation/#configuration
- Kafka Security Overview: https://kafka.apache.org/31/security/_print/
- KIP-801 StandardAuthorizer for KRaft: https://cwiki.apache.org/confluence/display/KAFKA/KIP-801%3A+Implement+an+Authorizer+that+stores+metadata+in+__cluster_metadata
- Amazon MSK 포트/인증: https://docs.aws.amazon.com/msk/latest/developerguide/port-info.html
- Amazon MSK SASL/SCRAM: https://docs.aws.amazon.com/msk/latest/developerguide/msk-password.html

## 내가 헷갈렸던 점 (모의고사·복습)

- (D33 저녁 복습 Q29) mTLS, 매핑 규칙 없음 → principal = User:인증서 Subject DN 전체. 짧게 하려면 ssl.principal.mapping.rules.
- (D34 저녁 Q9·V6) 매핑 규칙: Q9 `$2-$1/L` → ETL-Loader로 답(소문자·User: 누락 🔺), V6 `$1.$2/U` → PAY.SVC로 순서 뒤집음 ❌(정답 SVC.PAY). $숫자 = 괄호 번호, 치환 칸에 쓰인 순서 그대로
