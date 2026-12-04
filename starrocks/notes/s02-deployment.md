---
title: StarRocks 배포 개념 노트
unit: S2
learned: 2026-11-21
updated: 2026-12-05
---

# S2 배포

## 개요

배포 선택지는 학습용 Docker `allin1`(shared-nothing), Docker Compose shared-data(FE + CN + MinIO), 운영용 수동 배포 또는 Kubernetes(StarRocks Operator + Helm)다. 시험·면접의 뼈대는 "shared-data로 띄우는 설정(`run_mode`)", "저장 위치 객체(Storage Volume)의 ALTER/DROP 규칙", "Stream Load가 FE에서 BE/CN으로 리다이렉트되는 이유", "MySQL 프로토콜로 FE:9030 접속"이다. 문서 기준 4.1.x(컨테이너는 4.1.0 피하고 4.1.1+). SQL 전문은 외우지 않고 설정 이름·키워드만 기억한다(사용자 요청).

## 그림으로 보기

```mermaid
flowchart LR
  CLI["curl Stream Load"] -- "1. PUT FE:8030" --> FE["FE"]
  FE -- "2. HTTP 307 리다이렉트" --> CLI
  CLI -- "3. 데이터 직접 전송<br/>--location-trusted" --> CN["BE / CN :8040"]
  CN -- "segment 쓰기" --> SV["Storage Volume<br/>s3://bucket/"]
  FE -. "메타·tablet 목록" .- CN
  BI["MySQL 클라이언트"] -- ":9030" --> FE
```

## 1. 배포 선택지

**한 줄 정의**: 로컬 학습은 Docker, 운영은 수동 배포(fe.conf/be.conf/cn.conf) 또는 K8s Operator.

**비유**: allin1 = 원룸, shared-data compose = 오피스텔 + 창고, Operator = 관리사무소가 있는 아파트.

**동작 원리**

| 방식 | 구성 | 모드 |
|---|---|---|
| Docker `allin1` | FE + BE 한 컨테이너 | shared-nothing |
| Docker Compose shared-data | FE + CN + MinIO | shared-data |
| 수동 배포 | fe.conf / be.conf / cn.conf | 둘 다 |
| Kubernetes | Operator + Helm | 둘 다 |

- Docker 리소스: RAM 4GB, 디스크 10GB. allin1 root 비밀번호 기본 없음.

**함정**
- "allin1은 shared-data" → 틀림, shared-nothing.

**실무 연결**
- MSK·Iceberg 쪽 실습은 MinIO 대신 S3를 쓰면 같은 흐름.

**내가 헷갈렸던 점**
- (없음) — 사용자 피드백으로 allin1·포트는 짧게 처리.

## 2. 포트 지도

**한 줄 정의**: 클라이언트는 FE 9030(MySQL), Stream Load는 FE 8030(HTTP), 노드 등록은 heartbeat 9050·edit_log 9010.

**비유**: 건물 출입구별 용도 — 손님 입구(9030), 화물 입구(8030), 직원 통로(9010/9050).

**핵심 설정·기본값**

| 노드 | 포트 | 이름·용도 |
|---|---|---|
| FE | 8030 | http (Stream Load 진입점) |
| FE | 9020 | rpc |
| FE | 9030 | query (MySQL 프로토콜) |
| FE | 9010 | edit_log (FE 간 메타 복제, ADD FOLLOWER) |
| FE | 6090 | cloud_native_meta_port (shared-data) |
| BE/CN | 9060 | be_port (Thrift) |
| BE/CN | 8040 | http (Stream Load 실제 수신, ErrorURL 로그) |
| BE/CN | 9050 | heartbeat_service_port (ADD BACKEND / COMPUTE NODE) |
| BE/CN | 8060 | brpc |
| BE/CN | 9070 | starlet (shared-data) |

**함정**
- MySQL 클라이언트 포트를 8030(HTTP)이나 8040(BE HTTP)으로 고르기.

**실무 연결**
- Metabase·DBeaver·dbt-starrocks 모두 MySQL 커넥터로 FE:9030.

**내가 헷갈렸던 점**
- (없음)

## 3. shared-data 모드 설정: run_mode

**한 줄 정의**: fe.conf `run_mode = shared_data`(기본 `shared_nothing`) + `cloud_native_storage_type = S3`.

**비유**: 건물 설계도에 "공용 창고 사용"이라고 적는 한 줄.

**핵심 설정·기본값**

| 설정 | 위치 | 기본값 | 메모 |
|---|---|---|---|
| `run_mode` | fe.conf | `shared_nothing` | shared-data면 `shared_data` |
| `cloud_native_storage_type` | fe.conf | (기록 없음) | S3 |
| `storage_root_path` | cn.conf | - | shared-data에선 로컬 **캐시** 경로 |

**함정**
- be.conf `storage_root_path`나 CREATE DATABASE 옵션으로 모드를 정한다고 착각.

**실무 연결**
- Operator 배포에서도 결국 이 fe.conf 값이 들어간다.

**내가 헷갈렸던 점**
- 11-21 아침 "모름" → 정답 `run_mode = shared_data`. 11-22 저녁엔 키는 맞혔으나 기본값 `shared_nothing` 누락 → 11-24에 해제.

## 4. Storage Volume

**한 줄 정의**: shared-data에서 데이터가 저장될 오브젝트 스토리지 위치를 담은 SQL 객체. DB 생성 전 기본 볼륨이 필요하다.

**비유**: Snowflake external volume / Iceberg warehouse 경로 같은 "저장 위치 객체".

**동작 원리**
- `CREATE STORAGE VOLUME ... TYPE = S3 LOCATIONS = ("s3://bucket/") PROPERTIES (endpoint, 키, use_instance_profile ...)` → `SET ... AS DEFAULT STORAGE VOLUME` → CREATE DATABASE(`SHOW CREATE DATABASE`에 `storage_volume` 표시).
- 테이블 속성 `storage_volume`, `datacache.enable`.
- 수명주기 규칙(v3.1부터):

| 동작 | 가능 | 불가 |
|---|---|---|
| ALTER | 자격 증명(키), COMMENT, `enabled` | `TYPE`, `LOCATIONS`(+ partitioned prefix 관련) |
| DROP | 어떤 DB·테이블도 참조하지 않는 비기본 사용자 볼륨 | 기본 볼륨, `builtin_storage_volume`, 참조 중인 볼륨 |

- `enabled=false`면 새로 참조할 수 없다.
- endpoint를 빈 저장소로 잘못 ALTER → SHOW TABLES는 됨(메타는 FE), SELECT·적재는 **에러**(segment 파일 없음). 되돌리면 복구.

**함정**
- 키 교체를 DROP 후 재생성으로 → 참조 중이라 불가. ALTER로 키만 바꾼다.
- 버킷 이전을 LOCATIONS ALTER로 → 불가.
- MinIO quick start는 AIStor 무료 라이선스가 없으면 "뜨긴 뜨는데 모든 S3 요청 거부".

**실무 연결**
- native 테이블은 메타(FE)와 파일 경로가 묶여 있어 "경로만 옮기기"가 안 된다 — Iceberg 메타데이터가 파일 경로를 담고 있는 것과 비슷한 제약.

**내가 헷갈렸던 점**
- DROP 실패 이유로 "CN이 꺼져 있음" 선택 ❌, 변형 "참조 중인 DB가 있어도 된다" ❌ → 기본 볼륨·참조 중이면 DROP 불가. 11-22·11-24 정답으로 해제.
- LOCATIONS ALTER 가능 여부는 미참여 회차 내용이라 처음엔 모름 → TYPE·LOCATIONS 불가.

## 5. Kubernetes: Operator + Helm

**한 줄 정의**: CRD `StarRocksCluster`(starRocksFeSpec / starRocksBeSpec / starRocksCnSpec)를 Operator가 관리하고, Helm 차트로 설치한다.

**비유**: Strimzi가 Kafka CRD를 관리하는 것과 같은 operator 패턴.

**동작 원리**
- Helm repo `starrocks https://starrocks.github.io/starrocks-kubernetes-operator`, 차트 kube-starrocks(operator+cluster), operator, starrocks, warehouse.
- CN 자동 증감: `starRocksCnSpec.autoScalingPolicy`(HPA: minReplicas/maxReplicas, CPU·메모리 사용률). 이때 `replicas` 지정은 제거.

**함정**
- 자동 증감을 FE spec이나 fe.conf에서 찾기.

**실무 연결**
- "오전 9~11시만 쿼리 5배" → CN HPA. MSK처럼 브로커 증설 후 파티션 재배치 같은 작업이 없다.

**내가 헷갈렸던 점**
- (없음)

## 6. MySQL 프로토콜 접속과 노드 등록

**한 줄 정의**: 아무 MySQL 클라이언트/JDBC로 FE:9030에 접속하고, `ALTER SYSTEM ADD ...`로 노드를 등록한다.

**비유**: 회원 명부에 새 직원 등록.

**동작 원리**
- `ALTER SYSTEM ADD BACKEND "ip:9050"` / `ADD COMPUTE NODE "ip:9050"` / `ADD FOLLOWER "ip:9010"`.
- 확인: `SHOW PROC '/frontends'`, `SHOW BACKENDS`, `SHOW COMPUTE NODES`.

**함정**
- CN 등록 포트는 heartbeat_service_port(9050), FE Follower는 edit_log_port(9010).

**실무 연결**
- dbt-starrocks로 모델링 파이프라인 연결 가능.

**내가 헷갈렸던 점**
- (없음)

## 7. Stream Load 리다이렉트와 --location-trusted

**한 줄 정의**: FE:8030에 보낸 요청을 FE가 HTTP 307로 BE/CN:8040에 넘기고, 클라이언트가 그 노드에 데이터를 직접 보낸다.

**비유**: 안내 데스크가 "3층 창구로 가세요"라고 알려주면 내가 직접 서류를 들고 간다.

**동작 원리**
- FE는 메타·계획 담당이라 데이터를 거치지 않는다(병목·FE 부하 방지).
- curl은 리다이렉트된 **다른 호스트**에 인증 정보를 보내지 않으므로 `--location-trusted`로 유지(이 이유는 curl 동작이며 StarRocks 문서엔 설명 없음).
- compose 안 CN 이름(`starrocks-cn`)을 호스트가 못 풀면 `Could not resolve host` → `/etc/hosts`에 `127.0.0.1 starrocks-cn`.

**함정**
- `--location-trusted`를 빼면 FE가 중계하는 게 아니라 BE/CN에서 **인증 실패**.
- TLS와 무관.

**실무 연결**
- Kafka bootstrap → 리더 브로커 직접 연결과 같은 구조. 자세한 적재는 [S7 적재 개요](s07-loading.md).

**내가 헷갈렸던 점**
- `--location-trusted` 이유로 TLS 선택 ❌.
- 경로를 "BE로 간다"만 답하고 307·클라이언트 직접 전송·CN 누락 🔺(3회 반복) → 11-24·11-25 정답 후 watch로 이동.

## 8. (Q&A) BE 파드 교체 시 현상

**한 줄 정의**: PVC가 유지되면 같은 BE로 복귀해 빠진 버전을 따라잡고, PVC를 잃으면 FE가 다른 replica에서 clone한다.

**비유**: 같은 책상으로 돌아오면 밀린 메일만 읽으면 되고, 책상이 바뀌면 동료 사본을 복사해 와야 한다.

**동작 원리**
- PVC 유실 시 clone으로 I/O 부하, `replication_num=1`이면 유실. 진행 중 적재는 실패·재시도. CN은 이런 문제가 없다.
- ARM→AMD64 교체: Operator 롤링 + tablet clone 비활성 절차, 대안 새 클러스터 + BACKUP/RESTORE. 같은 디스크를 다른 아키텍처에서 읽는 것은 문서 근거 없음 → 스테이징 리허설.

**함정**
- 운영 상세는 S26에서 재확인(문서 재확인 필요).

**실무 연결**
- shared-nothing 운영 부담의 실체. shared-data를 고르는 이유가 된다.

**내가 헷갈렸던 점**
- (없음)

## 관련 노트

- [S1 개요와 아키텍처](s01-architecture.md)
- [S7 적재 개요](s07-loading.md)
- [S8 Routine Load](s08-routine-load.md)

## 출처

- Shared-nothing quick start: https://docs.starrocks.io/docs/quick_start/shared-nothing.md
- Shared-data quick start: https://docs.starrocks.io/docs/quick_start/shared-data.md
- Shared-data 수동 배포: https://docs.starrocks.io/docs/deployment/deploy_shared_data_manually.md
- 수동 배포: https://docs.starrocks.io/docs/deployment/deploy_manually.md
- Helm quick start: https://docs.starrocks.io/docs/quick_start/helm.md
- Operator: https://docs.starrocks.io/docs/deployment/sr_operator.md
- Release 4.1: https://docs.starrocks.io/docs/release_notes/release-4.1.md
- CREATE STORAGE VOLUME: https://docs.starrocks.io/docs/sql-reference/sql-statements/cluster-management/storage_volume/CREATE_STORAGE_VOLUME.md
- ALTER STORAGE VOLUME: https://docs.starrocks.io/docs/sql-reference/sql-statements/cluster-management/storage_volume/ALTER_STORAGE_VOLUME.md
- DROP STORAGE VOLUME: https://docs.starrocks.io/docs/sql-reference/sql-statements/cluster-management/storage_volume/DROP_STORAGE_VOLUME.md
- Stream Load: https://docs.starrocks.io/docs/loading/StreamLoad.md
