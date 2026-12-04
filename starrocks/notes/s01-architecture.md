---
title: StarRocks 개요와 아키텍처 개념 노트
unit: S1
learned: 2026-11-21
updated: 2026-12-05
---

# S1 개요와 아키텍처

## 개요

StarRocks는 MPP 분석 DB다. FE(Frontend)가 접속·SQL 파싱·계획·메타데이터를 맡고, 실제 데이터 저장·실행은 BE(Backend, shared-nothing) 또는 CN(Compute Node, shared-data)이 한다. 핵심 질문은 "메타데이터는 누가 쓰나(Leader)", "FE를 늘릴 때 무엇을 늘리나(Observer)", "데이터 원본은 어디 있나(로컬 vs 오브젝트 스토리지)", "CN이 재시작되면 무슨 일이 생기나(캐시)", "계획이 갑자기 나빠지면 무엇을 보나(통계)"다. 문서 기준은 Latest-4.1.

## 그림으로 보기

```mermaid
flowchart TB
  C["MySQL 클라이언트 / BI"] -- "MySQL 프로토콜 :9030" --> FE
  subgraph FE["FE 그룹"]
    L["Leader<br/>메타 쓰기 유일"]
    F["Follower<br/>읽기 + 투표"]
    O["Observer<br/>읽기만, 투표 없음"]
  end
  L -- "메타 동기화 BDB JE" --> F
  L -- "메타 동기화" --> O
  FE -- "계획·스케줄" --> BE["BE: 로컬 저장 + 실행<br/>shared-nothing"]
  FE -- "계획·스케줄" --> CN["CN: 실행만, stateless<br/>shared-data"]
  CN -- "원본 읽기" --> S3["오브젝트 스토리지<br/>S3 / MinIO"]
  CN --- CACHE["로컬 캐시<br/>메모리 → 디스크"]
```

## 1. FE와 BE

**한 줄 정의**: FE = 접속·파싱·계획·스케줄링·메타데이터, BE = 로컬 저장 + SQL 실행.

**비유**: FE는 관제탑(어디로 갈지 정함), BE는 활주로와 비행기(실제로 나르고 저장).

**동작 원리**
- 각 FE는 메모리에 메타데이터 전체 사본을 갖고 BDB JE로 동기화한다.
- 쿼리는 FE가 계획을 세워 BE(또는 CN)에 나눠 실행시킨다(MPP).
- 적재(Stream Load)도 FE는 라우팅만, 데이터는 클라이언트 → BE/CN으로 직접 간다([S2](s02-deployment.md) 7절).

**함정**
- "FE가 데이터를 받아 저장한다" → 틀림. FE는 메타·계획만.

**실무 연결**
- Kafka의 bootstrap 서버가 메타데이터만 주고 클라이언트가 리더 브로커에 직접 붙는 구조와 비슷하다.
- Snowflake로 치면 FE ≈ Cloud Services 계층, BE/CN ≈ 가상 웨어하우스(단 shared-nothing BE는 저장까지 겸함).

**내가 헷갈렸던 점**
- (없음)

## 2. FE 역할: Leader / Follower / Observer

**한 줄 정의**: Leader만 메타데이터를 쓰고, Follower는 투표하며, Observer는 투표 없이 읽기 처리량만 늘린다.

**비유**: Leader = 의장, Follower = 투표권 있는 위원, Observer = 방청석에서 질문만 받는 직원.

**동작 원리**
- 메타데이터 변경(CREATE TABLE 등)은 어느 FE로 접속하든 Leader로 전달 → Follower **과반** 동기화 후 성공(Observer는 쿼럼에 안 들어감).
- 세 역할 모두 쿼리를 접수한다. 차이는 **투표권(리더 선출·쓰기 쿼럼)** 뿐.
- Observer 추가 = 쓰기 지연에 영향 없이 접속·계획 처리량(쿼리 동시성) 확장.

| 역할 | 메타 쓰기 | 리더 선출 투표 | 쿼리 접수 | 늘리면 |
|---|---|---|---|---|
| Leader | O (유일) | - | O | - |
| Follower | X (Leader로 전달) | O | O | 쿼럼 커짐 → 쓰기 동기화 대상 증가 |
| Observer | X | X | O | 읽기 동시성만 증가 |

**함정**
- "Follower를 늘려 읽기를 확장" → 쓰기 쿼럼이 커진다. 읽기 확장은 Observer.
- "Observer는 리더 장애 시 승격" → 틀림. 투표·선출에 참여하지 않는다.

**실무 연결**
- 대시보드(Metabase 등) 동시 접속이 늘어 FE가 계획에 허덕이면 Observer 추가.

**내가 헷갈렸던 점**
- 처음 설명에서 Observer를 Kafka Follower와 잘못 비교했다가 정정. Kafka 팔로워는 복제본(ISR)이고, StarRocks Observer는 투표 없는 메타 읽기 사본이다.
- "Follower도 읽기 받나?" → 모든 FE가 쿼리를 받는다. 차이는 투표권뿐.
- "쓰기 때 Follower 전체를 기다리나?" → 과반 쿼럼만, Observer는 제외.

## 3. Shared-nothing(BE) vs Shared-data(CN)

**한 줄 정의**: shared-nothing은 BE 로컬 디스크가 원본(다중 복제), shared-data는 오브젝트 스토리지가 원본이고 CN은 계산만 한다.

**비유**: shared-nothing = 각자 집에 금고, shared-data = 공용 창고 + 각자 책상 위 사본(캐시).

**동작 원리**

| 항목 | Shared-nothing (BE) | Shared-data (CN) |
|---|---|---|
| 원본 위치 | BE 로컬 디스크, 다중 복제 | 오브젝트 스토리지(S3/MinIO 등) |
| 노드 성격 | 저장 + 실행 | 실행만, stateless |
| 장점 | 최저 지연 | 초 단위 증감, 리밸런싱 없음, 저비용 |
| 노드 1대 제거 | tablet 복제본 재배치 필요 | 데이터 복사 없이 가능, 다른 CN이 원격에서 읽음 |
| 설정 | 기본(`run_mode` 미지정) | fe.conf `run_mode = shared_data`([S2](s02-deployment.md)) |

- 기능 차이 예: Backup & Restore는 shared-nothing만, Query Cache는 v2.5+ / shared-data는 v3.4+.
- native 테이블은 S3에 있어도 StarRocks 자체 segment 포맷 + FE/tablet 메타데이터라 다른 엔진은 못 읽는다.

**함정**
- "CN이 원본을 로컬에 영구 저장" → 틀림. 로컬은 캐시일 뿐.
- "CN 1대를 내리려면 데이터 복사(리밸런싱)가 끝나야" → 틀림(그건 shared-nothing BE 이야기).

**실무 연결**
- Snowflake standard 테이블과 같은 위치: 저장은 오브젝트 스토리지지만 포맷·메타는 엔진 전용. Iceberg(열린 포맷 + 카탈로그)와 대비된다.
- 탄력성 + 저비용이 목표면 shared-data + CN.

**내가 헷갈렸던 점**
- (없음) — CN 약자(Compute Node)만 질문.

## 4. Shared-data 캐시 계층

**한 줄 정의**: 메모리 → 로컬 디스크 → 원격(오브젝트 스토리지) 순으로 읽고, cold 데이터는 접근 시 캐시에 채운다.

**비유**: 책상 → 서랍 → 창고. 창고에서 꺼내온 책은 서랍에 둔다.

**동작 원리**
- 캐시 설정은 테이블 생성 시 테이블 단위(`datacache.enable` 등, [S2](s02-deployment.md)).
- 한 달 전 cold 파티션 첫 조회 → S3에서 읽고 로컬 캐시에 채움.
- CN 전부 재시작 → 데이터 무손실, 대신 캐시가 비어 첫 쿼리가 느림.

**함정**
- "CN 재시작 = 데이터 복구 중이라 느림" → 틀림. 복구가 아니라 cold cache.

**실무 연결**
- K8s에서 CN 파드가 재스케줄되면 첫 쿼리 지연이 튈 수 있다 → 대시보드 SLA 볼 때 고려.

**내가 헷갈렸던 점**
- (없음) — 주관식·객관식 모두 정답. 보충만: 로컬 디스크는 캐시일 뿐.

## 5. 벡터화 엔진 + CBO

**한 줄 정의**: 컬럼 배치를 SIMD로 처리하는 실행 엔진과, 통계 기반으로 조인 순서 등을 고르는 비용 기반 옵티마이저.

**비유**: CBO는 내비게이션 — 지도(통계)가 낡으면 엉뚱한 길을 안내한다.

**동작 원리**
- CBO는 테이블·컬럼 통계로 계획을 고른다. 대량 적재 후 통계가 낡으면 조인 순서가 갑자기 나빠질 수 있다.
- 통계 수집·Query Profile은 S14에서 다룬다.

**함정**
- 조인 순서가 갑자기 나빠짐 → "벡터화 꺼짐/Observer 부족/캐시 꺼짐"이 아니라 **통계 노후**가 1순위 의심.

**실무 연결**
- Snowflake는 통계를 자동 관리하지만 StarRocks는 통계 상태를 직접 확인해야 하는 경우가 있다(S14).

**내가 헷갈렸던 점**
- (없음)

## 관련 노트

- [S2 배포](s02-deployment.md)
- [S3 테이블 타입](s03-table-types.md)
- [S4 파티셔닝·버킷팅·정렬 키](s04-partition-bucket-sortkey.md)
- [S7 적재 개요](s07-loading.md)

## 출처

- Architecture: https://docs.starrocks.io/docs/introduction/Architecture.md
- Shared-data 수동 배포: https://docs.starrocks.io/docs/deployment/deploy_shared_data_manually.md
- Shared-data quick start: https://docs.starrocks.io/docs/quick_start/shared-data.md
