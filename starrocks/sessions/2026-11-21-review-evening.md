---
unit: review (S1, S2 +0일)
slot: evening (예약 19:47 KST)
topics: [S1-architecture, S2-deployment, S2-lunch-storage-volume]
review_of: [S1-architecture, S2-deployment]
weak_points: ["run_mode = shared_data"]
watch: ["FE Observer vs Follower"]
---

# 저녁 복습 — S1 아키텍처 + S2 배포 (+ 놓친 S2 점심 압축)

S2 점심 회차는 사용자가 들어오지 않아 graded=false. 오늘 저녁 시작에 그 핵심(Storage Volume 수명주기, Stream Load 리다이렉트)을 압축해 먼저 보여주고 문제에 포함한다.

## 기억나요? (핵심 3줄)
1. FE = 접속·파싱·계획·메타데이터(Leader만 메타 쓰기, Follower는 투표, Observer는 투표 없이 쿼리 동시성 확장). BE = 로컬 저장+실행(shared-nothing), CN = 저장 없이 실행만(shared-data, 데이터는 오브젝트 스토리지, 로컬은 캐시).
2. shared-data는 fe.conf `run_mode = shared_data`(기본 shared_nothing) + 기본 Storage Volume이 있어야 DB를 만들 수 있다.
3. 캐시 계층: 메모리 → 로컬 디스크 → 오브젝트 스토리지. CN 재시작 = 데이터 유실 없음, 대신 캐시가 비어 첫 쿼리가 느림.

## S2 점심 압축 (놓친 회차)
- Storage Volume ALTER: 키·COMMENT·enabled는 변경 가능 / TYPE·LOCATIONS는 변경 불가. endpoint를 다른 저장소로 바꾸면 메타(FE)는 남지만 파일이 없어 접근 불가.
- DROP 불가: 기본 볼륨, builtin_storage_volume, DB·테이블이 참조 중인 볼륨.
- Stream Load: FE:8030 → HTTP 307로 쓰기 노드(CN/BE:8040)로 리다이렉트 → `curl --location-trusted`(인증 유지). 호스트에서 CN 이름을 못 풀면 /etc/hosts 필요.

## 문제 (11문항, 주관식 4)
- Q1 (주관식·watch) Follower와 Observer의 차이를 한 문장으로. 언제 Observer를 늘리나?
  - 모범: 둘 다 메타데이터 읽기 사본을 갖고 쿼리를 받지만, Follower는 Leader 선출 투표·쓰기 과반 확인에 참여하고 Observer는 투표하지 않는다. 쓰기 지연(과반 동기화)에 영향 없이 쿼리 동시성(접속·계획 처리량)을 늘리고 싶을 때 Observer를 추가. 핵심 요소: 투표권 차이 / 쓰기 성능 영향 없음 / 읽기 동시성 확장.
- Q2 (객관식) 메타데이터 변경(CREATE TABLE 등)을 실제로 기록하는 FE는? A Leader B 아무 Follower C Observer D 접속한 FE → **A**. 어느 FE로 접속하든 메타 변경은 Leader로 전달되고, Follower 과반 동기화 후 성공.
- Q3 (주관식·개념) "CN이 stateless"라는 게 무슨 뜻인지 한 문장으로.
  - 모범: CN은 데이터의 원본(영구 사본)을 로컬에 갖지 않고 오브젝트 스토리지에서 읽어 계산만 하므로, 노드를 추가/삭제/재시작해도 데이터가 사라지지 않고 리밸런싱이 필요 없다(로컬 디스크는 캐시일 뿐). 핵심 요소: 원본은 오브젝트 스토리지 / 로컬은 캐시 / 증감·재시작이 자유로움.
- Q4 (주관식·키워드, weak) FE를 shared-data로 띄우는 fe.conf 키=값과 기본값.
  - 정답: `run_mode = shared_data`, 기본값 `shared_nothing`.
- Q5 (객관식) shared-data에서 한 달 전 cold 파티션 첫 조회. A 오류 B S3에서 읽고 로컬 캐시에 채움 C 다른 CN에서 복사 D BE로 리다이렉트 → **B**.
- Q6 (객관식) 대량 적재 후 조인 순서가 갑자기 나빠짐. 가장 의심할 것 A 벡터화 비활성 B 통계 노후(CBO) C Observer 부족 D 캐시 꺼짐 → **B**.
- Q7 (객관식·S2점심) MinIO access key 교체 A DROP 후 재생성 B ALTER STORAGE VOLUME으로 키 변경 C 테이블 재생성 D fe.conf 수정 → **B**.
- Q8 (객관식·S2점심) 버킷을 lake→lake2로 바꾸려 LOCATIONS ALTER 가능? A 가능 B 불가(TYPE·LOCATIONS는 변경 불가) C enabled=false면 가능 → **B**.
- Q9 (주관식·시나리오) 실수로 endpoint를 빈 MinIO로 ALTER했다. SHOW TABLES와 SELECT는 각각 어떻게 되나, 왜?
  - 모범: SHOW TABLES는 된다(스키마·tablet 메타는 FE에 그대로). SELECT/적재는 실패(segment 파일이 새 저장소에 없음). 원래 endpoint로 되돌리면 복구. 핵심 요소: 메타는 FE / 데이터는 오브젝트 스토리지 / 접근 불가.
- Q10 (객관식) Stream Load를 FE:8030에 보냈는데 curl `--location-trusted`가 필요한 이유 A FE가 데이터를 직접 쓰므로 B FE가 쓰기 노드로 307 리다이렉트하고, 리다이렉트 시 인증 정보를 유지하려고 C TLS 때문 → **B**.
- Q11 (객관식) `DROP STORAGE VOLUME s3_volume` 실패, 가장 가능성 높은 이유 A 기본 볼륨이거나 DB가 참조 중 B CN이 꺼져 있음 C 버킷이 비어 있음 → **A**.

## 출처
- https://docs.starrocks.io/docs/introduction/Architecture.md
- https://docs.starrocks.io/docs/quick_start/shared-data.md
- https://docs.starrocks.io/docs/deployment/deploy_shared_data_manually.md
- https://docs.starrocks.io/docs/sql-reference/sql-statements/cluster-management/storage_volume/ALTER_STORAGE_VOLUME.md
- https://docs.starrocks.io/docs/sql-reference/sql-statements/cluster-management/storage_volume/DROP_STORAGE_VOLUME.md

## 결과
- 점수: **7/9** (graded=true). Q4는 Claude가 진행 요약에 정답을 노출해 무효(점수 제외, run_mode 약점 카운트 안 함). Q8은 놓친 S2 점심 내용이라 '처음 배움'으로 점수 제외.
- Q1 (주관식) Follower vs Observer → 투표권/쿼럼, 쿼리 처리량 ✅ (보충: 쓰기 성능 영향 없음)
- Q2 (객관식) 메타 변경 기록 = Leader ✅
- Q3 (주관식) CN stateless → 원본은 리모트, 스케일 자유 ✅ (보충: 로컬 디스크는 캐시)
- Q4 (주관식) run_mode → 정답이지만 스포로 무효
- Q5 (객관식) cold 파티션 → S3 읽고 캐시 ✅
- Q6 (객관식) 통계 노후 ✅
- Q7 (객관식) 키 교체 = ALTER ✅
- Q8 (객관식) LOCATIONS ALTER → 모름 (제외) → 변형(TYPE 변경 불가) ✅
- Q9 (주관식) endpoint 오변경 → SHOW TABLES 됨, SELECT 안 됨, 메타는 FE ✅ (보충: 빈 결과가 아니라 에러, 되돌리면 복구)
- Q10 (객관식) --location-trusted → TLS ❌ → 변형(resolve host = 리다이렉트 대상 못 찾음) ✅
- Q11 (객관식) DROP 실패 이유 → CN 꺼짐 ❌ → 변형(참조 중 DB 있으면?) "된다" ❌
- 받은 질문: 과반만 기다리나 전체 Follower 기다리나(과반 쿼럼, Observer 제외) / Stream Load 데이터는 클라이언트→CN 직접인가(예, FE는 라우팅만) / tablet이 뭔가(파티션×버킷 조각, Kafka 파티션 비유; S4에서 본격)
- 사용자 피드백: 진행 요약에 미풀이 문제 정답 노출 = 스포. "스토리지 배운 적 있나?" → S2 점심 미참여로 ALTER/DROP 규칙은 미학습이었음.
- 약점: DROP STORAGE VOLUME 조건(기본 볼륨/참조 중), Stream Load 리다이렉트·--location-trusted
- 못 끝낸 개념: 없음
