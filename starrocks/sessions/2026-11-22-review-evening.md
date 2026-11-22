---
unit: review (S1·S2 +1일, S3 +0일)
slot: evening (예약 19:47 KST)
topics: [S1-architecture, S2-deployment, S3-table-types]
review_of: [S1-architecture, S2-deployment, S3-table-types]
weak_points: [run_mode, DROP STORAGE VOLUME, Stream Load 리다이렉트, Aggregate 전 버전 집계, PK index 자원, Aggregate DELETE 키 컬럼만]
watch: [Observer vs Follower, PK ⊂ 파티션·버킷 규칙]
---

# 저녁 복습 — S1·S2(+1일) + S3(+0일) + 약점

문서는 11-21~22 회차에서 읽은 노트 기준(새 개념 없음).

## 기억나요? (핵심 3줄)
1. 아키텍처: FE(접속·계획·메타, Leader만 메타 쓰기 / Follower 투표 / Observer 투표 없이 읽기 확장), BE = 저장+실행, CN = 실행만(원본은 오브젝트 스토리지, 로컬은 캐시).
2. 배포: shared-data는 fe.conf 설정 + 기본 Storage Volume. Storage Volume은 키·COMMENT·enabled만 ALTER, 기본/참조 중/builtin은 DROP 불가. Stream Load는 FE가 307로 쓰기 노드에 넘김.
3. 테이블 타입: Duplicate(그대로) / Aggregate(쿼리 때 남은 전 버전에 집계 함수) / Unique(읽을 때 최신 버전 선택, merge-on-read) / PK(쓸 때 index로 대체, delete+insert — 읽기 빠름, 쓰기·index 자원 비용).

## 문제 (10문항, 주관식 4)
- Q1 (주관식·weak) FE를 shared-data 모드로 띄우는 fe.conf 설정(키=값)과 그 기본값.
  - 정답: `run_mode = shared_data`, 기본 `shared_nothing`.
- Q2 (객관식·watch) 대시보드 동시 접속이 늘어 FE가 쿼리 계획에 허덕임, 메타 쓰기 지연은 늘리고 싶지 않다. A Follower 추가 B Observer 추가 C BE 추가 D Leader 하나 더 → **B**. Follower는 과반 쿼럼에 들어가 쓰기 동기화 대상이 늘어남, Observer는 투표 없이 읽기만.
- Q3 (객관식·weak) DROP STORAGE VOLUME이 성공하는 것: A 기본 볼륨 B 테이블이 쓰는 볼륨 C 아무 DB·테이블도 참조하지 않는 비기본 사용자 볼륨 D builtin_storage_volume → **C**.
- Q4 (주관식·weak) Stream Load를 FE:8030에 보냈을 때 데이터가 실제로 가는 경로와, curl `--location-trusted`가 필요한 이유.
  - 모범: FE는 데이터를 받지 않고 HTTP 307로 쓰기 노드(BE/CN :8040)로 리다이렉트 → 클라이언트가 그 노드에 직접 전송. curl은 기본적으로 리다이렉트된 다른 호스트에 인증 정보를 보내지 않으므로 `--location-trusted`로 인증을 유지. 핵심 요소: 307 리다이렉트 / 데이터는 클라이언트→BE·CN 직접 / 인증 유지.
- Q5 (객관식·weak) Aggregate: v1 MAX, c SUM, s REPLACE_IF_NOT_NULL. 배치1 (k=1, v=5, c=1, s='A'), 배치2 (k=1, v=3, c=2, s=NULL), compaction 전 조회? A (1,3,2,NULL) B (1,5,3,'A') C (1,8,3,'A') D 2행 → **B**.
- Q6 (주관식·weak) PK 테이블이 쿼리가 빠른 대가로 치르는 비용 두 가지와, 운영 시 볼 설정 키워드 하나.
  - 모범: ① 쓰기(커밋)마다 PK index 조회·갱신 + DelVector 기록 → 쓰기 지연 ② index의 메모리/디스크 사용(키 수·키 길이에 비례). 설정: `enable_persistent_index`(기본 true, index를 디스크에), shared-data는 `persistent_index_type = CLOUD_NATIVE`(v3.3.2+). 핵심 요소: 쓰기 비용 + index 자원 + 키워드.
- Q7 (객관식·weak) `AGGREGATE KEY(dt, user_id)`, clicks SUM. 성공하는 DELETE: A `WHERE dt = '2026-11-01'` B `WHERE clicks > 100` C 둘 다 → **A**. 값 컬럼은 버전 합산 전이라 조건이 모호.
- Q8 (객관식·watch) `PRIMARY KEY(order_id)`, `PARTITION BY date_trunc('day', dt)`, `DISTRIBUTED BY HASH(order_id)` → A 정상 B 생성 실패(파티션 컬럼 dt가 PK에 없음) C dt 자동 추가 → **B**.
- Q9 (주관식·설계) Debezium CDC(MySQL orders, upsert·delete 잦음)를 StarRocks에 넣고 대시보드가 실시간 조회. 테이블 타입과 이유 두 가지.
  - 모범: Primary Key. ① 쓸 때 대체(delete+insert)라 읽기 시 병합 없음 → 필터 pushdown·인덱스 활용, 쿼리 빠름 ② upsert/delete(`__op`)·partial update 등 CDC 기능 지원(S10). 대가는 Q6. 핵심 요소: PK + 읽기 성능 + CDC delete 지원.
- Q10 (객관식·S1/S2) shared-data에서 CN 3대 중 1대를 내림 → A 데이터 복사(리밸런싱) 끝나야 가능 B 그 CN의 데이터 유실 C 데이터 복사 없이 가능, 그 tablet은 다른 CN이 오브젝트 스토리지에서 읽음(캐시는 다시 채움) → **C**.

## 출처
- https://docs.starrocks.io/docs/introduction/Architecture.md
- https://docs.starrocks.io/docs/deployment/deploy_shared_data_manually.md
- https://docs.starrocks.io/docs/sql-reference/sql-statements/cluster-management/storage_volume/DROP_STORAGE_VOLUME.md
- https://docs.starrocks.io/docs/loading/StreamLoad.md
- https://docs.starrocks.io/docs/table_design/table_types/aggregate_table/
- https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/

## 결과
- 점수: **8.5/10** (graded=true, 부분 정답 0.5점)
- Q1 (주관식·weak) run_mode → `run_mode=shared_data` 🔺 — 키 정확(힌트 없이 첫 정답), 기본값 shared_nothing 누락
- Q2 (객관식·watch) Observer 추가 ✅ — watch 2회 연속 정답 → 해제
- Q3 (객관식·weak) DROP 가능 = 미참조 비기본 볼륨 ✅ (1회 회복)
- Q4 (주관식·weak) Stream Load 경로 🔺 — ② 인증 유지 정확 / ① "BE로 간다"만, FE 307 리다이렉트·클라이언트 직접 전송·shared-data면 CN 누락
- Q5 (객관식·weak) Aggregate 전 버전 집계 (1,5,3,'A') ✅ — 점심 Q1에 이어 연속 2회 → 약점 해제
- Q6 (주관식·weak) PK 대가 🔺 — 쓰기 시 index 비용 + 메모리 자원 정확(index 자원 첫 언급), 설정 이름(enable_persistent_index / CLOUD_NATIVE) 누락
- Q7 (객관식·weak) Aggregate DELETE 키 컬럼만 ✅ — 점심 변형에 이어 연속 2회 → 약점 해제
- Q8 (객관식·watch) 파티션 컬럼 PK 미포함 → 생성 실패 ✅ — 3회 연속 → watch 해제
- Q9 (주관식) CDC → PK, 최신 값 유지 + 읽기 비용 ✅ (보충: delete `__op`·partial update, "쓸 때 고른다")
- Q10 (객관식) CN 1대 내림 = 복사 없이 가능 ✅
- 재설명 요청: 없음 / 받은 질문: 없음 / 못 끝낸 개념: 없음
- 남은 약점: run_mode 기본값, Stream Load 307 경로, PK index 설정 키워드, DROP STORAGE VOLUME(1회 회복)
- 회차 후 질문: "Stream Load?" → 흐름 4단계(FE 307 → 클라이언트가 BE/CN 직접 전송 → 코디네이터 커밋), FE가 안 받는 이유(Kafka bootstrap 비유), Routine Load와 구분 재설명 → 이해함. 로드맵 요청 → S1~S30 진도표 안내
- 질문: "BE 파드를 교체하면 생기는 현상?" → PVC 유지 시 같은 BE로 복귀+빠진 버전 따라잡기 / PVC 유실 시 FE가 다른 replica에서 clone(I/O 부하, replication_num=1이면 유실) / 진행 중 적재 실패·재시도 / CN과 대비. (S24 운영에서 다시 다룸)
- 질문: ARM→AMD64 노드 교체(shared-nothing BE, Operator) → Operator 롤링(nodeSelector 변경, PVC 재부착) + 업그레이드 문서의 tablet clone 비활성 절차, 대안 새 클러스터+BACKUP/RESTORE. 같은 디스크를 다른 아키텍처에서 읽는 것은 문서 근거 없음 → 스테이징 리허설 권고
