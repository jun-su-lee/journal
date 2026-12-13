# 2026-12-13 저녁 · 복습 (SP1)

## 복습 대상
- 미완료 학습자료: 없음 (pending_lesson = null)
- 밀린 복습: 없음
- 오늘 예정: SP1-distributed-execution (학습 2026-12-13, +0일 단계, reviews_done 0회)
- weak_points / watch: 없음 (아침 질문 중 "셔플 기준으로 스테이지가 나뉘는 이유" 이해가 🔺였으므로 1문항 포함)

학습자료: https://jun-su-lee.github.io/journal/spark/lessons/SP01-distributed-execution/

## 문제 (8, 전부 복습 SP1 · 복습 0회 → 객관식 핵심 확인, 아침 문항과 겹치지 않게)

| # | 절 | 문제 | 보기 | 정답 |
|---|---|---|---|---|
| Q1 | 3 통합 스택 | 4개 컴포넌트 중 Catalyst 최적화 밖, RDD 기반인 것 | A) Structured Streaming B) GraphX C) MLlib(spark.ml) | B |
| Q2 | 4 역할 | 실행 중 클러스터 매니저가 죽으면 | A) 익스큐터 즉시 종료·앱 실패 B) 드라이버가 대신 자원 배분 C) 이미 뜬 익스큐터는 계속 일하지만 새 자원은 못 받음 | C |
| Q3 | 4 함정 | 두 Spark 애플리케이션이 데이터를 공유하는 방법 | A) 외부 저장소(예: Iceberg 테이블)에 써서 공유 B) 같은 클러스터면 캐시 자동 공유 C) newSession()으로 상대 앱 캐시 접근 | A |
| Q4 | 5 배포 모드 | client 모드에서 builder.config("spark.driver.memory","8g")가 안 먹는 이유 | A) 익스큐터 설정이라 B) 드라이버 JVM이 이미 떠서 힙을 못 바꿈 C) cluster 모드 전용 설정 | B |
| Q5 | 1·6 스테이지 경계 | 셔플에서 스테이지가 나뉘는 이유 | A) 셔플 뒤 파티션 하나가 앞 단계 여러 파티션의 데이터에 의존 → 앞 스테이지가 모두 끝나야 시작 B) 셔플은 드라이버에서 실행돼서 C) 스테이지당 태스크 수 상한 때문 | A |
| Q6 | 6 파티션 수 | 1GB Parquet 읽기 → groupBy → write (AQE 병합 없다고 가정) 셔플 뒤 스테이지 태스크 수 | A) 8 B) 익스큐터 코어 총합 C) 200 | C |
| Q7 | 6 함정 | Spark 파티션 vs Iceberg 테이블 파티션(dt=…) | A) 같은 개념 B) Spark 파티션은 처리용 논리 조각, 테이블 파티션은 저장 레이아웃 C) 테이블 파티션 1개 = 항상 Spark 파티션 1개 | B |
| Q8 | 4 Spark UI | Executors 탭 driver 행 Cores가 0인 이유 | A) 드라이버가 죽은 상태 B) spark.driver.cores 누락 C) 드라이버는 태스크를 실행하지 않아 슬롯이 없음 | C |

## 해설 메모
- Q1: GraphX만 RDD 기반. Streaming은 같은 SQL 엔진이 마이크로배치마다 증분 실행, spark.ml은 DataFrame 기반.
- Q2: 클러스터 매니저는 자원 배분만 한다. 데이터 처리는 익스큐터, 스케줄링은 드라이버.
- Q3: 익스큐터는 애플리케이션 전용. newSession()은 같은 앱 안에서 SparkContext를 공유할 뿐.
- Q4: client 모드에서는 코드 실행 시점에 드라이버 JVM이 이미 떠 있다 → spark-submit --driver-memory 또는 spark-defaults.conf.
- Q5: 좁은 의존(파티션 1:1)은 한 태스크 안에서 파이프라인, 넓은 의존(셔플)은 모든 맵 쪽 출력이 있어야 다음 파티션을 만들 수 있다.
- Q6: 읽기 스테이지는 maxPartitionBytes(128MB) 기준 ≈8, 셔플 뒤는 spark.sql.shuffle.partitions 기본 200.
- Q7: 이름만 같다. 테이블 파티션 하나가 여러 Spark 파티션으로 읽히거나 여럿이 묶일 수 있다.
- Q8: 클러스터 모드에서 드라이버는 계획·스케줄링만. local 모드에서는 driver 행이 익스큐터 역할도 한다.

## 출처
- 『러닝 스파크』 2판 1장
- https://spark.apache.org/docs/latest/cluster-overview.html
- https://spark.apache.org/docs/latest/configuration.html
- https://spark.apache.org/docs/latest/sql-performance-tuning.html

## 결과
- 진행: 사용자 "ㄱㄱ" → 팝업 2회(4+4) + 변형 1문항. 질문 없음.
- 문항별(전부 복습 SP1·객관식·복습 0회 기준): Q1 ✅ / Q2 ✅ / Q3 ✅ / Q4 ✅ / Q5 ✅(아침 🔺였던 스테이지 경계 개념 정답) / Q6 ❌(A 선택 — 읽기 스테이지 파티션 수와 셔플 뒤 파티션 수 혼동) / Q7 ✅ / Q8 ✅
- 변형: Q6-변형(4GB 읽기→셔플 조인, 읽기 ≈32 / 셔플 뒤 200) ✅ (점수 미반영)
- 점수: 7/8. 오답: Q6. 못 푼 문항 없음.
- 기록: SP1 reviews_done += 2026-12-13, weak_points += 셔플 뒤 파티션 수(spark.sql.shuffle.partitions).
