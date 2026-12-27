# 3장 · 쓰기 생애주기와 커밋

> 학습: I5 (2026-12-26 완료) · 자료: [I5 학습자료](../lessons/I05-write-lifecycle-commit.md)

## 그림으로 보기

```mermaid
flowchart LR
  D["① 데이터 파일<br/>(Parquet)"] --> M["② manifest<br/>(Avro)"] --> L["③ manifest list<br/>(Avro)"] --> J["④ 새 metadata.json"] --> C{"⑤ 카탈로그 CAS<br/>포인터가 아직 base면 교체"}
  C -- 성공 --> OK["모두가 새 스냅샷을 봄"]
  C -- 실패 --> R["refresh → 새 base에서 validate<br/>→ manifest list·metadata.json만 다시 씀"] --> C
```

## 개념

### 쓰는 순서와 원자성
- **정의**: 파일은 아래(데이터)부터 위(metadata.json)로 쓰고, 마지막에 카탈로그 포인터 하나만 CAS로 바꾼다.
- **비유**: 새 장부를 다 써 두고, 책상 위 "현재 장부" 표지만 한 번에 바꿔 끼운다.
- ⑤ 전까지는 아무도 새 파일을 못 본다. 잡이 중간에 죽으면 고아 파일만 남는다(`remove_orphan_files`로 청소).

### CREATE TABLE · INSERT · MERGE
| 작업 | 결과 |
|---|---|
| `CREATE TABLE`(CTAS 아님) | metadata.json 1개. `snapshots` 비어 있고 current-snapshot-id = -1 |
| INSERT | 새 데이터 파일 + 새 manifest(ADDED). 기존 manifest는 새 manifest list가 **재사용** |
| CoW MERGE/UPDATE/DELETE | 원본 파일 DELETED + 새 파일 ADDED, `operation=overwrite` |
| MoR MERGE/UPDATE/DELETE | 삭제 파일(+새 데이터 파일) ADDED, `operation=overwrite`(삭제만이면 `delete`) |
| 컴팩션 | 논리 데이터는 그대로, `operation=replace` |

### 낙관적 동시성과 재시도
- 락 없음. CAS가 실패하면 `refresh()`로 새 base를 읽고, `validate()`로 "내 가정이 아직 맞나"를 검사한 뒤 다시 얹는다.
- 재시도 때 데이터 파일과 이미 쓴 manifest는 **재사용**하고, manifest list와 metadata.json만 새로 쓴다.
- 검증 실패 예: 컴팩션(RewriteFiles)의 원본 파일이 그사이 지워졌다 → `ValidationException`으로 커밋 실패.

| 속성 | 기본값 | 의미 |
|---|---|---|
| `commit.retry.num-retries` | 4 | CAS 실패 시 재시도 횟수 |
| `commit.retry.min-wait-ms` / `max-wait-ms` | 100 / 60000 | 지수 백오프 범위 |
| `commit.retry.total-timeout-ms` | 1800000 | 재시도 전체 제한 |
| `commit.status-check.num-retries` | 3 | 결과를 모를 때 상태 확인 횟수 |

- **함정**: CAS 응답 전에 연결이 끊기면 결과를 모르는 상태다. 이때 파일을 지우면 실제로는 성공한 커밋이 깨진다. 그래서 상태를 확인하고, 끝내 모르면 파일을 지우지 않고 `CommitStateUnknownException`을 던진다.
- **실무 연결**: Kafka Connect Iceberg Sink는 Coordinator 하나가 커밋해서 작성자끼리 덜 충돌한다. 하지만 같은 테이블에 Spark 컴팩션을 돌리면 그 둘이 서로 충돌할 수 있다. 컴팩션 실패 로그에 ValidationException이 보이면 이 경우다.

### sequence number
- 재시도 때 새 base 기준으로 sequence number를 다시 받기 때문에, 커밋 순서와 삭제 적용 순서가 어긋나지 않는다.

## 내가 헷갈렸던 점
- (I5 자료 문제는 8/8로 오답 없음)
- (12-28 복습) `commit.retry.num-retries` 기본값 4를 10으로 착각, 변형에서 총 시도 횟수를 4로 답함. **num-retries는 재시도 횟수** → 첫 시도 포함 최대 5번(`Tasks.retry(n)`이 `maxAttempts = n + 1`).

## 관련 노트·출처
- [2장 데이터·메타데이터 레이어](ch02-architecture.md)
- 책 3장 Lifecycle of Write and Read Queries
- <https://iceberg.apache.org/spec/#optimistic-concurrency> · <https://iceberg.apache.org/docs/latest/reliability/> · <https://iceberg.apache.org/docs/latest/configuration/>
