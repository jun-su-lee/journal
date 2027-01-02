# 4장 · 컴팩션 (binpack · sort)

> 학습: I7 (2027-01-03 완료) · 자료: [I7 학습자료](../lessons/I07-compaction-binpack-sort.md)

## 그림으로 보기

```mermaid
flowchart LR
  P["① 후보 고르기<br/>크기·삭제 기준"] --> G["② 파티션별 파일 그룹"] --> R["③ 그룹별 다시 쓰기<br/>(삭제 적용)"] --> C["④ 커밋<br/>operation = replace"]
```

## 개념

### `rewrite_data_files`
- **정의**: 고른 데이터 파일의 같은 행을 더 적고 알맞은 크기의 파일로 다시 쓰고, "옛 파일 삭제 + 새 파일 추가"를 한 커밋으로 바꾸는 Spark 프로시저.
- 조회 결과는 그대로라서 스냅샷 `operation`은 `replace`다.
- 옛 파일은 이전 스냅샷이 참조해 남는다. 그래서 컴팩션 직후 용량은 늘 수 있고, `expire_snapshots` 때 지워진다.

### 후보가 되는 파일 (목표 512MB)
| 크기 | 기준 | 결과 |
|---|---|---|
| 384MB 미만 | 목표의 75% | 후보 → **합치기** |
| 384 ~ 922MB | 사이 | 그대로 둠(삭제가 많이 붙었으면 후보) |
| 922MB 초과 | 목표의 180% | 후보 → **쪼개기** |

### binpack과 sort
| | binpack (기본) | sort |
|---|---|---|
| 하는 일 | 크기만 맞춤 | 크기를 맞추고 행도 정렬 |
| 셔플 | 없음 | 있음 |
| 효과 | 파일 수가 줄어듦 | 파일별 min/max까지 좁아져 가지치기가 잘 됨 |

### 동시에 들어온 삭제와 충돌
`use-starting-sequence-number`(기본 `true`)는 새 파일에 컴팩션을 **시작한 시점**의 sequence number를 붙인다.

| 컴팩션 도중 들어온 변경 | 결과 | 이유 |
|---|---|---|
| append | 통과 | 원본 파일을 건드리지 않음 |
| equality delete | 통과 | 값으로 찾으므로 새 파일에도 적용됨 |
| 원본 파일에 붙은 position delete·DV | 충돌로 실패 | 파일과 줄 위치로 가리키는데 그 파일이 바뀜 |
| 원본 파일을 교체한 copy-on-write | 충돌로 실패 | 합치려던 파일이 이미 빠짐 |

### 운영 옵션
| 옵션 | 기본값 | 의미 |
|---|---|---|
| `partial-progress.enabled` | false | 켜면 파일 그룹 몇 개씩 나눠 커밋. 실패해도 앞부분은 남음 |
| `partial-progress.max-commits` | 10 | 나눠 커밋할 최대 횟수 |
| `max-concurrent-file-group-rewrites` | 5 | 동시에 다시 쓰는 그룹 수 |

- Spark 없이 Flink 잡 안에서 정비하려면 `TableMaintenance` API를 쓴다.

## 내가 헷갈렸던 점
- 1.2GB 파일을 binpack이 그대로 둔다고 답했다(2027-01-03). → binpack은 **합치기와 쪼개기**를 둘 다 한다. 목표의 180%(약 922MB)를 넘으면 쪼개기 후보다.
- "컴팩션과 삭제는 충돌이 없나?"라고 물었다. → 삭제 방식에 따라 다르다(위 표). 값으로 지우면 통과, 위치로 지우면 충돌.

## 관련 노트·출처
- [3장 쓰기 생애주기·커밋](ch03-writing-commit.md) · [2장 데이터·메타데이터 레이어](ch02-architecture.md)
- 책 4장 Compaction
- <https://iceberg.apache.org/docs/latest/spark-procedures/> · <https://iceberg.apache.org/docs/latest/maintenance/> · <https://iceberg.apache.org/docs/latest/flink-maintenance/>
