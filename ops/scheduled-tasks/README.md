# 예약 작업 백업

claude.ai 예약 작업(scheduled task) 설정을 백업해 둔 폴더예요. 다른 Claude 계정이나 다른 저장소에서 작업을 다시 만들 때 프롬프트를 그대로 복사해 쓰면 돼요.

| 작업 | 스케줄 (KST) | 프롬프트 |
|---|---|---|
| Kafka 학습 | 매일 07:47, 18:47 (`CRON_TZ=Asia/Seoul 47 7,18 * * *`) | [kafka.md](kafka.md) |
| StarRocks 학습 | 매일 08:47, 19:47 (`CRON_TZ=Asia/Seoul 47 8,19 * * *`) | [starrocks.md](starrocks.md) |
| Iceberg 학습 | 매일 09:47, 20:47 (`CRON_TZ=Asia/Seoul 47 9,20 * * *`), 2026-12-11 시작 | [iceberg.md](iceberg.md) |
| Spark 학습 | 매일 10:47, 21:47 (`CRON_TZ=Asia/Seoul 47 10,21 * * *`), 2026-12-13 시작 | [spark.md](spark.md) |

- 백업 날짜: 2026-12-05
- 공통 설정: 알림 push, 권한 자동 승인, 저장소 `jun-su-lee/journal` (2026-12-05 `healingpaper-owl/ccdak`에서 이전)
- **저장소를 옮기면** 프롬프트 안의 `jun-su-lee/journal` 주소(clone URL 포함)를 새 저장소 주소로 바꿔서 다시 만들어야 해요.
- 점심 회차는 2026-12-01 폐지(프롬프트 본문도 아침·저녁 기준으로 정리, 2026-12-05). 실제 스케줄은 아침·저녁 두 번이에요.

- 2026-12-22: 네 과목 공통으로 아침 새 학습자료에 영상·그림카드를 추가(사용자 요청). 프롬프트는 그대로 두고 각 `progress.json`의 `tutor_rules`가 [../lesson-media.md](../lesson-media.md)를 가리켜요.
