#!/usr/bin/env python3
"""학습 기록을 MkDocs 사이트 소스(build/docs)로 만든다.

- notes/kafka/*.md, cheatsheet.md, curriculum.md, sessions/ 를 복사
- lessons/kafka/, starrocks/lessons/ — 아침 학습자료(목록 페이지 자동 생성)
- 홈(index.md)은 Kafka·StarRocks 개요, kafka.md는 Kafka 진도 대시보드
- progress.json으로 복습 일정, 약점 페이지를 생성
- starrocks/, iceberg/, spark/ 는 TRACKS에 따라 별도 섹션으로 복사(학습자료 목록·복습 일정·약점·회차 기록 자동 생성)
- til/ — 직접 쓴 글(목록 페이지 자동 생성, README와 _로 시작하는 양식 파일은 제외)

사용: python3 scripts/build_site.py && mkdocs build
"""
from __future__ import annotations

import datetime as dt
import json
import re
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "build" / "docs"
KST = dt.timezone(dt.timedelta(hours=9))
TODAY = dt.datetime.now(KST).date()
INTERVALS = [0, 1, 3, 7, 14, 30]  # 에빙하우스 복습 간격(일)
SLOT_KO = {"morning": "아침", "lunch": "점심", "evening": "저녁", "bonus": "보너스", "review": "복습"}

CHAPTERS = [
    ("01-kafka-basics.md", "1장 카프카 기본", [1]),
    ("02-broker-topic-kraft.md", "2장 브로커·토픽·KRaft", [2]),
    ("03-producer.md", "3장 프로듀서", [3, 4, 5]),
    ("04-consumer.md", "4장 컨슈머", [6, 7]),
    ("05-admin-client.md", "5장 AdminClient", [8]),
    ("06-internals.md", "6장 내부 메커니즘", [9, 10]),
    ("07-reliability.md", "7장 신뢰성", [11, 12]),
    ("08-exactly-once.md", "8장 정확히 한 번", [13, 14]),
    ("09-connect.md", "9장 Kafka Connect", [15, 16]),
    ("10-mirroring.md", "10장 MirrorMaker 2", [17]),
    ("11-security.md", "11장 보안", [18]),
    ("12-operations-monitoring.md", "12·13장 운영·모니터링", [20]),
    ("13-streams.md", "14장 Kafka Streams", [21, 22, 23]),
    ("14-ksqldb.md", "보충 ksqlDB·CCDAK 범위", [24]),
]

# 주제 id → 개념 노트 (접두어 우선, 없으면 학습일로)
PREFIX_NOTE = [
    (("reliable-", "producer-error", "consumer-retry", "validating-"), "07-reliability.md"),
    (("eos-", "streams-eos"), "08-exactly-once.md"),
    (("connect-", "pipeline-"), "09-connect.md"),
    (("mm2-", "mirroring-"), "10-mirroring.md"),
    (("security-", "ssl-", "sasl-", "authorization-", "delegation-"), "11-security.md"),
    (("ops-", "monitoring-"), "12-operations-monitoring.md"),
    (("streams-topology", "streams-kstream", "streams-stateless", "streams-join", "streams-window", "streams-state", "streams-test"), "13-streams.md"),
    (("ksqldb-", "ccdak-"), "14-ksqldb.md"),
    (("admin-",), "05-admin-client.md"),
    (("producer-", "sr-", "record-headers", "idempotence-"), "03-producer.md"),
    (("rest-proxy",), "14-ksqldb.md"),
]


def d(s: str) -> dt.date:
    return dt.date.fromisoformat(s)


def note_for(topic: str, learned: str) -> str | None:
    for prefixes, note in PREFIX_NOTE:
        if topic.startswith(prefixes):
            return note
    day = (d(learned) - d("2026-11-17")).days + 1
    for f, _, days in CHAPTERS:
        if day in days:
            return f
    return None


def copy_tree(src: Path, dst: Path) -> None:
    if src.exists():
        shutil.copytree(src, dst, dirs_exist_ok=True)


def schedule(topic: dict) -> list[tuple[int, dt.date, str]]:
    """각 복습 단계의 (간격, 예정일, 상태). 상태: done / missed / today / upcoming"""
    learned = d(topic["learned"])
    done_dates = sorted(d(x) for x in topic.get("reviews_done", []))
    rows = []
    for i, k in enumerate(INTERVALS):
        due = learned + dt.timedelta(days=k)
        nxt = learned + dt.timedelta(days=INTERVALS[i + 1]) if i + 1 < len(INTERVALS) else None
        hit = any(due <= r and (nxt is None or r < nxt) for r in done_dates)
        if hit:
            st = "done"
        elif due < TODAY:
            st = "missed"
        elif due == TODAY:
            st = "today"
        else:
            st = "upcoming"
        rows.append((k, due, st))
    return rows


def link(topic: str, learned: str, base: str = "notes/kafka/") -> str:
    n = note_for(topic, learned)
    return f"[{topic}]({base}{n})" if n else f"`{topic}`"


def review_page(p: dict, title: str, note_base: str, linker=link) -> str:
    topics = p.get("topics", {})
    today_due, overdue, upcoming, rows = [], [], {}, []
    for t, v in sorted(topics.items(), key=lambda kv: kv[1]["learned"]):
        sch = schedule(v)
        marks = []
        for k, due, st in sch:
            icon = {"done": "✅", "missed": "⚠️", "today": "🔔", "upcoming": "⬜"}[st]
            marks.append(f"{icon} {due:%m-%d}")
            if st == "today":
                today_due.append((t, v, k))
            elif st == "missed" and not any(s2 == "done" for _, dd, s2 in sch if dd > due):
                overdue = [o for o in overdue if o[0] != t] + [(t, v, k, due)]  # 주제당 가장 최근 놓친 단계만
            elif st == "upcoming" and due <= TODAY + dt.timedelta(days=14):
                upcoming.setdefault(due, []).append((t, v, k))
        done_n = sum(1 for _, _, s in sch if s == "done")
        rows.append(f"| {linker(t, v['learned'], note_base)} | {v['learned'][5:]} | {done_n}/6 | " + " ".join(marks) + " |")

    out = [f"# {title}", "",
           f"기준일 **{TODAY:%Y-%m-%d} (KST)** · 복습 간격: 학습일 +0, +1, +3, +7, +14, +30일", "",
           "✅ 복습함 · 🔔 오늘 · ⚠️ 놓침 · ⬜ 예정", ""]
    out += ["## 🔔 오늘 복습할 주제", ""]
    out += [f"- {linker(t, v['learned'], note_base)} (+{k}일)" for t, v, k in today_due] or ["- 없음"]
    out += ["", "## ⚠️ 밀린 복습", "",
            "예정일이 지났는데 복습 기록이 없는 주제예요(주제마다 가장 최근에 놓친 단계만 표시).", ""]
    out += [f"- {linker(t, v['learned'], note_base)} — +{k}일 단계 ({due:%m-%d})" for t, v, k, due in overdue] or ["- 없음"]
    out += ["", "## 📅 앞으로 2주", ""]
    if upcoming:
        out += ["| 날짜 | 주제 |", "|---|---|"]
        for due in sorted(upcoming):
            items = ", ".join(f"{linker(t, v['learned'], note_base)} (+{k})" for t, v, k in upcoming[due])
            out.append(f"| {due:%m-%d} ({'월화수목금토일'[due.weekday()]}) | {items} |")
    else:
        out.append("- 없음")
    out += ["", "## 전체 주제", "", "| 주제 | 학습일 | 복습 | 단계별 (+0 +1 +3 +7 +14 +30) |", "|---|---|---|---|"]
    out += rows
    return "\n".join(out) + "\n"


def weak_page(p: dict, title: str) -> str:
    out = [f"# {title}", "", f"총 **{len(p.get('weak_points', []))}개** · 규칙: {p.get('weak_points_rule', '복습에서 연속 2회 맞히면 제거')}", ""]
    groups: dict = {}
    for w in p.get("weak_points", []):
        if isinstance(w, str):
            groups.setdefault("기타", []).append((w, ""))
            continue
        day = w.get("curriculum_day")
        key = next((c for f, c, days in CHAPTERS if day in days), f"D{day} 범위" if day else "기타")
        groups.setdefault(key, []).append((w["topic"], w.get("note", "")))
    order = [c for _, c, _ in CHAPTERS]
    for key in sorted(groups, key=lambda k: order.index(k) if k in order else 99):
        out += [f"## {key}", ""]
        for topic, note in groups[key]:
            if note:
                short = note.split(" / ")[-1]
                out += [f"??? warning \"{topic}\"", f"    **최근 상태**: {short}", "", f"    <details><summary>전체 이력</summary>{note}</details>", ""]
            else:
                out += [f"- {topic}", ""]
    return "\n".join(out) + "\n"


def sessions_index(p: dict, base: str, title: str) -> str:
    out = [f"# {title}", "", "| 날짜 | 회차 | 주제 | 점수 |", "|---|---|---|---|"]
    for s in sorted(p.get("sessions", []), key=lambda x: (x["date"], x.get("slot", "")), reverse=True):
        f = s.get("file", "")
        name = Path(f).name
        slot = SLOT_KO.get(s.get("slot", ""), s.get("slot", ""))
        day = f"D{s['day']} " if "day" in s else ""
        topics = ", ".join(s.get("topics", []))[:90] or s.get("unit", "")
        score = s.get("score") or ("미참여" if s.get("graded") is False else "-")
        out.append(f"| {s['date'][5:]} | [{day}{slot}]({name}) | {topics} | {score} |")
    return "\n".join(out) + "\n"


def home(p: dict) -> str:
    day = (TODAY - d(p["start_date"])).days + 1
    graded = [s for s in p["sessions"] if s.get("graded") and s.get("score")]
    def ratio(sc: str):
        m = re.match(r"([\d.]+)/([\d.]+)", sc)
        return (float(m[1]), float(m[2])) if m else (0, 0)
    got = sum(ratio(s["score"])[0] for s in graded)
    tot = sum(ratio(s["score"])[1] for s in graded)
    learned_days = {(d(v["learned"]) - d(p["start_date"])).days + 1 for v in p["topics"].values()}
    today_n = sum(1 for v in p["topics"].values() for _, _, st in schedule(v) if st == "today")
    out = [
        "# Kafka 학습 노트", "",
        "『카프카 핵심 가이드』 2판 목차를 따라 Kafka 4.x 기준으로 정리한 개념 노트와 회차 기록이에요.", "",
        '<div class="grid cards" markdown>', "",
        f"-   :material-calendar-today: **Day {min(day, 30)} / 30**\n\n    ---\n\n    {p['start_date']} 시작 · 시험 준비 {max(0, 30 - day)}일 남음\n",
        f"-   :material-book-open-variant: **개념 노트 {len(CHAPTERS)}장**\n\n    ---\n\n    [노트 보기](notes/kafka/01-kafka-basics.md)\n",
        f"-   :material-bell-ring: **밀린 복습 {overdue(p)}개 · 오늘 {today_n}개**\n\n    ---\n\n    [복습 일정](review.md)\n",
        f"-   :material-alert: **약점 {len(p['weak_points'])}개**\n\n    ---\n\n    [약점 노트](weak-points.md)\n",
        "", "</div>", "",
        f"채점된 회차 누적 정답률: **{got:g}/{tot:g} ({(got / tot * 100 if tot else 0):.0f}%)**", "",
        "## 책 진도", "", "| 장 | 학습일 | 상태 |", "|---|---|---|",
    ]
    for f, name, days in CHAPTERS:
        st = "✅" if set(days) <= learned_days else ("🔶" if set(days) & learned_days else "⏳")
        out.append(f"| [{name}](notes/kafka/{f}) | D{days[0]}" + (f"~D{days[-1]}" if len(days) > 1 else "") + f" | {st} |")
    out += ["| 모의고사·최종 정리 | D26~D30 | ⏳ |", "",
            "## 최근 회차", ""]
    for s in sorted(p["sessions"], key=lambda x: (x["date"], x.get("slot", "")), reverse=True)[:6]:
        slot = SLOT_KO.get(s.get("slot", ""), s.get("slot", ""))
        out.append(f"- {s['date']} D{s.get('day', '?')} {slot} — {s.get('score') or '미채점'} · [기록](sessions/{Path(s['file']).name})")
    return "\n".join(out) + "\n"


def ratio_sum(sessions: list) -> tuple[float, float]:
    got = tot = 0.0
    for s in sessions:
        m = re.match(r"([\d.]+)/([\d.]+)", str(s.get("score") or "")) if s.get("graded") else None
        if m:
            got, tot = got + float(m[1]), tot + float(m[2])
    return got, tot


def due_today(p: dict) -> int:
    return sum(1 for v in p.get("topics", {}).values() for _, _, st in schedule(v) if st == "today")


def overdue(p: dict) -> int:
    """밀린 복습 주제 수(review_page의 '밀린 복습'과 같은 기준)"""
    n = 0
    for v in p.get("topics", {}).values():
        sch = schedule(v)
        if any(st == "missed" and not any(s2 == "done" for _, dd, s2 in sch if dd > due) for _, due, st in sch):
            n += 1
    return n


def lessons_index(src: Path, title: str, pending: dict | None) -> str:
    """학습자료 목록(최신순). pending_lesson이 있으면 맨 위에 표시"""
    files = sorted((f for f in src.glob("*.md") if f.name != "index.md"), reverse=True) if src.exists() else []
    out = [f"# {title}", "", "아침마다 그날 진도를 그림·표로 정리한 자료예요. 읽은 뒤 대화에서 문제를 풀어야 다음 진도로 넘어가요.", ""]
    if pending:
        out += [f'!!! warning "문제 미완료"', f"    [{Path(pending.get('file', '')).stem}]({Path(pending.get('file', '')).name}) 문제를 다 풀어야 다음 진도로 넘어가요.", ""]
    if not files:
        return "\n".join(out + ["- 아직 없음"]) + "\n"
    for f in files:
        first = next((l[2:].strip() for l in f.read_text().splitlines() if l.startswith("# ")), f.stem)
        out.append(f"- [{f.stem} · {first}]({f.name})")
    return "\n".join(out) + "\n"


def til_index(src: Path) -> str:
    """직접 쓴 글 목록(과목별 최신순). 질문 후보(questions.md)와 _로 시작하는 파일은 목록에서 뺀다"""
    names = {"kafka": "Kafka", **{key: title for key, title, _, _ in TRACKS}}
    out = ["# 내가 쓴 글", "", "질문 하나에 자료를 보지 않고 먼저 답해 본 짧은 글이에요.", ""]
    for sub in sorted(x for x in src.iterdir() if x.is_dir()):
        out += [f"## {names.get(sub.name, sub.name)}", ""]
        if (sub / "questions.md").exists():
            out += [f"[질문 후보 보기]({sub.name}/questions.md)", ""]
        posts = sorted((f for f in sub.glob("*.md") if f.name != "questions.md" and not f.name.startswith("_")), reverse=True)
        for f in posts:
            title = next((l[2:].strip() for l in f.read_text().splitlines() if l.startswith("# ")), f.stem)
            day = re.match(r"\d{4}-\d{2}-\d{2}", f.name)
            out.append(f"- {day[0] + ' · ' if day else ''}[{title}]({sub.name}/{f.name})")
        out += [""] if posts else ["- 아직 없음", ""]
    return "\n".join(out)


def latest_lesson(src: Path) -> str | None:
    files = sorted((f for f in src.glob("*.md") if f.name != "index.md"), reverse=True) if src.exists() else []
    return files[0].stem if files else None


def overview(kp: dict, tracks: list) -> str:
    """사이트 홈: Kafka + 별도 과목(StarRocks·Iceberg) 요약. tracks = [(폴더, 제목, 단원 접두어, 아이콘, progress)]"""
    kday = (TODAY - d(kp["start_date"])).days + 1
    kg, kt = ratio_sum(kp["sessions"])
    out = ["# Owl의 학습 노트", "",
           "Kafka(CCDAK 준비)·StarRocks·Iceberg·Spark를 병행해서 배우는 개념 노트와 회차 기록이에요. "
           "**복습이 신규 진도보다 우선**이라 매 회차 밀린 복습부터 해요.", "",
           '<div class="grid cards" markdown>', "",
           "-   :material-apache-kafka: **Kafka (CCDAK)**\n\n    ---\n\n"
           f"    Day {min(kday, 30)} / 30 · 시험 준비 {max(0, 30 - kday)}일 남음\n\n"
           f"    **밀린 복습 {overdue(kp)}개** · 오늘 복습 {due_today(kp)}개\n\n"
           f"    누적 정답률 {kg:g}/{kt:g} ({(kg / kt * 100 if kt else 0):.0f}%) · 약점 {len(kp.get('weak_points', []))}개\n\n"
           + (f"    📘 최근 학습자료: [{latest_lesson(ROOT / 'lessons' / 'kafka')}](lessons/kafka/{latest_lesson(ROOT / 'lessons' / 'kafka')}.md)"
              + (" · **문제 미완료**" if kp.get("pending_lesson") else "") + "\n\n" if latest_lesson(ROOT / "lessons" / "kafka") else "")
           + "    [Kafka 홈](kafka.md) · [학습자료](lessons/kafka/index.md) · [개념 노트](notes/kafka/01-kafka-basics.md) · [복습 일정](review.md)\n"]
    for key, title, letter, icon, tp in tracks:
        cur = ROOT / key / "curriculum.md"
        nums = [int(x) for x in re.findall(rf"^\|\s*\**{letter}(?:\d+[–-]{letter})?(\d+)", cur.read_text(), re.M)] if cur.exists() else []
        units = max(nums, default=0)  # 마지막 단원 번호(범위 행 포함)
        g, tot = ratio_sum(tp["sessions"])
        ll = latest_lesson(ROOT / key / "lessons")
        out.append(f"-   :{icon}: **{title}**\n\n    ---\n\n"
                   f"    다음 단원 {tp.get('next_unit', '-')} / {letter}{units} · {tp['start_date']} 시작\n\n"
                   f"    **밀린 복습 {overdue(tp)}개** · 오늘 복습 {due_today(tp)}개\n\n"
                   f"    누적 정답률 {g:g}/{tot:g} ({(g / tot * 100 if tot else 0):.0f}%) · 약점 {len(tp.get('weak_points', []))}개\n\n"
                   + (f"    📘 최근 학습자료: [{ll}]({key}/lessons/{ll}.md)"
                      + (" · **문제 미완료**" if tp.get("pending_lesson") else "") + "\n\n" if ll else "")
                   + f"    [{title} 홈]({key}/index.md) · [학습자료]({key}/lessons/index.md) · [커리큘럼]({key}/curriculum.md) · [복습 일정]({key}/review.md)\n")
    out += ["", "</div>", "", "## 최근 회차", "", "| 날짜 | 과목 | 회차 | 점수 |", "|---|---|---|---|"]
    rows = [(s, "Kafka", f"sessions/{Path(s['file']).name}") for s in kp["sessions"]]
    for key, title, letter, icon, tp in tracks:
        rows += [(s, title, f"{key}/sessions/{Path(s['file']).name}") for s in tp["sessions"]]
    order = {"morning": 0, "bonus": 1, "lunch": 2, "evening": 3}
    for s, subj, href in sorted(rows, key=lambda x: (x[0]["date"], order.get(x[0].get("slot", ""), 1)), reverse=True)[:8]:
        slot = SLOT_KO.get(s.get("slot", ""), s.get("slot", ""))
        unit = "복습" if s.get("unit") == "review" else s.get("unit", "")
        label = f"D{s['day']} {slot}" if "day" in s else (slot if unit == slot else f"{unit} {slot}".strip())
        score = s.get("score") or ("미참여" if s.get("graded") is False else "-")
        out.append(f"| {s['date'][5:]} | {subj} | [{label}]({href}) | {score} |")
    return "\n".join(out) + "\n"


# 별도 예약 작업으로 진행하는 과목: (폴더, 제목, 단원 접두어, 홈 카드 아이콘)
TRACKS = [
    ("starrocks", "StarRocks", "S", "material-database"),
    ("iceberg", "Iceberg", "I", "material-snowflake"),
    ("spark", "Spark", "SP", "material-fire"),
]


def main() -> None:
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)
    p = json.loads((ROOT / "progress.json").read_text())

    copy_tree(ROOT / "notes", OUT / "notes")
    copy_tree(ROOT / "sessions", OUT / "sessions")
    copy_tree(ROOT / "lessons", OUT / "lessons")
    copy_tree(ROOT / "book", OUT / "book")
    shutil.copytree(ROOT / "til", OUT / "til", ignore=shutil.ignore_patterns("_*", "README.md"))
    (OUT / "til" / "index.md").write_text(til_index(ROOT / "til"))
    (OUT / "lessons" / "kafka").mkdir(parents=True, exist_ok=True)
    (OUT / "lessons" / "kafka" / "index.md").write_text(lessons_index(ROOT / "lessons" / "kafka", "Kafka 학습자료", p.get("pending_lesson")))
    for f in ("cheatsheet.md", "curriculum.md"):
        if (ROOT / f).exists():
            shutil.copy(ROOT / f, OUT / f)
    (OUT / "kafka.md").write_text(home(p))
    (OUT / "review.md").write_text(review_page(p, "복습 일정", "notes/kafka/"))
    (OUT / "weak-points.md").write_text(weak_page(p, "약점 노트"))
    (OUT / "sessions" / "index.md").write_text(sessions_index(p, "sessions/", "회차 기록"))

    tracks = []
    for key, title, letter, icon in TRACKS:
        src = ROOT / key
        if not (src / "progress.json").exists():
            continue
        tp = json.loads((src / "progress.json").read_text())
        dst = OUT / key
        copy_tree(src / "sessions", dst / "sessions")
        copy_tree(src / "notes", dst / "notes")  # 단원별 개념 노트(있으면)
        copy_tree(src / "lessons", dst / "lessons")
        for sub in ("sessions", "lessons"):
            (dst / sub).mkdir(parents=True, exist_ok=True)
        (dst / "lessons" / "index.md").write_text(lessons_index(src / "lessons", f"{title} 학습자료", tp.get("pending_lesson")))
        if (src / "curriculum.md").exists():
            shutil.copy(src / "curriculum.md", dst / "curriculum.md")
        plain = lambda t_, learned, base="": f"`{t_}`"
        (dst / "index.md").write_text(
            f"# {title} 학습\n\n별도 예약 작업으로 진행 중인 {title} 학습 기록이에요.\n\n"
            "- [학습자료](lessons/index.md)\n- [커리큘럼](curriculum.md)\n- [복습 일정](review.md)\n- [약점](weak-points.md)\n- [회차 기록](sessions/index.md)\n")
        (dst / "review.md").write_text(review_page(tp, f"{title} 복습 일정", "", plain))
        (dst / "weak-points.md").write_text(weak_page(tp, f"{title} 약점"))
        (dst / "sessions" / "index.md").write_text(sessions_index(tp, "", f"{title} 회차 기록"))
        tracks.append((key, title, letter, icon, tp))
    (OUT / "index.md").write_text(overview(p, tracks))
    print(f"built {OUT} (today={TODAY})")


if __name__ == "__main__":
    main()
