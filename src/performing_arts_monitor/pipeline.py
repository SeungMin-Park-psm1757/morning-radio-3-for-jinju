from __future__ import annotations

import html
import json
import re
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

from performing_arts_monitor.config import AppConfig
from performing_arts_monitor.gemini import GeminiTriage
from performing_arts_monitor.models import (
    CATEGORY_LABELS,
    CollectedItem,
    DigestRun,
    DigestSection,
    TriagedItem,
)
from performing_arts_monitor.news_brief import collect_keyword_news
from performing_arts_monitor.sources import collect_items
from performing_arts_monitor.telegram import send_digest

SUPPORT_TERMS = (
    "지원사업",
    "제작지원",
    "공간지원",
    "창작지원",
    "예술인지원",
    "청년예술지원사업",
    "공모",
    "공모전",
    "선정작",
    "레지던시",
    "펀드",
    "grant",
)
AUDITION_TERMS = (
    "오디션",
    "오디션공고",
    "지원서",
    "지원자격",
    "지원자",
    "지원 방법",
    "지원방법",
    "앙상블 모집",
    "배우 모집",
    "배우모집",
    "배역 모집",
    "배역모집",
    "출연자 모집",
    "출연자모집",
    "단원 모집",
    "단원모집",
    "모집요강",
    "서류",
    "서류전형",
    "실기전형",
    "오픈콜",
    "캐스팅콜",
    "합격자",
    "최종 결과",
    "1차 합격",
    "2차 합격",
    "2차 실기",
)
WORKS_TERMS = (
    "캐스팅",
    "출연",
    "합류",
    "복귀",
    "개막",
    "초연",
    "재연",
    "프리뷰",
    "라인업",
    "쇼케이스",
    "캐스트",
    "내한",
    "무대 오른다",
    "티켓 오픈",
    "티켓오픈",
    "공연",
    "상영",
    "웨스트엔드",
    "브로드웨이",
)
PEOPLE_TERMS = (
    "배우",
    "프로듀서",
    "연출",
    "작곡",
    "작사가",
    "인터뷰",
    "수상",
    "복귀",
    "주연",
)
COMPANY_TERMS = (
    "채용",
    "인턴",
    "회사",
    "공지",
    "런칭",
    "멤버십",
    "파트너십",
    "업무",
    "시즌",
)
LOW_SIGNAL_TERMS = (
    "예매마감",
    "티켓오픈",
    "티켓 오픈",
    "이벤트",
    "굿즈",
    "md",
    "포토",
    "영상 공개",
    "mv",
    "membership",
)
STATUS_TERMS = (
    "종료",
    "완료",
    "마감",
    "마감안내",
    "closed",
)
ORGANIZATION_TERMS = (
    "emk",
    "오디컴퍼니",
    "쇼노트",
    "에스앤코",
    "신시컴퍼니",
    "cj enm",
    "acom",
    "국립정동극장",
)
GENERIC_WORK_TITLES = {
    "공연정보",
    "할인정보",
    "공연소개",
    "캐스팅",
    "시놉시스",
    "공지",
}
AUDITION_CATEGORIES = ("audition", "audition_open")
OUTPUT_CATEGORY_ORDER = (
    *AUDITION_CATEGORIES,
    "support",
    "works_casting",
    "company_news",
)
OUTPUT_CATEGORY_SET = set(OUTPUT_CATEGORY_ORDER)
UNCONFIRMED_ROLE = "여성 배역·여성 모집 신호가 없는 오디션은 현재 모니터 대상에서 제외"
EMAIL_PATTERN = re.compile(r"\b[0-9A-Za-z._%+-]+@[0-9A-Za-z.-]+\.[A-Za-z]{2,}\b")
CHILD_ROLE_EXCLUDE_TERMS = (
    "아역",
    "어린이",
    "키즈",
    "주니어",
    "유소년",
    "청소년",
    "초등학생",
    "중학생",
)
FEMALE_ROLE_PRIORITY_TERMS = (
    "여성",
    "여자",
    "여배우",
    "여주인공",
    "여앙상블",
    "여성 배역",
    "여자 배역",
    "여성 1명",
    "여성 2명",
    "여성팀",
    "여성 역",
    "여자 역",
    "소프라노",
    "메조소프라노",
)
MALE_ROLE_EXCLUDE_TERMS = (
    "남녀",
    "남여",
    "성별무관",
    "남성",
    "남자",
    "남배우",
    "남성 1명",
    "남성 2명",
    "남성팀",
    "남성 역",
    "남자 역",
    "테너",
    "바리톤",
    "베이스",
)
SEOUL_PRIORITY_TERMS = (
    "서울",
    "대학로",
    "종로",
    "강남",
    "마포",
    "홍대",
    "용산",
    "성동",
    "성수",
    "서초",
    "송파",
    "성신여대입구",
)
NON_SEOUL_LOCATION_TERMS = (
    "부산",
    "대구",
    "대전",
    "광주",
    "울산",
    "인천",
    "수원",
    "제주",
    "전주",
    "창원",
    "천안",
    "청주",
    "세종",
)
AUDITION_STRUCTURED_DETAIL_TERMS = (
    "지원 자격",
    "지원자격",
    "모집 요강",
    "모집요강",
    "지원 방법",
    "지원방법",
    "제출물",
    "지정곡",
    "지정대사",
    "자유곡",
    "오디션 장소",
    "접수 링크",
    "지원 링크",
)
AUDITION_GENRE_EXCLUDE_TERMS = (
    "k-pop",
    "아이돌",
    "걸그룹",
    "보이그룹",
    "연습생",
    "댄스팀",
    "댄스크루",
    "퍼포먼스팀",
    "모델",
    "뷰티모델",
)


def run_pipeline(
    config: AppConfig, *, slot_end: datetime | None = None,
    otr_items: list[CollectedItem] | None = None, supplement: bool = False,
) -> Path:
    now_utc = datetime.now(tz=UTC)
    if slot_end is not None:
        if slot_end.tzinfo is None or slot_end > now_utc or config.delivery_slot(slot_end) != slot_end:
            raise ValueError("Expected a past scheduled delivery time with timezone.")
        now_utc = slot_end.astimezone(UTC)
    start_utc = config.collection_window_start(now_utc)
    run_dir = config.output_dir / now_utc.strftime("%Y%m%d-%H%M%S")
    run_dir.mkdir(parents=True, exist_ok=True)

    if supplement:
        if not slot_end or not otr_items:
            raise ValueError("An OTR supplement requires dated notices")
        raw_items, source_errors = otr_items, {}
    else:
        raw_items, source_errors = collect_items(
            config=config, start_utc=start_utc, now=now_utc, otr_items=otr_items
        )
    if slot_end is not None:
        raw_items = [item for item in raw_items if start_utc < item.published_at <= now_utc]
    triage_stats: dict[str, int] = {}
    triaged_items = _triage_items(config, raw_items, now_utc, triage_stats)

    news_raw_items: list[CollectedItem] = []
    try:
        if not supplement:
            news_raw_items = collect_keyword_news(config=config, start_utc=start_utc, now=now_utc, errors=source_errors)
    except Exception as exc:  # pragma: no cover - resilience path
        source_errors["keyword_news"] = str(exc)
    if slot_end is not None:
        news_raw_items = [item for item in news_raw_items if start_utc < item.published_at <= now_utc]
    news_triaged_items = _triage_items(config, news_raw_items, now_utc, triage_stats)
    # Calls found through a press release belong with auditions, not in the news quota.
    calls = [item for item in news_triaged_items if item.category in AUDITION_CATEGORIES]
    candidates = [*triaged_items, *calls]
    selected_items = _select_items(config, candidates)
    for notice in selected_items:
        if notice.source_kind != "official_news" or notice.one_line_summary != "세부 내용은 원문에서 확인해 주세요.":
            continue
        headline = re.sub(r"^\[[^]]+\]\s*", "", notice.title)
        same_story = next((article for article in news_triaged_items if article.keep and article.title == headline), None)
        if same_story and same_story.body_text:
            notice.one_line_summary = same_story.one_line_summary
    sections = _build_sections(selected_items)
    official_urls = {item.canonical_url for item in selected_items}
    official_keys = {item.duplicate_key for item in selected_items}
    news_candidates = [
        item for item in news_triaged_items
        if item.category not in AUDITION_CATEGORIES
        and item.canonical_url not in official_urls and item.duplicate_key not in official_keys
    ]
    news_selected_items = _select_news_items(config, news_candidates)

    review_items = _review_calls(triaged_items)[:config.max_total_items]
    digest = _build_digest(config, sections, news_selected_items, now_utc, source_errors, review_items)
    if supplement:
        if not selected_items and not review_items:
            print("No matching OTR auditions to supplement.")
            return run_dir
        digest.title = f"{now_utc.astimezone(config.timezone):%Y-%m-%d %H시} 오디션 추가 안내"
        digest.intro = f"앞서 빠진 OTR 공고입니다. 모집 {len(selected_items)}건 · 자격 확인 {len(review_items)}건"
    topics = Counter(
        _news_topic(item) for item in news_candidates
        if item.keep and "뮤지컬" in item.title and item.final_score >= config.news_score_threshold
        and "티켓오픈" not in item.secondary_tags
    )
    if len(topics) >= 2:
        top = " · ".join(f"{topic} {count}건" for topic, count in topics.most_common(3))
        digest.intro += f"\n\n뮤지컬 기사 {topics.total()}건 중 주요 주제 → {top}"
    message_digest = _render_message_digest(digest, config.timezone, source_errors)

    _write_json(
        run_dir / "raw_items.json",
        {"generated_at": now_utc.isoformat(), "items": [item.to_dict() for item in raw_items]},
    )
    _write_json(
        run_dir / "triaged_items.json",
        {"generated_at": now_utc.isoformat(), "items": [item.to_dict() for item in triaged_items]},
    )
    _write_json(
        run_dir / "selected_items.json",
        {"generated_at": now_utc.isoformat(), "items": [item.to_dict() for item in selected_items]},
    )
    _write_json(
        run_dir / "news_raw_items.json",
        {"generated_at": now_utc.isoformat(), "items": [item.to_dict() for item in news_raw_items]},
    )
    _write_json(
        run_dir / "news_triaged_items.json",
        {"generated_at": now_utc.isoformat(), "items": [item.to_dict() for item in news_triaged_items]},
    )
    _write_json(
        run_dir / "news_selected_items.json",
        {"generated_at": now_utc.isoformat(), "items": [item.to_dict() for item in news_selected_items]},
    )
    _write_json(run_dir / "digest.json", digest.to_dict())
    _write_text(run_dir / "message_digest.md", message_digest)

    telegram_metadata: dict[str, Any] = {"sent": False}
    if config.telegram_enabled and not (slot_end and not raw_items and not news_raw_items and source_errors):
        try:
            public_links = _public_links(config, run_dir)
            telegram_metadata = send_digest(
                config=config,
                digest_markdown=message_digest,
                public_links=public_links,
            )
        except Exception as exc:  # pragma: no cover - resilience path
            telegram_metadata = {"sent": False, "error": type(exc).__name__}

    summary = _render_summary(
        config=config,
        start_utc=start_utc,
        end_utc=now_utc,
        raw_items=raw_items,
        triaged_items=triaged_items,
        selected_items=selected_items,
        news_raw_items=news_raw_items,
        news_triaged_items=news_triaged_items,
        news_selected_items=news_selected_items,
        sections=sections,
        source_errors=source_errors,
        telegram_metadata=telegram_metadata,
        triage_stats=triage_stats,
        run_dir=run_dir,
    )
    _write_text(run_dir / "summary.md", summary)

    _write_run_archive_page(run_dir, digest, config.timezone)
    _write_json(
        run_dir / "run_metadata.json",
        {
            "generated_at": now_utc.isoformat(),
            "start_utc": start_utc.isoformat(),
            "end_utc": now_utc.isoformat(),
            "llm_enabled": config.llm_enabled,
            "local_otr_count": len(otr_items) if otr_items is not None else None,
            "supplement": supplement,
            "triage_counts": triage_stats,
            "telegram": telegram_metadata,
            "source_errors": source_errors,
            "raw_item_count": len(raw_items),
            "triaged_item_count": len(triaged_items),
            "selected_item_count": len(selected_items),
            "review_item_count": len(review_items),
            "musical_news_topics": dict(topics),
            "news_raw_item_count": len(news_raw_items),
            "news_triaged_item_count": len(news_triaged_items),
            "news_selected_item_count": len(news_selected_items),
        },
    )
    _write_archive_index(config.output_dir, config.archive_limit)
    if slot_end is not None and not telegram_metadata.get("sent"):
        reason = telegram_metadata.get("error", "missing credentials or failed collection")
        raise RuntimeError(f"Scheduled Telegram delivery not confirmed: {reason}")
    return run_dir


def _triage_items(
    config: AppConfig,
    items: list[CollectedItem],
    now_utc: datetime,
    stats: dict[str, int] | None = None,
) -> list[TriagedItem]:
    llm_payloads: dict[str, dict[str, Any]] = {}
    if config.llm_enabled and items:
        try:
            llm_payloads = GeminiTriage(config).triage_items(items)
        except Exception:
            llm_payloads = {}

    triaged: list[TriagedItem] = []
    for item in items:
        local = _local_assessment(item, config, now_utc)
        llm = llm_payloads.get(item.fingerprint)
        try:
            merged = _merge_assessment(item, local, llm)
        except (TypeError, ValueError, OverflowError):
            if not llm:
                raise
            llm = None
            merged = _merge_assessment(item, local, None)
        if stats is not None:
            mode = "gemini" if llm else "local"
            stats[mode] = stats.get(mode, 0) + 1
        triaged.append(merged)

    grouped: dict[str, list[TriagedItem]] = {}
    for item in triaged:
        if not item.keep:
            continue
        grouped.setdefault(item.duplicate_key, []).append(item)

    deduped: list[TriagedItem] = []
    for cluster in grouped.values():
        representative = max(
            cluster,
            key=lambda item: (
                item.final_score,
                item.source_weight,
                len(item.body_text),
                item.published_at,
            ),
        )
        representative.duplicate_group_size = len(cluster)
        deduped.append(representative)

    rejected = [item for item in triaged if not item.keep]
    all_items = sorted(
        deduped + rejected,
        key=lambda item: (item.keep, item.final_score, item.published_at),
        reverse=True,
    )
    return all_items


def _merge_assessment(
    item: CollectedItem,
    local: dict[str, Any],
    llm: dict[str, Any] | None,
) -> TriagedItem:
    if llm:
        if not all(isinstance(llm.get(key), bool) for key in ("keep", "relevant")):
            raise ValueError("Invalid triage flags")
        if not 0 <= float(llm.get("importance", -1)) <= 100:
            raise ValueError("Invalid importance")
        if not 0 <= float(llm.get("relevance_confidence", 0)) <= 1:
            raise ValueError("Invalid confidence")
    llm_keep = bool(llm.get("keep")) if llm else local["keep"]
    llm_relevant = bool(llm.get("relevant")) if llm else local["keep"]
    category = str(llm.get("category") or local["category"]) if llm else local["category"]
    if category not in CATEGORY_LABELS or local["category"] == "audition":
        category = local["category"]
    canonical_url = item.url
    llm_score = float(llm.get("importance") or 0.0) if llm else 0.0
    final_score = local["local_score"]
    local_news_override = _allow_local_news_override(item, local, llm)
    if llm:
        final_score = round((local["local_score"] * 0.6) + (llm_score * 0.4), 1)
    if local_news_override:
        final_score = max(final_score, local["local_score"])
    keep = bool(final_score >= local["candidate_threshold"] and ((llm_keep and llm_relevant) or local_news_override))
    secondary_tags = (
        [str(tag).strip() for tag in llm.get("secondary_tags", []) if str(tag).strip()]
        if llm
        else local["secondary_tags"]
    )
    mentioned_people = (
        [str(value).strip() for value in llm.get("mentioned_people", []) if str(value).strip()]
        if llm
        else local["mentioned_people"]
    )
    if not mentioned_people:
        mentioned_people = local["mentioned_people"]
    mentioned_works = (
        [str(value).strip() for value in llm.get("mentioned_works", []) if str(value).strip()]
        if llm
        else local["mentioned_works"]
    )
    if not mentioned_works:
        mentioned_works = local["mentioned_works"]
    mentioned_orgs = (
        [str(value).strip() for value in llm.get("mentioned_organizations", []) if str(value).strip()]
        if llm
        else local["mentioned_organizations"]
    )
    if not mentioned_orgs:
        mentioned_orgs = local["mentioned_organizations"]
    duplicate_key = str(llm.get("duplicate_key") or local["duplicate_key"]) if llm else local["duplicate_key"]
    if not duplicate_key:
        duplicate_key = local["duplicate_key"]

    one_line_summary = str(llm.get("one_line_summary") or "").strip() if llm else ""
    if not one_line_summary:
        one_line_summary = local["one_line_summary"]
    watch_point = str(llm.get("watch_point") or "").strip() if llm else ""
    if not watch_point:
        watch_point = local["watch_point"]
    if re.search(r"�|[\x80-\xff]{5,}", one_line_summary):
        one_line_summary = "세부 내용은 원문에서 확인해 주세요."
    if item.metadata.get("headline_only"):
        one_line_summary = "기사 본문을 확인하지 못했습니다. 제목과 원문 링크만 제공합니다."
        watch_point = ""
    deadline = ""
    if category in AUDITION_CATEGORIES:
        deadline = _application_deadline(item)
        category = "audition_open" if _is_open_call(item) else "audition"
        one_line_summary = _audition_summary(item, deadline)
        watch_point = ""
    detail_bullets = _detail_bullets(item, category)

    exclude_reason = ""
    if not keep:
        exclude_reason = str(llm.get("exclude_reason") or "").strip() if llm else ""
        if not exclude_reason:
            exclude_reason = local["exclude_reason"]
    profile_exclusion_reason = _audition_profile_exclusion_reason(item, category)
    if category in AUDITION_CATEGORIES and item.metadata.get("headline_only"):
        keep = False
        exclude_reason = "기사 본문 미확인"
    elif deadline and deadline < local["today"]:
        keep = False
        exclude_reason = "접수 기한 경과"
    elif item.metadata.get("detail_failed") and category in {*AUDITION_CATEGORIES, "support"}:
        keep = False
        exclude_reason = "상세 페이지 확인 실패"
    elif profile_exclusion_reason:
        keep = False
        exclude_reason = profile_exclusion_reason
    elif category not in OUTPUT_CATEGORY_SET:
        keep = False
        if not exclude_reason:
            if category == "people":
                exclude_reason = "배우·인물 동향은 현재 모니터 대상에서 제외"
            else:
                exclude_reason = "현재 모니터 초점과 맞지 않음"

    return TriagedItem(
        source_key=item.source_key,
        source_label=item.source_label,
        site_name=item.site_name,
        source_kind=item.source_kind,
        title=item.title,
        url=item.url,
        canonical_url=canonical_url,
        published_at=item.published_at,
        summary=item.summary,
        body_text=item.body_text,
        attachments=item.attachments,
        external_urls=item.external_urls,
        source_weight=item.source_weight,
        fingerprint=item.fingerprint,
        category=category,
        secondary_tags=secondary_tags,
        keep=keep,
        exclude_reason=exclude_reason,
        duplicate_key=duplicate_key,
        one_line_summary=one_line_summary,
        watch_point=watch_point,
        local_score=local["local_score"],
        llm_score=llm_score,
        final_score=final_score,
        relevance_confidence=float(llm.get("relevance_confidence") or local["relevance_confidence"]) if llm else local["relevance_confidence"],
        mentioned_people=mentioned_people,
        mentioned_works=mentioned_works,
        mentioned_organizations=mentioned_orgs,
        detail_bullets=detail_bullets,
        application_deadline=deadline,
    )


def _allow_local_news_override(
    item: CollectedItem,
    local: dict[str, Any],
    llm: dict[str, Any] | None,
) -> bool:
    if llm is None or item.source_kind != "news_search":
        return False
    if local["keep"] is not True:
        return False
    if local["local_score"] < max(55.0, local["score_threshold"]):
        return False
    if len(_normalize_whitespace(" ".join(value for value in (item.summary, item.body_text) if value))) < 80:
        return False
    if bool(llm.get("keep")) and bool(llm.get("relevant")):
        return False
    return True


def _local_assessment(
    item: CollectedItem,
    config: AppConfig,
    now_utc: datetime,
) -> dict[str, Any]:
    headline_text = item.title
    text = _combined_text(item)
    headline_people = _find_mentions(headline_text, config.tracked_people)
    body_people = _find_mentions(item.body_text, config.tracked_people)
    matched_people = list(dict.fromkeys([*headline_people, *body_people]))
    headline_keywords = _find_mentions(headline_text, config.tracked_keywords)
    body_keywords = _find_mentions(item.body_text, config.tracked_keywords)
    matched_keywords = list(dict.fromkeys([*headline_keywords, *body_keywords]))
    mentioned_works = _extract_work_titles(headline_text) or _extract_work_titles(text)
    mentioned_orgs = _extract_organizations(text, item.site_name)
    secondary_tags = _secondary_tags(headline_text)
    category = _heuristic_category(
        item=item,
        headline_text=headline_text,
        full_text=text,
        headline_people=headline_people,
        matched_people=matched_people,
    )
    watch_point = _watch_point_from_tags(secondary_tags)
    if any(term in headline_text for term in ("마무리", "폐막", "성료", "종료")):
        watch_point = ""
    one_line_summary = _heuristic_summary(item)
    audition_profile = _audition_profile_signals(text)

    age_hours = max((now_utc - item.published_at).total_seconds() / 3600.0, 0.0)
    recency_score = max(0.0, 15.0 - (age_hours * 0.45))
    actionability = 0.0
    if category in {"audition", "support"}:
        actionability += 10.0
        if item.source_kind.startswith("official_"):
            actionability += 3.0
        if "마감임박" in secondary_tags:
            actionability += 3.0
        if item.attachments:
            actionability += 2.5
        if item.external_urls:
            actionability += 2.5
        if any(term in text.lower() for term in ("지원서", "지원 방법", "첨부파일", "forms.gle", "구글폼")):
            actionability += 2.0
    elif "채용" in secondary_tags or category == "company_news":
        actionability += 7.0
    elif category == "works_casting":
        actionability += 6.0

    impact = 0.0
    if "뮤지컬" in headline_text and category == "works_casting":
        impact += 5.0
    if category == "works_casting" and any(t in headline_text for t in ("캐스팅", "개막", "초연", "라인업", "공연 취소")):
        impact += 4.0
    if headline_people:
        impact += min(len(headline_people) * 5.0, 10.0)
    elif matched_people:
        impact += min(len(matched_people) * 1.5, 4.5)
    if matched_people and item.source_kind in {"official_news", "news_search"}:
        impact += 3.0
    if mentioned_works:
        impact += min(len(mentioned_works) * 2.0, 6.0)
    if any(term in text.lower() for term in ("브로드웨이", "웨스트엔드", "국립정동극장", "초연", "30주년", "월드")):
        impact += 4.0

    keyword_boost = min((len(headline_keywords) * 2.0) + (max(0, len(matched_keywords) - len(headline_keywords)) * 1.0), 6.0)
    if item.source_kind == "news_search" and matched_keywords:
        keyword_boost = min(keyword_boost + 2.0, 8.0)
    profile_boost = 0.0
    if category == "audition":
        if "뮤지컬" in headline_text:
            profile_boost += 6.0
        if audition_profile["female_hits"] or _is_open_call(item):
            profile_boost += min(4.5 + max(audition_profile["female_hits"] - 1, 0) * 1.0, 7.0)
        if audition_profile["seoul_hits"]:
            profile_boost += min(3.0 + max(audition_profile["seoul_hits"] - 1, 0) * 0.5, 4.0)
        if audition_profile["structured_hits"]:
            profile_boost += min(audition_profile["structured_hits"] * 0.8, 2.5)
        if audition_profile["non_seoul_hits"] and not audition_profile["seoul_hits"]:
            profile_boost -= 2.5
        if audition_profile["genre_exclude_hits"]:
            profile_boost -= 10.0
    content_richness = min(len(item.body_text) / 700.0, 1.0) * 4.0
    headline_low_signal_hits = _count_hits(headline_text, LOW_SIGNAL_TERMS)
    body_low_signal_hits = max(0, _count_hits(text, LOW_SIGNAL_TERMS) - headline_low_signal_hits)
    low_signal_penalty = min((headline_low_signal_hits * 8.0) + (body_low_signal_hits * 2.0), 18.0)
    if "티켓오픈" in secondary_tags:
        low_signal_penalty = min(24.0, low_signal_penalty + (2.0 if headline_people else 6.0))
    status_penalty = min(_count_hits(headline_text, STATUS_TERMS) * 3.0, 9.0)
    if category == "audition" and _application_deadline(item):
        status_penalty = 0.0

    local_score = round(
        max(
            0.0,
            min(
                100.0,
                22.0
                + item.source_weight
                + recency_score
                + actionability
                + impact
                + keyword_boost
                + profile_boost
                + content_richness
                - low_signal_penalty
                - status_penalty,
            ),
        ),
        1,
    )

    threshold = config.news_score_threshold if item.source_kind == "news_search" else config.score_threshold
    candidate_threshold = max(40.0, threshold - 10.0)
    keep = bool(category in CATEGORY_LABELS and local_score >= candidate_threshold)
    exclude_reason = ""
    profile_exclusion_reason = _audition_profile_exclusion_reason(item, category)
    if category == "people":
        keep = False
        exclude_reason = "배우·인물 동향은 현재 모니터 대상에서 제외"
    elif profile_exclusion_reason:
        keep = False
        exclude_reason = profile_exclusion_reason
    elif category == "company_news" and not (headline_keywords or headline_people or mentioned_works):
        keep = False
        exclude_reason = "산업 관련성이 약함"
    elif "티켓오픈" in secondary_tags and local_score < config.score_threshold and not headline_people:
        keep = False
        exclude_reason = "티켓 오픈 단순 공지"
    elif not keep:
        exclude_reason = "로컬 기준 점수 미달"

    relevance_confidence = round(min(1.0, 0.35 + (local_score / 100.0) * 0.65), 2)
    return {
        "category": category,
        "today": now_utc.astimezone(config.timezone).date().isoformat(),
        "secondary_tags": secondary_tags,
        "mentioned_people": matched_people,
        "mentioned_works": mentioned_works,
        "mentioned_organizations": mentioned_orgs,
        "watch_point": watch_point,
        "one_line_summary": one_line_summary,
        "local_score": local_score,
        "score_threshold": threshold,
        "candidate_threshold": candidate_threshold,
        "keep": keep,
        "exclude_reason": exclude_reason,
        "relevance_confidence": relevance_confidence,
        "duplicate_key": _duplicate_key_fallback(item.title, category, matched_people, mentioned_works, secondary_tags),
    }


def _call_order(item: TriagedItem) -> tuple:
    return ("뮤지컬" not in item.title, item.application_deadline or "9999", -item.final_score)


def _review_calls(items: list[TriagedItem]) -> list[TriagedItem]:
    return sorted([
        item for item in items
        if item.category in AUDITION_CATEGORIES and item.exclude_reason == UNCONFIRMED_ROLE
        and ("뮤지컬" in item.title or item.source_key in {"kmusical", "emk_audition", "od_notice", "snco_audition"})
    ], key=_call_order)


def _select_items(config: AppConfig, triaged_items: list[TriagedItem]) -> list[TriagedItem]:
    strict_candidates = [
        item for item in triaged_items
        if item.keep and item.category in OUTPUT_CATEGORY_SET
        and (item.category in AUDITION_CATEGORIES or item.final_score >= config.score_threshold)
    ]
    strict_candidates.sort(key=lambda item: (
        0 if item.category in AUDITION_CATEGORIES else 1,
        _call_order(item) if item.category in AUDITION_CATEGORIES else (-item.final_score, -item.published_at.timestamp()),
    ))
    unique = {}
    for item in strict_candidates:
        unique.setdefault(item.duplicate_key, item)
    strict_candidates = list(unique.values())

    by_category = {key: [] for key in OUTPUT_CATEGORY_ORDER}
    for item in strict_candidates:
        by_category.setdefault(item.category, []).append(item)

    selected: list[TriagedItem] = []
    selected_ids: set[str] = set()

    for category in OUTPUT_CATEGORY_ORDER:
        category_items = by_category.get(category, [])
        if not category_items:
            continue
        item = category_items[0]
        selected.append(item)
        selected_ids.add(item.fingerprint)
        if len(selected) >= config.max_total_items:
            return selected

    for item in strict_candidates:
        if item.fingerprint in selected_ids:
            continue
        category_items = [selected_item for selected_item in selected if selected_item.category == item.category]
        if item.category not in AUDITION_CATEGORIES and len(category_items) >= config.max_items_per_category:
            continue
        selected.append(item)
        selected_ids.add(item.fingerprint)
        if len(selected) >= config.max_total_items:
            break

    if selected:
        return sorted(selected, key=lambda item: OUTPUT_CATEGORY_ORDER.index(item.category))

    fallback_threshold = max(45.0, config.score_threshold - 8.0)
    fallback_candidates = [
        item
        for item in triaged_items
        if item.keep
        and item.final_score >= fallback_threshold
        and item.category in {"audition", "support", "works_casting", "company_news"}
        and ("티켓오픈" not in item.secondary_tags or bool(item.mentioned_people))
    ]
    fallback_candidates.sort(
        key=lambda item: (
            item.category in {"audition", "support"},
            bool(item.external_urls or item.attachments),
            bool(item.mentioned_people),
            item.final_score,
            item.published_at,
        ),
        reverse=True,
    )

    fallback_selected: list[TriagedItem] = []
    category_counts: dict[str, int] = {}
    for item in fallback_candidates:
        category_count = category_counts.get(item.category, 0)
        if category_count >= min(2, config.max_items_per_category):
            continue
        if item.watch_point:
            if "원문 확인" not in item.watch_point:
                item.watch_point = f"{item.watch_point}; 원문 확인 권장"
        else:
            item.watch_point = "원문 확인 권장"
        fallback_selected.append(item)
        category_counts[item.category] = category_count + 1
        if len(fallback_selected) >= min(3, config.max_total_items):
            break

    return sorted(fallback_selected, key=lambda item: (OUTPUT_CATEGORY_ORDER.index(item.category), -item.final_score))


def _news_topic(item: TriagedItem) -> str:
    headline = item.title.replace(" ", "")
    for label, terms in (
        ("캐스팅·변경", ("캐스팅", "합류", "출연", "교체", "취소", "하차")),
        ("해외·투어", ("해외진출", "수출", "내한", "투어", "순회", "라이선스")),
        ("개발·제작", ("쇼케이스", "리딩", "낭독", "개발", "공동제작", "라인업", "무대화")),
        ("시장·관객", ("관객", "매출", "흥행", "예매", "매진", "돌파", "시장", "1000번")),
        ("공연 일정", ("개막", "초연", "재연", "시즌", "공연연장", "폐막", "마무리")),
    ):
        if any(term in headline for term in terms):
            return label
    return "작품 소식" if item.category == "works_casting" else item.category_label


def _select_news_items(config: AppConfig, triaged_items: list[TriagedItem]) -> list[TriagedItem]:
    candidates = [
        item for item in triaged_items
        if item.keep and item.category in OUTPUT_CATEGORY_SET
        and item.category not in AUDITION_CATEGORIES
        and ("티켓오픈" not in item.secondary_tags or bool(item.mentioned_people))
    ]
    strict = [item for item in candidates if item.final_score >= config.news_score_threshold]
    candidates = strict or [item for item in candidates if item.final_score >= max(44.0, config.news_score_threshold - 4)]
    candidates.sort(key=lambda item: (
        _news_topic(item) not in {"작품 소식", item.category_label},
        bool(item.body_text), item.final_score, item.published_at,
    ), reverse=True)
    selected = []
    topics = set()
    works = set()
    urls = set()
    for musical_only in (True, False):
        pool = [item for item in candidates if ("뮤지컬" in item.title) == musical_only]
        for distinct_topics in (True, False):
            for item in pool:
                if len(selected) >= config.max_news_items:
                    return selected
                topic = _news_topic(item)
                if item.canonical_url in urls or (distinct_topics and topic in topics):
                    continue
                titles = set(_extract_work_titles(item.title))
                if titles & works:
                    continue
                selected.append(item)
                topics.add(topic)
                works.update(titles)
                urls.add(item.canonical_url)
    return selected


def _build_sections(items: list[TriagedItem]) -> list[DigestSection]:
    sections: list[DigestSection] = []
    for category in OUTPUT_CATEGORY_ORDER:
        category_items = [item for item in items if item.category == category]
        if not category_items:
            continue
        if category in AUDITION_CATEGORIES:
            category_items.sort(key=_call_order)
        else:
            category_items.sort(key=lambda item: (item.final_score, item.published_at), reverse=True)
        sections.append(
            DigestSection(
                key=category,
                label=CATEGORY_LABELS[category],
                items=category_items,
            )
        )
    return sections


def _build_digest(
    config: AppConfig,
    sections: list[DigestSection],
    news_items: list[TriagedItem],
    now_utc: datetime,
    source_errors: dict[str, str],
    review_items: list[TriagedItem],
) -> DigestRun:
    local_now = now_utc.astimezone(config.timezone)
    title = f"{local_now:%Y-%m-%d} 뮤지컬 오디션과 업계 소식"
    count = sum(len(section.items) for section in sections if section.key in AUDITION_CATEGORIES)
    others = sum(len(section.items) for section in sections) - count
    intro = f"오디션 {count}건 · 자격 확인 {len(review_items)}건 · 업계 뉴스 {len(news_items)}건 · 공지 {others}건"
    if not count and "otr_audition" in source_errors:
        intro = intro.replace("오디션 0건", "오디션 집계 불완전")
    if source_errors:
        intro += " (일부 수집 실패)"
    return DigestRun(
        title=title,
        intro=intro,
        sections=sections,
        news_items=news_items,
        review_items=review_items,
        generated_at=now_utc,
    )


def _display_sections(digest: DigestRun) -> list[DigestSection]:
    sections = [section for section in digest.sections if section.key in AUDITION_CATEGORIES]
    if digest.review_items:
        sections.append(DigestSection("review", "여성 배역 미확인 · 원문 확인", digest.review_items))
    if digest.news_items:
        sections.append(DigestSection("news", "뮤지컬·공연계 흐름", digest.news_items))
    sections.extend(section for section in digest.sections if section.key not in AUDITION_CATEGORIES)
    return sections


def _display_title(item: TriagedItem, section: str) -> str:
    return f"[{_news_topic(item)}] {item.title}" if section == "news" else item.title


def _render_message_digest(
    digest: DigestRun,
    timezone: ZoneInfo,
    source_errors: dict[str, str],
) -> str:
    lines = [f"# {digest.title}", "", digest.intro, ""]
    for section in _display_sections(digest):
        lines.append(f"## {section.label}")
        for item in section.items:
            lines.append(f"- **{_display_title(item, section.key)}**")
            lines.append(f"  {item.one_line_summary}")
            if section.key != "review":
                for bullet in item.detail_bullets:
                    lines.append(f"  - {bullet}")
                if item.watch_point and section.key != "news":
                    lines.append(f"  체크: {item.watch_point}")
                lines.append(f"  출처: {item.site_name} | {item.published_at.astimezone(timezone):%Y-%m-%d}")
            lines.extend((f"  링크: {item.canonical_url}", ""))
    if source_errors:
        lines.append("## 수집 상태")
        for key in sorted(source_errors):
            if key == "otr_audition":
                lines.extend(["- OTR 오디션 목록 미확인 · 직접 확인해 주세요.", "  링크: https://otr.co.kr/audition/"])
            elif key == "kmusical":
                lines.extend(["- 한국뮤지컬협회 목록 미확인", "  링크: https://kmusical.kr/community/associations/recruit"])
            else:
                lines.append(f"- {key}: 수집 실패")
    return "\n".join(lines).strip() + "\n"


def _render_summary(
    *,
    config: AppConfig,
    start_utc: datetime,
    end_utc: datetime,
    raw_items: list[CollectedItem],
    triaged_items: list[TriagedItem],
    selected_items: list[TriagedItem],
    news_raw_items: list[CollectedItem],
    news_triaged_items: list[TriagedItem],
    news_selected_items: list[TriagedItem],
    sections: list[DigestSection],
    source_errors: dict[str, str],
    telegram_metadata: dict[str, Any],
    triage_stats: dict[str, int],
    run_dir: Path,
) -> str:
    lines = [
        f"# {end_utc.astimezone(config.timezone).strftime('%Y-%m-%d')} 한국 뮤지컬/공연예술 모니터",
        "",
        f"- 실행 디렉터리: `{run_dir}`",
        f"- 시간 범위(UTC): `{start_utc.isoformat()}` ~ `{end_utc.isoformat()}`",
        f"- Gemini 설정 여부: {config.llm_enabled}",
        f"- 분류 방식 및 건수: Gemini {triage_stats.get('gemini', 0)}건, 로컬 {triage_stats.get('local', 0)}건",
        f"- 본문 미확인 뉴스: {sum(bool(i.metadata.get('headline_only')) for i in news_raw_items)}건",
        f"- 텔레그램 전송: `{telegram_metadata.get('sent', False)}`",
        f"- 게시판 수집: `{len(raw_items)}`",
        f"- 게시판 분류: `{len(triaged_items)}`",
        f"- 오디션·공지 선별: `{len(selected_items)}`",
        f"- 뉴스 수집: `{len(news_raw_items)}`",
        f"- 뉴스 분류: `{len(news_triaged_items)}`",
        f"- 업계 뉴스 선별: `{len(news_selected_items)}`",
        "",
        "## 오디션·공지 현황",
    ]
    for section in sections:
        lines.append(f"- {section.label}: {len(section.items)}건")
    if not sections:
        lines.append("- 선별된 항목 없음")

    lines.append("")
    lines.append("## 뮤지컬·공연계 흐름")
    if news_selected_items:
        for item in news_selected_items:
            lines.append(f"- {_news_topic(item)}: {item.title}")
    else:
        lines.append("- 선별된 뉴스 없음")

    lines.append("")
    pending = _review_calls(triaged_items)
    if pending:
        lines.append("## 여성 배역 미확인 · 원문 확인 목록")
        lines.extend(f"- {html.escape(item.title)} — {item.url}" for item in pending)
        lines.append("")
    lines.append("## 수집 오류")
    if source_errors:
        for key, message in source_errors.items():
            lines.append(f"- {key}: {message}")
    else:
        lines.append("- 없음")

    lines.append("")
    lines.append("## 산출물")
    for filename in (
        "raw_items.json",
        "triaged_items.json",
        "selected_items.json",
        "news_raw_items.json",
        "news_triaged_items.json",
        "news_selected_items.json",
        "digest.json",
        "message_digest.md",
        "summary.md",
        "index.html",
        "run_metadata.json",
    ):
        lines.append(f"- `{filename}`")
    return "\n".join(lines).strip() + "\n"


def _detail_bullets(item: CollectedItem, category: str) -> list[str]:
    if category not in AUDITION_CATEGORIES:
        return []
    return _audition_detail_bullets(item)


def _audition_profile_signals(text: str) -> dict[str, int]:
    text = re.sub(r"참여자|기여자|수여자|남녀노소", "", text)
    text = re.sub(r"[\s·,./&ㆍ]+", "", text)
    text = re.sub(r"(?:어린이|청소년)(?:관객|대상공연|대상뮤지컬|대상연극)", "", text)
    return {
        "child_hits": _count_hits(text, CHILD_ROLE_EXCLUDE_TERMS),
        "female_hits": _count_hits(text, FEMALE_ROLE_PRIORITY_TERMS) + bool(
            re.search(r"여(?:\d+명|배역)|성별[:：]?여(?:성|$)", text)
        ),
        "male_hits": _count_hits(text, MALE_ROLE_EXCLUDE_TERMS) + bool(
            re.search(r"남(?:\d+명|배역|주인공|앙상블)|성별(?:제한없|불문)|남[및과]여", text)
        ),
        "seoul_hits": _count_hits(text, SEOUL_PRIORITY_TERMS),
        "non_seoul_hits": _count_hits(text, NON_SEOUL_LOCATION_TERMS),
        "structured_hits": _count_hits(text, AUDITION_STRUCTURED_DETAIL_TERMS),
        "genre_exclude_hits": _count_hits(text, AUDITION_GENRE_EXCLUDE_TERMS),
    }


def _application_deadline(item: CollectedItem) -> str:
    # Only explicit application deadlines, never the performance or rehearsal date.
    for text in (item.body_text, item.title, item.summary):
        match = re.search(
            r"(?:접수|신청|지원|서류)\s*(?:마감(?:일|날짜)?|기간[^~∼]{0,35}[~∼])\s*[\]:：\-]?\s*"
            r"(20\d{2})\s*[년./-]\s*(\d{1,2})\s*[월./-]\s*(\d{1,2})(?!\d)", text,
        )
        if match:
            try:
                return date(*map(int, match.groups())).isoformat()
            except ValueError:
                continue
    return ""


def _is_open_call(item: CollectedItem) -> bool:
    text = re.sub(r"[\s·,./&ㆍ]+", "", f"{item.title} {item.body_text} {item.summary}").replace("남녀노소", "")
    return bool(re.search(
        r"남[1-9]\d*명?여[1-9]\d*|여[1-9]\d*명?남[1-9]\d*|남녀|남여|남[및과]여|성별[:：]?(?:무관|제한없|불문)|젠더프리|"
        r"남(?:성|자|배우|\d+명)(?:및|과)?여(?:성|자|배우|\d+명)|"
        r"여(?:성|자|배우|\d+명)(?:및|와)?남(?:성|자|배우|\d+명)", text,
    ) or (re.search(r"여(?:성|자|배우|\d+명)", item.title) and re.search(r"남(?:성|자|배우|\d+명)", item.title)))


def _audition_profile_exclusion_reason(item: CollectedItem, category: str) -> str:
    if category not in AUDITION_CATEGORIES:
        return ""
    title = re.sub(r"\s+", "", item.title)
    if re.search(r"합격자|결과발표|최종결과|마감안내|접수종료|모집완료|마감되었습니다|\(마감\)|\[마감\]", title):
        return "결과 발표 또는 마감 공지"
    text = " ".join([item.title, item.summary, item.body_text])
    profile = _audition_profile_signals(text)
    if item.source_kind == "news_search" and not re.search(
        r"모집|공모|공고|접수|오디션(?:실시|개최|진행)|캐스팅콜", title
    ):
        return "모집 여부가 확인되지 않은 오디션 보도"
    if profile["genre_exclude_hits"]:
        return "K-pop·댄스팀·모델 계열 모집은 현재 모니터 대상에서 제외"
    if re.search(r"남성만|남자만|남성전용|남자배우만|남성배우만|남자배우단독", re.sub(r"\s+", "", text)):
        return "남성 전용 모집"
    adult = re.search(r"성인\s*(?:남녀|남여|여성|여자|여배우|배우|앙상블)|만\s*(?:1[89]|[2-5]\d)\s*세\s*이상", text)
    if re.search(r"아역만|아역전용|아역배우만|미성년자만|청소년만", title):
        return "아역·청소년 전용 모집"
    if profile["child_hits"] and not adult:
        return "아역·청소년 대상 오디션은 현재 모니터 대상에서 제외"
    if _is_open_call(item):
        return ""
    if profile["male_hits"]:
        return "남성 배역 모집 또는 여성 배역 미확인"
    if not profile["female_hits"]:
        return UNCONFIRMED_ROLE
    return ""


def _audition_summary(item: CollectedItem, deadline: str) -> str:
    parts = [f"접수 마감 {deadline}" if deadline else "접수 기한은 원문 확인"]
    pay = re.search(r"출연료\s*[:：]?\s*([^\n]{2,65}?)(?:\.(?:\s|$)|\s+\d+\.\s|$)", item.body_text)
    if pay:
        parts.append(f"출연료 {pay.group(1).strip()}")
    return " · ".join(parts)


def _audition_detail_bullets(item: CollectedItem) -> list[str]:
    text = _normalize_whitespace(item.body_text or item.summary)
    details = []
    for label, pattern in (
        ("지원 조건", r"(?:지원|응시)\s*자격|모집\s*대상|지원\s*분야"),
        ("오디션 장소", r"오디션\s*장소"),
        ("공연 지역", r"공연\s*지역"),
        ("준비", r"오디션\s*내용|실기\s*과제|준비\s*사항|제출\s*서류"),
    ):
        match = re.search(
            rf"(?:{pattern})\s*[:：\]ㅡ●\- ]+\s*(.{{3,100}}?)(?=\s+(?:- |[0-9]+\. |제출 기간|●|\* )|[.]\s|$)", text,
        )
        if match:
            details.append(f"{label}: {match.group(1).strip()}")
    email = re.search(r"(?:접수|제출|지원|이메일|메일주소)[^@]{0,42}?(" + EMAIL_PATTERN.pattern + ")", text)
    if email:
        details.append(f"접수 이메일: {email.group(1)}")
    elif any("forms.gle/" in url or "docs.google.com/forms/" in url for url in item.external_urls):
        details.append("접수: 원문에 구글폼 링크 있음")
    if not any(detail.startswith(("접수:", "접수 이메일:")) for detail in details):
        details.append("접수 방법은 원문에서 확인하세요.")
    return details


def _combined_text(item: CollectedItem) -> str:
    return " ".join(
        value
        for value in (
            item.title,
            item.summary,
            item.body_text,
            " ".join(item.attachments),
            " ".join(item.external_urls),
        )
        if value
    )


def _find_mentions(text: str, values: tuple[str, ...]) -> list[str]:
    lowered = text.lower().replace(" ", "")
    matches = [value for value in values if value.lower().replace(" ", "") in lowered]
    return list(dict.fromkeys(matches))


def _extract_work_titles(text: str) -> list[str]:
    titles = re.findall(r"<([^<>]{1,40})>", text)
    titles.extend(re.findall(r"[‘“「『《〈]([^’”」』》〉]{2,40})[’”」』》〉]", text))
    titles.extend(re.findall(r"(?<![0-9A-Za-z])['\"]([^'\"]{2,40})['\"]", text))
    cleaned = [_normalize_whitespace(title) for title in titles if title.strip()]
    filtered = [
        title
        for title in cleaned
        if len(title) >= 2 and title not in GENERIC_WORK_TITLES and not title.endswith("정보")
    ]
    return list(dict.fromkeys(filtered))[:6]


def _extract_organizations(text: str, site_name: str) -> list[str]:
    lowered = text.lower()
    matches = [value for value in ORGANIZATION_TERMS if value.lower() in lowered]
    canonical = [site_name]
    canonical.extend(matches)
    return list(dict.fromkeys(_normalize_whitespace(value) for value in canonical if value))


def _secondary_tags(text: str) -> list[str]:
    tags: list[str] = []
    lowered = text.lower()
    rules = (
        ("마감", "마감임박"),
        ("합격", "합격발표"),
        ("티켓오픈", "티켓오픈"),
        ("티켓 오픈", "티켓오픈"),
        ("캐스팅변경", "캐스팅변경"),
        ("채용", "채용"),
        ("개막", "공연개막"),
        ("초연", "공연개막"),
        ("프리뷰", "공연개막"),
        ("인터뷰", "인터뷰"),
        ("수상", "수상"),
    )
    for needle, tag in rules:
        if needle in lowered:
            tags.append(tag)
    return list(dict.fromkeys(tags))


def _watch_point_from_tags(tags: list[str]) -> str:
    if "마감임박" in tags:
        return "마감 일정과 제출 요건 확인 필요"
    if "합격발표" in tags:
        return "후속 일정과 개별 안내 여부 확인 필요"
    if "채용" in tags:
        return "지원 자격과 마감 시점 확인 필요"
    if "캐스팅변경" in tags:
        return "공연 일정과 변경 배역 확인 필요"
    if "티켓오픈" in tags:
        return "오픈 일정과 캐스팅 공지 함께 확인 필요"
    if "공연개막" in tags:
        return "개막 일정과 주요 캐스팅 확인 필요"
    return ""


def _heuristic_category(
    *,
    item: CollectedItem,
    headline_text: str,
    full_text: str,
    headline_people: list[str],
    matched_people: list[str],
) -> str:
    headline_lower = headline_text.lower()
    full_lower = full_text.lower()
    compact = headline_lower.replace(" ", "")
    if item.source_key in {"otr_audition", "kmusical"}:
        return "audition"
    if re.search(r"(배우|단원|앙상블|출연자|배역|스윙|언더스터디)(?:을|를)?(?:추가)?모집|캐스팅콜|오디션(?:공고|모집|접수)", compact):
        return "audition"
    if item.source_key == "otr_support":
        return "support"
    if any(term in compact for term in ("업무협약", "파트너십", "채용", "인턴모집")):
        return "company_news"
    if "오디션" in compact and any(term in compact for term in ("탈락", "이야기")) and "연극" in compact:
        return "works_casting"
    headline_has_support = any(term in compact for term in SUPPORT_TERMS)
    if headline_has_support and any(term in compact for term in ("힘입어", "선정작", "통해제작")):
        return "works_casting"
    headline_has_audition = any(term.lower() in headline_lower for term in AUDITION_TERMS)
    headline_has_works = any(term.lower() in headline_lower for term in WORKS_TERMS)
    headline_has_people_terms = any(term.lower() in headline_lower for term in PEOPLE_TERMS)
    full_has_support = any(term.lower() in full_lower for term in SUPPORT_TERMS)
    full_has_audition = any(term.lower() in full_lower for term in AUDITION_TERMS)
    full_has_works = any(term.lower() in full_lower for term in WORKS_TERMS)
    full_has_people_terms = any(term.lower() in full_lower for term in PEOPLE_TERMS)

    if headline_has_support:
        if any(term in compact for term in ("공모", "모집", "접수", "지원사업", "지원확대", "지원예산")):
            return "support"
        if item.source_kind == "news_search" and not headline_has_works:
            return "company_news"
        return "works_casting" if headline_has_works else "support"
    if headline_has_works and not headline_has_audition:
        return "works_casting"
    if item.source_kind == "official_audition" and (headline_has_audition or full_has_audition):
        return "audition"
    if headline_has_audition:
        return "audition"
    if headline_people and headline_has_people_terms:
        return "people"
    if item.source_kind == "news_search":
        if any(term in compact for term in ("뮤지컬", "연극", "오페라")):
            return "works_casting"
        return "company_news"
    if full_has_support:
        return "support"
    if matched_people and (headline_has_people_terms or full_has_people_terms):
        return "people"
    if full_has_audition and item.source_kind in {"official_audition", "community_board"}:
        return "audition"
    if full_has_works or ("뮤지컬" in headline_text and _extract_work_titles(headline_text)):
        return "works_casting"
    if matched_people:
        return "people"
    return "company_news"


def _heuristic_summary(item: CollectedItem) -> str:
    title = _normalize_whitespace(item.title)
    compact_title = title.replace(" ", "")
    title_work_titles = _extract_work_titles(title)
    if item.source_key == "otr_support":
        details = re.findall(
            r"(?:신청\s*기간|접수\s*기간|참가\s*자격|지원\s*대상)\s*[:：]?\s*(?:1\)\s*)?.{5,110}?(?=\s+-\s|\s+2\)|$)",
            item.body_text,
        )
        if details:
            return " / ".join(details[:2])
    if item.source_kind in {"news_search", "official_news"}:
        sentences = []
        for value in (item.summary, item.body_text):
            cleaned = _normalize_whitespace(value)
            for line in re.split(r"(?<=다\.)\s*|(?<=[!?])\s+", cleaned, maxsplit=7)[:7]:
                line = re.sub(r"^(?:【[^】]{1,60}】|\|[^|]{1,60}기자\s*\|)\s*", "", line)
                if not (20 <= len(line) <= 135 and line.endswith("다.")):
                    continue
                if line.startswith(title) or line.endswith(("관련 보도다.", "선보이고 있다.")):
                    continue
                if re.search(r"�|[\x80-\xff]{5,}|좌측부터|왼쪽부터|기자입니다|사진[=：:]|전체기사|https?://|\|", line):
                    continue
                score = sum(term in line for term in ("캐스팅", "라인업", "초연", "개막", "배우", "예매", "공연", "뮤지컬"))
                score += bool(re.search(r"\d+(?:월|일|편|회|위|명|만|억)", line))
                if any(term in title for term in ("캐스팅", "합류", "출연", "복귀")):
                    score += 5 * bool(re.search(r"역에|캐스팅|출연|합류|복귀", line))
                if any(term in line for term in ("작품은", "이야기를 그린다", "사진=", "..", "[기자]")):
                    continue
                score += 2 * ("라인업" in line or "예매" in line and "예매" in title)
                score += 2 * ("내한" in line and "내한" in title)
                sentences.append((score, line))
        if sentences:
            return max(sentences, key=lambda pair: pair[0])[1]
        return "세부 내용은 원문에서 확인해 주세요."
    if "티켓오픈" in compact_title:
        if title_work_titles:
            return f"{title_work_titles[0]} 티켓 오픈 일정과 공연 기본 정보를 담은 공식 공지입니다."
        return "티켓 오픈 일정과 공연 기본 정보를 담은 공식 공지입니다."
    if "개막" in compact_title or "초연" in compact_title or "프리뷰" in compact_title:
        if title_work_titles:
            return f"{title_work_titles[0]}의 개막 일정이나 주요 캐스팅 변화를 담은 공지입니다."
        return "개막 일정이나 주요 캐스팅 변화를 담은 공지입니다."
    candidates = [item.summary, item.body_text]
    for candidate in candidates:
        cleaned = _normalize_whitespace(candidate)
        cleaned = re.sub(r"^[※•*\-]+\s*", "", cleaned)
        if cleaned.startswith("제목 ") or ("카테고리" in cleaned and "작성자" in cleaned):
            if any(term in compact_title for term in ("모집", "구인", "채용")):
                return f"{title} 관련 지원 정보를 담은 모집 공고입니다."
            return _first_sentence(title)
        if len(cleaned) >= 24 and cleaned.count(" - ") < 3 and cleaned.count("|") < 3:
            return _first_sentence(cleaned)
    return _first_sentence(item.title)


def _duplicate_key_fallback(
    title: str,
    category: str,
    mentioned_people: list[str],
    mentioned_works: list[str],
    secondary_tags: list[str],
) -> str:
    parts = [category]
    if mentioned_works:
        parts.append(mentioned_works[0].lower())
    if category in {*AUDITION_CATEGORIES, "support"}:
        parts.append(re.sub(r"[^0-9a-z가-힣]+", "", title.lower())[:80])
    if mentioned_people:
        parts.append(mentioned_people[0].lower())
    title_key = re.sub(r"[^0-9a-z가-힣]+", "-", title.lower()).strip("-")
    if title_key and len(parts) == 1:
        parts.append(title_key[:64])
    if secondary_tags:
        parts.append(secondary_tags[0].lower())
    return "|".join(parts)


def _count_hits(text: str, terms: tuple[str, ...]) -> int:
    lowered = text.lower()
    return sum(1 for term in terms if term.lower() in lowered)


def _first_sentence(text: str) -> str:
    cleaned = _normalize_whitespace(text)
    match = re.match(r"(.+?[.!?])(?:\s|$)", cleaned)
    if match:
        return match.group(1)
    if len(cleaned) <= 220:
        return cleaned
    return cleaned[:219].rstrip() + "…"


def _normalize_whitespace(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def _public_links(config: AppConfig, run_dir: Path) -> dict[str, str] | None:
    base_url = (config.public_archive_base_url or "").strip()
    if not base_url:
        return None

    base = base_url.rstrip("/") + "/"
    run_prefix = f"{run_dir.name}/"
    return {
        "archive": urljoin(base, f"{run_prefix}index.html"),
        "summary": urljoin(base, f"{run_prefix}summary.md"),
        "digest": urljoin(base, f"{run_prefix}message_digest.md"),
    }


def _write_run_archive_page(run_dir: Path, digest: DigestRun, timezone: ZoneInfo) -> None:
    sections: list[str] = [
        "<!doctype html>",
        "<html lang='ko'>",
        "<head>",
        "<meta charset='utf-8'>",
        f"<title>{html.escape(digest.title)}</title>",
        "<meta name='viewport' content='width=device-width, initial-scale=1'>",
        "<style>",
        "body{font-family:Segoe UI,Apple SD Gothic Neo,sans-serif;max-width:960px;margin:40px auto;padding:0 20px;line-height:1.6;background:#f7f8fb;color:#101828;}",
        "main{background:#fff;border:1px solid #e4e7ec;border-radius:18px;padding:28px 32px;box-shadow:0 10px 30px rgba(16,24,40,.06);}",
        "h1,h2{margin-top:0;}",
        ".story{border-top:1px solid #eaecf0;padding-top:16px;margin-top:16px;}",
        ".detail-list{margin:8px 0 0 0;padding-left:18px;color:#344054;}",
        ".detail-list li{margin:4px 0;}",
        "a{color:#1d4ed8;text-decoration:none;}",
        "</style>",
        "</head>",
        "<body><main>",
        f"<h1>{html.escape(digest.title)}</h1>",
        "<p>" + html.escape(digest.intro).replace("\n", "<br>") + "</p>",
        "<p><a href='summary.md'>summary.md</a> | <a href='message_digest.md'>message_digest.md</a> | <a href='selected_items.json'>selected_items.json</a></p>",
    ]

    for section in _display_sections(digest):
        sections.append(f"<section class='story'><h2>{html.escape(section.label)}</h2><ul>")
        for item in section.items:
            sections.append("<li>")
            sections.append(f"<strong><a href='{html.escape(item.canonical_url)}'>{html.escape(_display_title(item, section.key))}</a></strong><br>")
            sections.append(f"{html.escape(item.one_line_summary)}<br>")
            if item.watch_point and section.key not in {"news", "review"}:
                sections.append(f"체크: {html.escape(item.watch_point)}<br>")
            if item.detail_bullets and section.key != "review":
                sections.append("<ul class='detail-list'>")
                for bullet in item.detail_bullets:
                    sections.append(f"<li>{html.escape(bullet)}</li>")
                sections.append("</ul>")
            meta = f"{item.site_name} | {item.published_at.astimezone(timezone).strftime('%Y-%m-%d')}"
            sections.append(f"<small>{html.escape(meta)}</small>")
            sections.append("</li>")
        sections.append("</ul></section>")

    sections.append("</main></body></html>")
    _write_text(run_dir / "index.html", "\n".join(sections))


def _write_archive_index(output_dir: Path, limit: int) -> None:
    run_dirs = sorted(
        [path for path in output_dir.iterdir() if (path / "index.html").is_file() and re.fullmatch(r"\d{8}-\d{6}", path.name)],
        key=lambda path: path.name,
        reverse=True,
    )[:limit]
    sections = [
        "<!doctype html>",
        "<html lang='ko'>",
        "<head><meta charset='utf-8'><title>Performing Arts Monitor Archive</title>",
        "<meta name='viewport' content='width=device-width, initial-scale=1'>",
        "<style>body{font-family:Segoe UI,Apple SD Gothic Neo,sans-serif;max-width:960px;margin:40px auto;padding:0 20px;background:#f7f8fb;color:#101828;}main{background:#fff;border:1px solid #e4e7ec;border-radius:18px;padding:28px 32px;}li{margin:12px 0;}a{color:#1d4ed8;text-decoration:none;}</style>",
        "</head><body><main><h1>Performing Arts Monitor Archive</h1><ul>",
    ]
    for run_dir in run_dirs:
        summary_path = run_dir / "summary.md"
        title = run_dir.name
        try:
            first_line = summary_path.read_text(encoding="utf-8").partition("\n")[0].removeprefix("# ").strip()
            title = first_line or title
        except (OSError, UnicodeDecodeError):
            pass
        sections.append(
            f"<li><a href='{html.escape(run_dir.name)}/index.html'>{html.escape(title)}</a> <small>({html.escape(run_dir.name)})</small></li>"
        )
    sections.append("</ul></main></body></html>")
    _write_text(output_dir / "index.html", "\n".join(sections))


def _write_json(path: Path, payload: Any) -> None:
    _write_text(path, json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False))


def _write_text(path: Path, text: str) -> None:
    # Publish only a fully written file, even if a run stops during a write.
    temp = NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False)
    try:
        with temp:
            temp.write(text)
        Path(temp.name).replace(path)
    finally:
        Path(temp.name).unlink(missing_ok=True)
