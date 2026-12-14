from __future__ import annotations

import html
import json
import re
from datetime import UTC, datetime, timedelta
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
SOFT_SOURCE_ERROR_KEYS = {
    "od_notice",
    "od_news",
}
OUTPUT_CATEGORY_ORDER = (
    "audition",
    "support",
    "works_casting",
    "company_news",
)
OUTPUT_CATEGORY_SET = set(OUTPUT_CATEGORY_ORDER)
UNCONFIRMED_ROLE = "여성 배역·여성 모집 신호가 없는 오디션은 현재 모니터 대상에서 제외"
AUDITION_WHEN_HINTS = (
    "접수",
    "지원",
    "마감",
    "오디션",
    "일정",
    "서류",
    "실기",
    "합격",
    "발표",
)
AUDITION_WHERE_HINTS = (
    "장소",
    "오디션 장소",
    "접수처",
    "접수 링크",
    "지원 링크",
    "구글폼",
    "온라인",
    "이메일",
    "연습실",
    "스튜디오",
    "센터",
    "극장",
    "아트홀",
)
AUDITION_CONDITION_HINTS = (
    "지원 자격",
    "지원자격",
    "응시 자격",
    "응시자격",
    "모집 부문",
    "모집부문",
    "모집 배역",
    "모집배역",
    "제출",
    "준비",
    "필수",
    "경력",
    "연령",
    "나이",
    "성별",
    "보컬",
    "댄스",
    "연기",
    "프로필",
    "자유곡",
    "지정곡",
    "지정대사",
    "영상 제출",
)
DATE_PATTERN = re.compile(
    r"(?:\d{4}[./-]\s*\d{1,2}[./-]\s*\d{1,2}(?:\([^)]{0,8}\))?(?:\s*(?:오전|오후)?\s*\d{1,2}:\d{2})?"
    r"|\d{1,2}월\s*\d{1,2}일(?:\([^)]{0,8}\))?(?:\s*(?:오전|오후)?\s*\d{1,2}:\d{2})?"
    r"|\d{1,2}/\d{1,2}(?:\s*(?:오전|오후)?\s*\d{1,2}:\d{2})?)"
)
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


def run_pipeline(config: AppConfig) -> Path:
    now_utc = datetime.now(tz=UTC)
    start_utc = config.collection_window_start(now_utc)
    run_dir = config.output_dir / now_utc.strftime("%Y%m%d-%H%M%S")
    run_dir.mkdir(parents=True, exist_ok=True)

    raw_items, source_errors = collect_items(config=config, start_utc=start_utc, now=now_utc)
    triage_stats: dict[str, int] = {}
    triaged_items = _triage_items(config, raw_items, now_utc, triage_stats)
    selected_items = _select_items(config, triaged_items)
    sections = _build_sections(selected_items)

    news_raw_items: list[CollectedItem] = []
    try:
        news_raw_items = collect_keyword_news(config=config, start_utc=start_utc, now=now_utc, errors=source_errors)
    except Exception as exc:  # pragma: no cover - resilience path
        source_errors["keyword_news"] = str(exc)
    news_triaged_items = _triage_items(config, news_raw_items, now_utc, triage_stats)
    official_urls = {item.canonical_url for item in selected_items}
    official_keys = {item.duplicate_key for item in selected_items}
    news_selected_items = _select_news_items(config, [
        item for item in news_triaged_items
        if item.canonical_url not in official_urls and item.duplicate_key not in official_keys
    ])

    digest = _build_digest(config, sections, news_selected_items, now_utc, source_errors)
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
    if config.telegram_enabled:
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
            "triage_counts": triage_stats,
            "telegram": telegram_metadata,
            "source_errors": source_errors,
            "raw_item_count": len(raw_items),
            "triaged_item_count": len(triaged_items),
            "selected_item_count": len(selected_items),
            "news_raw_item_count": len(news_raw_items),
            "news_triaged_item_count": len(news_triaged_items),
            "news_selected_item_count": len(news_selected_items),
        },
    )
    _write_archive_index(config.output_dir, config.archive_limit)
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
    detail_bullets = _detail_bullets(item, category)

    exclude_reason = ""
    if not keep:
        exclude_reason = str(llm.get("exclude_reason") or "").strip() if llm else ""
        if not exclude_reason:
            exclude_reason = local["exclude_reason"]
    profile_exclusion_reason = _audition_profile_exclusion_reason(item, category)
    if item.metadata.get("detail_failed") and category in {"audition", "support"}:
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
    detail_bullets = _detail_bullets(item, category)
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
        if audition_profile["female_hits"]:
            profile_boost += min(4.5 + max(audition_profile["female_hits"] - 1, 0) * 1.0, 7.0)
        if audition_profile["seoul_hits"]:
            profile_boost += min(3.0 + max(audition_profile["seoul_hits"] - 1, 0) * 0.5, 4.0)
        if audition_profile["structured_hits"]:
            profile_boost += min(audition_profile["structured_hits"] * 0.8, 2.5)
        if audition_profile["non_seoul_hits"] and not audition_profile["seoul_hits"]:
            profile_boost -= 2.5
        if audition_profile["male_hits"]:
            profile_boost -= 5.0
        if audition_profile["child_hits"]:
            profile_boost -= 12.0
        if audition_profile["genre_exclude_hits"]:
            profile_boost -= 10.0
    content_richness = min(len(item.body_text) / 700.0, 1.0) * 4.0
    headline_low_signal_hits = _count_hits(headline_text, LOW_SIGNAL_TERMS)
    body_low_signal_hits = max(0, _count_hits(text, LOW_SIGNAL_TERMS) - headline_low_signal_hits)
    low_signal_penalty = min((headline_low_signal_hits * 8.0) + (body_low_signal_hits * 2.0), 18.0)
    if "티켓오픈" in secondary_tags:
        low_signal_penalty = min(24.0, low_signal_penalty + (2.0 if headline_people else 6.0))
    status_penalty = min(_count_hits(headline_text, STATUS_TERMS) * 3.0, 9.0)
    if "합격발표" in secondary_tags:
        status_penalty = max(0.0, status_penalty - 4.0)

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
        "secondary_tags": secondary_tags,
        "mentioned_people": matched_people,
        "mentioned_works": mentioned_works,
        "mentioned_organizations": mentioned_orgs,
        "watch_point": watch_point,
        "one_line_summary": one_line_summary,
        "detail_bullets": detail_bullets,
        "local_score": local_score,
        "score_threshold": threshold,
        "candidate_threshold": candidate_threshold,
        "keep": keep,
        "exclude_reason": exclude_reason,
        "relevance_confidence": relevance_confidence,
        "duplicate_key": _duplicate_key_fallback(item.title, category, matched_people, mentioned_works, secondary_tags),
    }


def _select_items(config: AppConfig, triaged_items: list[TriagedItem]) -> list[TriagedItem]:
    strict_candidates = [
        item
        for item in triaged_items
        if item.keep and item.final_score >= config.score_threshold and item.category in OUTPUT_CATEGORY_SET
    ]
    strict_candidates.sort(key=lambda item: (item.final_score, item.published_at), reverse=True)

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
        if len(category_items) >= config.max_items_per_category:
            continue
        selected.append(item)
        selected_ids.add(item.fingerprint)
        if len(selected) >= config.max_total_items:
            break

    if selected:
        return sorted(selected, key=lambda item: (OUTPUT_CATEGORY_ORDER.index(item.category), -item.final_score))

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


def _select_news_items(config: AppConfig, triaged_items: list[TriagedItem]) -> list[TriagedItem]:
    strict_candidates = [
        item
        for item in triaged_items
        if item.keep
        and item.final_score >= config.news_score_threshold
        and item.category in OUTPUT_CATEGORY_SET
        and ("티켓오픈" not in item.secondary_tags or bool(item.mentioned_people))
    ]
    candidates = strict_candidates or [
        item for item in triaged_items
        if item.keep and item.category in OUTPUT_CATEGORY_SET
        and item.final_score >= max(44.0, config.news_score_threshold - 4.0)
        and ("티켓오픈" not in item.secondary_tags or bool(item.mentioned_people))
    ]
    candidates.sort(key=lambda item: (item.final_score, item.published_at), reverse=True)
    # Reserve one place per represented topic, then use the remaining space for the best stories.
    selected = []
    for category in OUTPUT_CATEGORY_ORDER:
        first = next((item for item in candidates if item.category == category), None)
        if first:
            selected.append(first)
    seen = {item.fingerprint for item in selected}
    works = {work for item in selected if item.category == "works_casting" for work in _extract_work_titles(item.title)}
    for item in candidates:
        if item.fingerprint in seen:
            continue
        if item.category == "works_casting":
            titles = set(_extract_work_titles(item.title))
            if titles & works:
                continue
            works.update(titles)
        selected.append(item)
    return selected[:config.max_news_items]


def _build_sections(items: list[TriagedItem]) -> list[DigestSection]:
    sections: list[DigestSection] = []
    for category in OUTPUT_CATEGORY_ORDER:
        category_items = [item for item in items if item.category == category]
        if not category_items:
            continue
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
) -> DigestRun:
    local_now = now_utc.astimezone(config.timezone)
    title = f"{local_now.strftime('%Y-%m-%d')} 한국 뮤지컬/공연예술 모니터"
    intro = _build_intro(sections, news_items, source_errors)
    return DigestRun(
        title=title,
        intro=intro,
        sections=sections,
        news_items=news_items,
        generated_at=now_utc,
    )


def _build_intro(
    sections: list[DigestSection],
    news_items: list[TriagedItem],
    source_errors: dict[str, str],
) -> str:
    visible_source_errors = _visible_source_errors(
        source_errors,
        has_selected_content=bool(sections or news_items),
    )
    monitor_total = sum(len(section.items) for section in sections)
    news_total = len(news_items)
    if monitor_total == 0 and news_total == 0:
        if visible_source_errors:
            return "오늘은 선별 항목이 없었고 일부 소스 수집에 실패했습니다."
        return "오늘은 기준 점수를 넘는 공식 공지나 업계 동향이 많지 않았습니다."

    parts: list[str] = []
    if monitor_total:
        monitor_parts = [f"{section.label} {len(section.items)}건" for section in sections]
        parts.append(f"공식 모니터에서 {', '.join(monitor_parts)}")
    if news_total:
        parts.append(f"키워드 뉴스 {news_total}건")
    joined = parts[0] if len(parts) == 1 else f"{parts[0]}과 {parts[1]}"
    if visible_source_errors:
        return f"오늘은 {joined}을 추렸고 일부 소스 수집 오류가 있었습니다."
    return f"오늘은 {joined}을 추렸습니다."


def _render_message_digest(
    digest: DigestRun,
    timezone: ZoneInfo,
    source_errors: dict[str, str],
) -> str:
    visible_source_errors = _visible_source_errors(
        source_errors,
        has_selected_content=bool(digest.sections or digest.news_items),
    )
    lines = [f"# {digest.title}", "", digest.intro]
    lines.append("")
    lines.append("## 챕터 1. 공식 모니터")
    if not digest.sections:
        lines.append("- 선별 항목 없음")
    for section in digest.sections:
        lines.append("")
        lines.append(f"### {section.label}")
        for item in section.items:
            lines.append(f"- **{item.title}**")
            lines.append(f"  요약: {item.one_line_summary}")
            for bullet in item.detail_bullets:
                lines.append(f"  - {bullet}")
            if item.watch_point:
                lines.append(f"  체크: {item.watch_point}")
            lines.append(
                f"  출처: {item.site_name} | {item.published_at.astimezone(timezone).strftime('%Y-%m-%d')}"
            )
            lines.append(f"  링크: {item.canonical_url}")
            lines.append("")
    if digest.news_items:
        lines.append("")
        lines.append("## 챕터 2. 키워드 뉴스 브리프")
        for item in digest.news_items:
            lines.append(f"- **[{item.category_label}] {item.title}**")
            lines.append(f"  요약: {item.one_line_summary}")
            for bullet in item.detail_bullets:
                lines.append(f"  - {bullet}")
            if item.watch_point:
                lines.append(f"  체크: {item.watch_point}")
            lines.append(
                f"  출처: {item.site_name} | {item.published_at.astimezone(timezone).strftime('%Y-%m-%d')}"
            )
            lines.append(f"  링크: {item.canonical_url}")
            lines.append("")
    if visible_source_errors:
        lines.append("")
        lines.append("## 수집 상태")
        for key in sorted(visible_source_errors):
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
        f"- 챕터 1 원시 아이템: `{len(raw_items)}`",
        f"- 챕터 1 분류 아이템: `{len(triaged_items)}`",
        f"- 챕터 1 선별 아이템: `{len(selected_items)}`",
        f"- 챕터 2 뉴스 원시 아이템: `{len(news_raw_items)}`",
        f"- 챕터 2 뉴스 분류 아이템: `{len(news_triaged_items)}`",
        f"- 챕터 2 뉴스 선별 아이템: `{len(news_selected_items)}`",
        "",
        "## 챕터 1 현황",
    ]
    for section in sections:
        lines.append(f"- {section.label}: {len(section.items)}건")
    if not sections:
        lines.append("- 선별된 항목 없음")

    lines.append("")
    lines.append("## 챕터 2 현황")
    if news_selected_items:
        for item in news_selected_items:
            lines.append(f"- {item.category_label}: {item.title}")
    else:
        lines.append("- 선별된 뉴스 없음")

    lines.append("")
    pending = [
        item for item in triaged_items
        if item.category == "audition" and item.attachments
        and item.exclude_reason == UNCONFIRMED_ROLE
    ]
    if pending:
        lines.append("## 지원 자격 미확인 · 첨부 자료 확인 필요")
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
    if category != "audition":
        return []
    return _audition_detail_bullets(item)


def _audition_profile_signals(text: str) -> dict[str, int]:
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


def _audition_profile_exclusion_reason(item: CollectedItem, category: str) -> str:
    if category != "audition":
        return ""

    profile = _audition_profile_signals(" ".join([item.title, item.summary, item.body_text]))
    if profile["child_hits"]:
        return "아역·청소년 대상 오디션은 현재 모니터 대상에서 제외"
    if profile["genre_exclude_hits"]:
        return "K-pop·댄스팀·모델 계열 모집은 현재 모니터 대상에서 제외"
    if profile["male_hits"]:
        return "남성 배역이 함께 포함된 오디션은 현재 모니터 대상에서 제외"
    if not profile["female_hits"]:
        return UNCONFIRMED_ROLE
    return ""


def _audition_detail_bullets(item: CollectedItem) -> list[str]:
    combined_text = _combined_text(item)
    when_text = _extract_audition_fact(
        combined_text,
        AUDITION_WHEN_HINTS,
        require_date=True,
        fallback="원문에서 접수·실기 일정을 확인해 주세요.",
    )
    where_text = _extract_audition_where(item, combined_text)
    condition_text = _extract_audition_fact(
        combined_text,
        AUDITION_CONDITION_HINTS,
        fallback="지원 자격과 제출물은 원문 공고 확인이 필요합니다.",
    )
    return [
        f"언제: {when_text}",
        f"어디서: {where_text}",
        f"조건: {condition_text}",
    ]


def _extract_audition_where(item: CollectedItem, text: str) -> str:
    email_match = EMAIL_PATTERN.search(text)
    if email_match:
        return f"이메일 접수 ({email_match.group(0)})"

    where_text = _extract_audition_fact(
        text,
        AUDITION_WHERE_HINTS,
        fallback="원문 공고 링크에서 장소나 접수처를 확인해 주세요.",
    )
    if "원문 공고 링크" not in where_text:
        return where_text

    link_hint = _audition_link_hint(item)
    if link_hint:
        return f"온라인 공고 확인 ({link_hint})"
    return where_text


def _audition_link_hint(item: CollectedItem) -> str:
    for url in [*item.external_urls, item.url]:
        lowered = url.lower()
        if "forms.gle" in lowered or "docs.google.com/forms" in lowered:
            return "구글폼"
        if not lowered.startswith(("http://", "https://")):
            continue
        return re.sub(r"^https?://", "", url).rstrip("/")
    return ""


def _extract_audition_fact(
    text: str,
    hints: tuple[str, ...],
    *,
    fallback: str,
    require_date: bool = False,
) -> str:
    candidates = _candidate_fragments(text, hints)
    scored: list[tuple[int, int, int, str]] = []
    for index, candidate in enumerate(candidates):
        hint_hits = sum(1 for hint in hints if hint.lower() in candidate.lower())
        if hint_hits == 0:
            continue
        score = hint_hits * 3
        if DATE_PATTERN.search(candidate):
            score += 4
        if require_date and not DATE_PATTERN.search(candidate):
            continue
        if len(candidate) > 120:
            score -= 1
        if score > 0:
            scored.append((score, -len(candidate), -index, candidate))
    if not scored:
        return fallback

    scored.sort(reverse=True)
    selected: list[str] = []
    for _, _, _, candidate in scored:
        if candidate in selected:
            continue
        if any(candidate in existing or existing in candidate for existing in selected):
            continue
        selected.append(candidate)
        if len(selected) >= 2:
            break
    return " / ".join(selected) if selected else fallback


def _candidate_fragments(text: str, hints: tuple[str, ...]) -> list[str]:
    normalized = _normalize_whitespace(text)
    if not normalized:
        return []

    fragments: list[str] = []
    for part in re.split(r"(?<=[.!?])\s+|[•·▪◆▶※]+|\s+\|\s+|\s{2,}", normalized):
        cleaned = _clean_fact_fragment(part)
        if cleaned:
            fragments.append(cleaned)

    for hint in hints:
        for match in re.finditer(re.escape(hint), normalized, flags=re.IGNORECASE):
            cleaned = _clean_fact_fragment(_sentence_context(normalized, match.start(), match.end()))
            if cleaned:
                fragments.append(cleaned)

    unique: list[str] = []
    seen: set[str] = set()
    for fragment in fragments:
        if fragment in seen:
            continue
        seen.add(fragment)
        unique.append(fragment)
    return unique


def _sentence_context(text: str, start_index: int, end_index: int) -> str:
    sentence_start = 0
    for marker in ".?!":
        found = text.rfind(marker, 0, start_index)
        if found >= 0:
            sentence_start = max(sentence_start, found + 1)

    sentence_end = len(text)
    candidates = [text.find(marker, end_index) for marker in ".?!"]
    candidates = [candidate for candidate in candidates if candidate >= 0]
    if candidates:
        sentence_end = min(candidates) + 1

    window = text[sentence_start:sentence_end].strip()
    if window:
        return window

    start = max(0, start_index - 28)
    end = min(len(text), end_index + 80)
    return text[start:end]


def _clean_fact_fragment(text: str) -> str:
    cleaned = _normalize_whitespace(text)
    cleaned = re.sub(r"^[\-\u2022\u00b7▪◆▶※]+\s*", "", cleaned)
    cleaned = re.sub(r"^(제목|요약|본문|공지|안내)\s*:\s*", "", cleaned)
    cleaned = re.sub(r"https?://\S+", "", cleaned)
    cleaned = re.sub(r"\bgle/\S*", "", cleaned)
    cleaned = re.sub(r"\b(?:www\.|forms\.gle/|docs\.google\.com/forms/\S+|[A-Za-z0-9.-]+\.[A-Za-z]{2,}/)\S*", "", cleaned)
    cleaned = re.sub(r"\bDate\b\s*\d{4}[-./]\d{1,2}[-./]\d{1,2}(?:\s+\d{1,2}:\d{2})?", "", cleaned, flags=re.IGNORECASE)
    if any(marker in cleaned.lower() for marker in ("author", "views", "like", "unlike", "print", "list")):
        return ""
    cleaned = re.sub(r"\s*(자세히 보기|더보기|원문 보기)$", "", cleaned)
    if len(cleaned) < 8:
        return ""
    if len(cleaned) > 110:
        cleaned = cleaned[:109].rstrip() + "…"
    return cleaned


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
    if item.source_key == "otr_audition":
        return "audition"
    if re.search(r"(배우|단원|앙상블|출연자|배역)(?:을|를)?(?:추가)?모집|캐스팅콜|오디션(?:공고|모집|접수)", compact):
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
        for value in (item.summary, item.body_text):
            cleaned = _normalize_whitespace(value)
            cleaned = re.sub(r"^(?:【[^】]{1,60}】|\|[^|]{1,60}기자\s*\|)\s*", "", cleaned)
            if not cleaned or re.search(r"�|[\x80-\xff]{5,}", cleaned):
                continue
            if cleaned.startswith(title) or cleaned.endswith("관련 보도다.") or cleaned.count("|") >= 3:
                continue
            sentence = re.split(r"(?<=다\.)\s*|(?<=[!?])\s+", cleaned, maxsplit=1)[0]
            if 20 <= len(sentence) <= 220 and sentence.endswith(("다.", "!", "?")):
                return sentence
        return "세부 내용은 원문에서 확인해 주세요."
    if "티켓오픈" in compact_title:
        if title_work_titles:
            return f"{title_work_titles[0]} 티켓 오픈 일정과 공연 기본 정보를 담은 공식 공지입니다."
        return "티켓 오픈 일정과 공연 기본 정보를 담은 공식 공지입니다."
    if "오디션" in compact_title:
        if title_work_titles:
            return f"{title_work_titles[0]} 관련 지원 일정과 제출 요건을 담은 공식 공고입니다."
        return "지원 일정과 제출 요건을 담은 공식 공고입니다."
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
    if category in {"audition", "support"}:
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


def _visible_source_errors(
    source_errors: dict[str, str],
    *,
    has_selected_content: bool,
) -> dict[str, str]:
    if not has_selected_content:
        return source_errors
    return {
        key: message
        for key, message in source_errors.items()
        if key not in SOFT_SOURCE_ERROR_KEYS
    }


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
        f"<p>{html.escape(digest.intro)}</p>",
        "<p><a href='summary.md'>summary.md</a> | <a href='message_digest.md'>message_digest.md</a> | <a href='selected_items.json'>selected_items.json</a></p>",
    ]

    archive_sections = list(digest.sections)
    if digest.news_items:
        archive_sections.append(DigestSection("news", "키워드 뉴스 브리프", digest.news_items))
    for section in archive_sections:
        sections.append(f"<section class='story'><h2>{html.escape(section.label)}</h2><ul>")
        for item in section.items:
            sections.append("<li>")
            sections.append(f"<strong><a href='{html.escape(item.canonical_url)}'>{html.escape(item.title)}</a></strong><br>")
            sections.append(f"{html.escape(item.one_line_summary)}<br>")
            if item.watch_point:
                sections.append(f"체크: {html.escape(item.watch_point)}<br>")
            if item.detail_bullets:
                sections.append("<ul class='detail-list'>")
                for bullet in item.detail_bullets:
                    sections.append(f"<li>{html.escape(bullet)}</li>")
                sections.append("</ul>")
            meta = f"{item.site_name} | {item.published_at.astimezone(timezone).strftime('%Y-%m-%d')}"
            if section.key == "news":
                meta = f"{item.category_label} | {meta}"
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
