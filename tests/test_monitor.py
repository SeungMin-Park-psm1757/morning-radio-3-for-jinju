from __future__ import annotations

import json
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import requests
from bs4 import BeautifulSoup

from performing_arts_monitor import news_brief as news, otr_dispatch, pipeline, sources, telegram
from performing_arts_monitor.config import build_parser, load_config
from performing_arts_monitor.gemini import GeminiTriage
from performing_arts_monitor.models import CollectedItem


NOW = datetime(2026, 12, 14, 11, tzinfo=UTC)


def item(title: str, source: str = "news_search", body: str = "") -> CollectedItem:
    return CollectedItem(
        source_key=source, source_label="공연", site_name="무대",
        source_kind="community_board" if source.startswith("otr_") else source,
        title=title, url="https://example.org/" + title, published_at=NOW,
        summary=body, body_text=body, attachments=[], external_urls=[],
        source_weight=15, fingerprint=title,
    )


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.config = load_config(build_parser().parse_args(["--skip-llm"]))
        self.config.telegram_bot_token = None
        self.config.tracked_people = ()
        self.config.max_news_items = 4

    def test_korean_article_without_http_charset(self):
        sentence = "뮤지컬 ‘새벽’이 다음 달 서울에서 첫 공연을 시작한다."
        for encoding in ("cp949", "utf-8"):
            with self.subTest(encoding=encoding):
                response = requests.Response()
                response.status_code = 200
                response.url = "https://example.org/news"
                response.headers["content-type"] = "text/html"
                response.encoding = "ISO-8859-1"
                response._content = f'<meta property="og:description" content="{sentence}">'.encode(encoding)
                with patch.object(news.requests, "get", return_value=response):
                    summary, *_ = news._fetch_article_detail(response.url, title="새벽", timeout=1)
                self.assertEqual(summary, sentence)

    def test_standard_rss_date_and_monday_window(self):
        self.config.hours_back = None
        self.assertEqual(sources._parse_datetime("Mon, 14 Dec 2026 11:00:00 +0000", self.config), NOW)
        self.assertEqual(self.config.collection_window_start(NOW), datetime(2026, 12, 11, 9, tzinfo=UTC))

    def test_weekday_window_switches_at_six_pm_kst(self):
        self.config.hours_back = None
        monday = datetime(2026, 12, 14, 9, tzinfo=UTC)
        tuesday = monday + timedelta(days=1)
        before = tuesday - timedelta(minutes=1)
        self.assertEqual(self.config.collection_window_start(before), monday - timedelta(days=3))
        self.assertEqual(self.config.collection_window_start(tuesday), monday)

    def test_delayed_delivery_slot_and_weekend(self):
        friday = datetime(2025, 12, 12, 9, tzinfo=UTC)
        for hours in (0, 5, 14, 33, 71):
            self.assertEqual(self.config.delivery_slot(friday + timedelta(hours=hours)), friday)
        for bad in (friday.replace(tzinfo=None), friday + timedelta(hours=1), friday + timedelta(days=1),
                    datetime(2099, 1, 1, 9, tzinfo=UTC)):
            with self.assertRaises(ValueError):
                pipeline.run_pipeline(self.config, slot_end=bad)

    def test_delayed_run_uses_one_closed_end_for_news_and_boards(self):
        end = datetime(2025, 12, 16, 9, tzinfo=UTC)
        self.config.hours_back = None
        self.config.telegram_bot_token = self.config.telegram_chat_id = "test"
        entries = [item(f"뮤지컬 {i} 캐스팅") for i in range(3)]
        for entry, delta in zip(entries, (-86400, 0, 1)):
            entry.published_at = end + timedelta(seconds=delta)
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            pipeline, "collect_items", return_value=(entries, {})
        ), patch.object(pipeline, "collect_keyword_news", return_value=entries), patch.object(
            pipeline, "send_digest", return_value={"sent": True}
        ) as send:
            self.config.output_dir = Path(tmp)
            run = pipeline.run_pipeline(self.config, slot_end=end)
            send.assert_called_once()
            for name in ("raw_items", "news_raw_items"):
                rows = json.loads((run / f"{name}.json").read_text("utf8"))["items"]
                self.assertEqual([r["title"] for r in rows], [entries[1].title])

    def test_unconfirmed_delivery_fails_without_leaking_secrets(self):
        end = datetime(2025, 12, 16, 9, tzinfo=UTC)
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            pipeline, "collect_items", return_value=([], {})
        ) as boards, patch.object(pipeline, "collect_keyword_news", return_value=[]), patch.object(
            pipeline, "send_digest", side_effect=ValueError("private-token")
        ) as send:
            self.config.output_dir = Path(tmp)
            with self.assertRaisesRegex(RuntimeError, "missing credentials"):
                pipeline.run_pipeline(self.config, slot_end=end)
            self.config.telegram_bot_token = self.config.telegram_chat_id = "test"
            boards.return_value = ([], {"otr_audition": "failed"})
            with self.assertRaises(RuntimeError):
                pipeline.run_pipeline(self.config, slot_end=end)
            send.assert_not_called()
            boards.return_value = ([], {})
            with self.assertRaisesRegex(RuntimeError, "ValueError") as caught:
                pipeline.run_pipeline(self.config, slot_end=end)
            self.assertNotIn("private-token", str(caught.exception))

    def test_blank_otr_response_is_not_an_empty_board(self):
        with patch.object(sources, "_get_soup", return_value=BeautifulSoup("<script></script>", "html.parser")):
            with self.assertRaises(ValueError):
                sources._collect_feed_fallback_table(
                    otr_dispatch.BOARD, config=self.config, cutoff=NOW - timedelta(days=1), now=NOW
                )
        errors = {"otr_audition": "empty"}
        digest = pipeline._build_digest(self.config, [], [], NOW, errors, [])
        message = pipeline._render_message_digest(digest, self.config.timezone, errors)
        self.assertNotIn("오디션 0건", message)
        self.assertIn("https://otr.co.kr/audition/", message)

    def test_pc_snapshot_and_otr_only_supplement(self):
        end = datetime(2025, 12, 16, 9, tzinfo=UTC)
        entry = item("뮤지컬 배우 모집 (남3/여3)", "otr_audition", "접수 마감 2025-12-20. test@example.org 010-1234-5678")
        entry.published_at, entry.url = end, "https://otr.co.kr/audition/?vid=12"
        data = otr_dispatch.snapshot([entry], end)
        self.assertNotIn("@", data)
        self.assertNotIn("5678", data)
        with self.assertRaises(ValueError):
            otr_dispatch.parse_notices(data, end + timedelta(days=1))
        with self.assertRaises(ValueError):
            otr_dispatch.parse_notices(data.replace('"12"', '"../other"'), end)
        self.config.telegram_bot_token = self.config.telegram_chat_id = "test"
        with tempfile.TemporaryDirectory() as tmp, patch.object(pipeline, "collect_items") as collect, patch.object(
            pipeline, "collect_keyword_news"
        ) as articles, patch.object(pipeline, "send_digest", return_value={"sent": True}) as send:
            self.config.output_dir = Path(tmp)
            pipeline.run_pipeline(self.config, slot_end=end, otr_items=otr_dispatch.parse_notices(data, end),
                                  supplement=True)
            collect.assert_not_called()
            articles.assert_not_called()
            send.assert_called_once()
            message = send.call_args.kwargs["digest_markdown"]
            self.assertIn("추가 안내", message)
            self.assertIn("혼성", message)
            self.assertIn(entry.url, message)
            self.assertNotIn("업계 뉴스", message)

    def test_rate_limit_respects_short_retry_after(self):
        limited, ok = requests.Response(), requests.Response()
        limited.status_code, ok.status_code = 429, 200
        limited.headers["Retry-After"] = "7"
        ok._content = b"<html></html>"
        with patch.object(sources.requests, "get", side_effect=[limited, ok]), patch.object(
            sources.time_module, "sleep"
        ) as sleep:
            self.assertIs(sources._get("https://example.org", self.config), ok)
            sleep.assert_called_once_with(7)

    def test_otr_clock_and_yesterday_use_post_time_not_deadline(self):
        source = next(s for s in sources.SOURCES if s.key == "otr_audition")
        rows = "".join(
            f'<tr><td>1</td><td><a href="?vid={i}">[뮤지컬] 배우 모집 {i}</a></td>'
            f'<td>팀</td><td></td><td>2027-01-31</td><td>{clock}</td></tr>'
            for i, clock in enumerate(["17:50", "2026-12-13", "2026-12-13", "21:00"])
        )
        soup = BeautifulSoup(f"<table><tbody>{rows}</tbody></table>", "html.parser")
        times = [NOW - timedelta(hours=h) for h in (2, 23, 26)]
        details = [sources.DetailPayload(t, "", "", [], [], "https://otr.co.kr/") for t in times]
        with patch.object(sources, "_get_soup", return_value=soup), patch.object(
            sources, "_detail_from_url", side_effect=details
        ):
            result = sources._collect_feed_fallback_table(
                source, config=self.config, cutoff=NOW - timedelta(days=1), now=NOW
            )
        self.assertEqual([x.published_at for x in result], times[:2])

    def test_otr_poster_and_links_are_scoped_to_the_notice(self):
        page = Mock(url="https://otr.co.kr/audition/?vid=42", text="""
            <a href="https://example.org/ads">광고</a>
            <table class="table-view">
            <tr id="mb_audition_tr_title"><td><span>공고</span><span>2026-12-14 17:50</span></td></tr>
            <tr id="mb_audition_tr_edate"><td>2026-12-31</td></tr>
            <tr><td class="content-box"><img src="/uploads/poster.jpg"></td></tr></table>
        """)
        with patch.object(sources, "_get", return_value=page):
            detail = sources._otr_detail(page.url, self.config)
        self.assertEqual(detail.published_at, datetime(2026, 12, 14, 8, 50, tzinfo=UTC))
        self.assertIn("접수 마감 2026-12-31", detail.body_text)
        self.assertEqual(detail.external_urls, [])
        self.assertEqual(detail.attachments, ["https://otr.co.kr/uploads/poster.jpg"])

    def test_news_focus_and_damaged_feed(self):
        self.config.news_per_query_limit = 1
        xml = "<rss version='2.0'><channel>" + "".join(
            f"<item><title>{title} - 매체</title><link>https://example.org/{i}</link>"
            "<pubDate>Mon, 14 Dec 2026 10:00:00 +0000</pubDate></item>"
            for i, title in enumerate(["뮤지컬 신작 초연", "뮤지컬 창작 지원사업 공모"])
        ) + "</channel></rss>"
        queries = [news.NewsQuery("bad", "", ""), news.NewsQuery("support", "", "", ("공모",))]
        errors = {}
        with patch.object(news, "_build_queries", return_value=queries), patch.object(
            news.requests, "get", side_effect=[Mock(content=b"<html>error"), Mock(content=xml.encode())]
        ), patch.object(news, "_fetch_article_detail", return_value=("", "", None, 0.0)):
            result = news.collect_keyword_news(
                config=self.config, start_utc=NOW - timedelta(days=1), now=NOW, errors=errors
            )
        self.assertIn("news_bad", errors)
        self.assertEqual(len(result), 1)
        self.assertTrue(result[0].metadata["headline_only"])
        self.assertIn("공모", result[0].title)
        self.assertFalse(news._looks_relevant("겨울 축제 개막 축하공연", [], ["개막"]))
        self.assertTrue(news._looks_relevant("인기 드라마 원작 뮤지컬 개막", [], ["개막"]))

    def test_open_calls_stay_separate_even_after_model_reclassification(self):
        for text in ("남녀", "남·여", "여성 및 남성", "남3/여3", "여2·남1", "성별 무관 여성 가능", "여성 아역"):
            entry = item(f"[뮤지컬] {text} 앙상블 모집", "otr_audition")
            local = pipeline._local_assessment(entry, self.config, NOW)
            merged = pipeline._merge_assessment(entry, local, {
                "keep": True, "relevant": True, "importance": 98, "category": "works_casting",
            })
            if "아역" in text:
                self.assertFalse(merged.keep)
            else:
                self.assertTrue(merged.keep)
                self.assertEqual(merged.category, "audition_open")
        entry = item("[뮤지컬] 성인 여성 앙상블 모집", "otr_audition")
        self.assertTrue(pipeline._triage_items(self.config, [entry], NOW)[0].keep)

    def test_diverse_selection_and_unused_capacity(self):
        entries = [item(f"뮤지컬 ‘작품{i}’ 개막", body="예술 지원사업을 통해 제작됐다.") for i in range(5)]
        triaged = pipeline._triage_items(self.config, entries, NOW)
        self.assertEqual(len(pipeline._select_news_items(self.config, triaged)), 4)
        entries.extend([item("연극 제작 지원사업 공모"), item("뮤지컬 제작사 업무협약"), item("뮤지컬 성인 여성 배우 모집")])
        results = pipeline._select_news_items(self.config, pipeline._triage_items(self.config, entries, NOW))
        self.assertEqual(len(results), 4)
        self.assertTrue(all("뮤지컬" in x.title for x in results))
        self.assertNotIn("audition", {x.category for x in results})

    def test_partial_model_failure_preserves_good_batches(self):
        entries = [item(f"뮤지컬 ‘작품{i}’ 개막") for i in range(19)]
        model = GeminiTriage.__new__(GeminiTriage)
        valid = {"id": entries[0].fingerprint, "importance": 90, "relevant": True, "keep": True}
        broken = dict(valid, id=entries[1].fingerprint, importance="NaN")
        with patch.object(model, "_triage_batch", side_effect=[{"items": [valid, broken]}, ValueError()]):
            results = model.triage_items(entries)
        self.config.skip_llm = False
        self.config.gemini_api_key = "test"
        stats = {}
        with patch.object(pipeline, "GeminiTriage") as client:
            client.return_value.triage_items.return_value = results
            pipeline._triage_items(self.config, entries, NOW, stats)
        self.assertEqual(stats, {"gemini": 1, "local": 18})

    def test_long_messages_preserve_all_links(self):
        articles = [f"- **제목 {i}**\n  요약: {'내용 & ' * 100}\n  링크: https://example.org/{i}?a=1&b=2" for i in range(12)]
        parts = telegram._prepare_text_messages("\n\n".join(articles), {"archive": "https://example.org/all"})
        self.assertGreater(len(parts), 1)
        self.assertTrue(all(len(part) <= telegram.TELEGRAM_MAX_MESSAGE for part in parts))
        links = [a["href"] for part in parts for a in BeautifulSoup(part, "html.parser").select("a")]
        self.assertEqual(links, [f"https://example.org/{i}?a=1&b=2" for i in range(12)] + ["https://example.org/all"])

    def test_archive_includes_news_and_separates_unverified_notices(self):
        pending = item("[뮤지컬] 출연자 모집", "otr_audition")
        pending.attachments = ["https://example.org/poster.jpg"]
        article = item("뮤지컬 ‘새벽’ 개막")
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            pipeline, "collect_items", return_value=([pending], {})
        ), patch.object(pipeline, "collect_keyword_news", return_value=[article]):
            self.config.output_dir = Path(tmp)
            run = pipeline.run_pipeline(self.config)
            self.assertIn(article.title, (run / "index.html").read_text("utf8"))
            self.assertIn(pending.title, (run / "summary.md").read_text("utf8"))
            message = (run / "message_digest.md").read_text("utf8")
            self.assertIn(pending.title, message)
            self.assertIn("여성 배역 미확인", message)
            digest = json.loads((run / "digest.json").read_text("utf8"))
            self.assertFalse(digest["sections"])
            self.assertEqual(digest["review_items"][0]["title"], pending.title)
            for path in run.glob("*.json"):
                json.loads(path.read_text("utf8"))

    def test_failed_write_preserves_previous_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "index.html"
            target.write_text("정상", "utf8")
            with patch.object(Path, "replace", side_effect=OSError("disk error")):
                with self.assertRaises(OSError):
                    pipeline._write_text(target, "새 내용")
            self.assertEqual(target.read_text("utf8"), "정상")
            self.assertEqual(list(Path(tmp).iterdir()), [target])

    def test_old_archive_with_corrupt_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            previous = root / "20261111-090000"
            previous.mkdir()
            (previous / "index.html").write_text("ok", "utf8")
            (previous / "summary.md").write_bytes(b"\xff")
            (root / "20261112-090000").mkdir()
            pipeline._write_archive_index(root, 10)
            index = (root / "index.html").read_text("utf8")
            self.assertIn(previous.name, index)
            self.assertNotIn("20261112-090000", index)

    def test_retry_once_on_temporary_server_error(self):
        response = requests.Response()
        response.status_code = 503
        success = Mock(content=b"<rss version='2.0'><channel></channel></rss>")
        with patch.object(news.requests, "get", side_effect=[response, success]) as get, patch.object(news.time, "sleep"):
            self.assertEqual(news._fetch_news_feed(news.NewsQuery("stage", "", ""), 1), [])
            self.assertEqual(get.call_count, 2)

    def test_adult_roles_and_audience_age_are_different(self):
        entry = item("[뮤지컬] 창작 교육뮤지컬 배우 모집", "otr_audition",
                     "접수 마감 2026-12-20. 출연료 회당 협의. 청소년 대상 학교 순회공연. "
                     "지원자격 - 성인 남녀 배우 (극 중 청소년 역할) - 노래와 연기")
        result = pipeline._triage_items(self.config, [entry], NOW)[0]
        self.assertTrue(result.keep)
        self.assertEqual(result.category, "audition_open")
        self.assertIn("회당 협의", result.one_line_summary)
        self.assertIn("성인 남녀", result.detail_bullets[0])
        self.assertEqual(result.application_deadline, "2026-12-20")

    def test_exclusions_apply_to_both_recommendation_and_review(self):
        entries = [
            item("뮤지컬 여성 오디션 합격자 발표", "otr_audition"),
            item("뮤지컬 남성 배우 모집", "otr_audition"),
            item("뮤지컬 남녀 아역 오디션", "otr_audition"),
            item("뮤지컬 여성 배우 모집", "otr_audition", "접수 마감 2026-12-13."),
            item("뮤지컬 배우 모집", "otr_audition", "접수 마감 2026-12-13."),
            item("뮤지컬 오디션 남자 배우만 모집", "otr_audition", "남녀노소 관람 가능"),
        ]
        result = pipeline._triage_items(self.config, entries, NOW)
        self.assertFalse(any(x.keep for x in result))
        self.assertFalse(pipeline._review_calls(result))

    def test_dates_and_musical_priority(self):
        calls = [
            item("연극 여성 모집", "otr_audition", "접수 마감 2026-12-15."),
            item("뮤지컬 <달> 배우 모집", "otr_audition", "공연일 2026-12-15."),
            item("뮤지컬 <별> 배우 모집", "otr_audition", "접수 마감 2026-12-17."),
            item("뮤지컬 <해> 배우 모집", "otr_audition", "접수 마감 2026-12-16."),
        ]
        result = pipeline._triage_items(self.config, calls, NOW)
        review = pipeline._review_calls(result)
        self.assertEqual([x.application_deadline for x in review], ["2026-12-16", "2026-12-17", ""])

    def test_news_auditions_use_a_separate_quota(self):
        articles = [item("뮤지컬 ‘봄’ 여성 배우 모집"), item("뮤지컬 ‘달’ 캐스팅 공개"),
                    item("뮤지컬 ‘해’ 캐스팅 발표"), item("뮤지컬 ‘별’ 해외 투어")]
        self.config.max_news_items = 2
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            pipeline, "collect_items", return_value=([], {})
        ), patch.object(pipeline, "collect_keyword_news", return_value=articles):
            self.config.output_dir = Path(tmp)
            run = pipeline.run_pipeline(self.config)
            digest = json.loads((run / "digest.json").read_text("utf8"))
            self.assertEqual(digest["sections"][0]["key"], "audition")
            self.assertEqual(len(digest["news_items"]), 2)
            self.assertIn("투어", (run / "message_digest.md").read_text("utf8"))

    def test_kmusical_filters_non_cast_jobs(self):
        soup = BeautifulSoup("""
            <li><a href="/community/associations/recruit/1">뮤지컬 배우 모집</a><span>2026.12.14</span></li>
            <li><a href="/community/associations/recruit/2">기획팀 모집</a><span>2026.12.14</span></li>
        """, "html.parser")
        page = BeautifulSoup("<article>여성 앙상블 오디션</article>", "html.parser")
        source = next(s for s in sources.SOURCES if s.key == "kmusical")
        with patch.object(sources, "_get_soup", side_effect=[soup, page]):
            result = sources._collect_source(source, config=self.config, cutoff=NOW - timedelta(days=1), now=NOW)
        self.assertEqual(len(result), 1)
        self.assertIn("여성 앙상블", result[0].body_text)

    def test_weekend_page_two_and_title_expansion(self):
        table = """<table><tbody><tr><td>1</td><td><a href="?vid=42">[뮤지컬] 출연 배우 모..</a></td>
            <td>팀</td><td></td><td>2026-12-30</td><td>2026-12-13</td><td>2</td>
            </tr></tbody></table>"""
        page1 = BeautifulSoup('<a class="btn-page-num" title="Page 2">2</a>', "html.parser")
        page2 = BeautifulSoup(table, "html.parser")
        detail = sources.DetailPayload(NOW - timedelta(hours=20), "", "", [], [],
                                       "https://otr.co.kr/audition/?vid=42", "출연 배우 모집")
        source = next(s for s in sources.SOURCES if s.key == "otr_audition")
        with patch.object(sources, "_get_soup", side_effect=[page1, page2]), patch.object(
            sources, "_detail_from_url", return_value=detail
        ):
            result = sources._collect_feed_fallback_table(
                source, config=self.config, cutoff=NOW - timedelta(days=2), now=NOW
            )
        self.assertEqual(result[0].title, "[뮤지컬] 출연 배우 모집")
