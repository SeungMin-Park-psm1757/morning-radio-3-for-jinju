from __future__ import annotations

import json
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import requests
from bs4 import BeautifulSoup

from performing_arts_monitor import news_brief as news, pipeline, sources, telegram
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

    def test_mixed_calls_never_escape_through_reclassification(self):
        for text in ("남녀", "남·여", "여성 및 남성", "성별 무관 여성 가능", "여성 아역"):
            entry = item(f"[뮤지컬] {text} 앙상블 모집", "otr_audition")
            local = pipeline._local_assessment(entry, self.config, NOW)
            merged = pipeline._merge_assessment(entry, local, {
                "keep": True, "relevant": True, "importance": 98, "category": "works_casting",
            })
            self.assertFalse(merged.keep)
        entry = item("[뮤지컬] 성인 여성 앙상블 모집", "otr_audition")
        self.assertTrue(pipeline._triage_items(self.config, [entry], NOW)[0].keep)

    def test_diverse_selection_and_unused_capacity(self):
        entries = [item(f"뮤지컬 ‘작품{i}’ 개막", body="예술 지원사업을 통해 제작됐다.") for i in range(5)]
        triaged = pipeline._triage_items(self.config, entries, NOW)
        self.assertEqual(len(pipeline._select_news_items(self.config, triaged)), 4)
        entries.extend([item("연극 제작 지원사업 공모"), item("뮤지컬 제작사 업무협약"), item("뮤지컬 성인 여성 배우 모집")])
        results = pipeline._select_news_items(self.config, pipeline._triage_items(self.config, entries, NOW))
        self.assertEqual([x.category for x in results], list(pipeline.OUTPUT_CATEGORY_ORDER))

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
            self.assertNotIn(pending.title, (run / "message_digest.md").read_text("utf8"))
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
