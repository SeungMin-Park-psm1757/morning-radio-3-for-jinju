# Performing Arts Monitor

Performing Arts Monitor builds a daily Korean musical and performing arts digest and ships it as:

- a collected-item archive
- a triaged and deduplicated digest
- a Telegram text message
- a simple HTML archive page

## What It Does

- Collects official notices, auditions, company updates, and industry items from Korean musical and performing arts sites.
- Uses RSS first where available, then falls back to HTML parsing.
- Applies local scoring for source trust, recency, actionability, and tracked people or keyword hits.
- Optionally uses Gemini for relevance filtering, category classification, semantic deduplication, importance judgment, and one-line summaries.
- Adds a second chapter of keyword-based news briefs gathered from Google News RSS and filtered through the same selection rules.
- Writes per-run output plus an HTML archive index.

## Current Audition Focus

- Keeps adult women-only stage audition notices.
- Excludes child roles, mixed or men-only calls, and K-pop, dance-team, or model recruitment.
- Prioritizes Seoul-area notices and renders audition timing, location or application route, and eligibility details as bullets.

## Collection and verification

- OTR time-only rows use the local run date. The posting time on the detail page takes precedence over the date in the listing. Application deadlines are separate.
- Poster-only calls without a confirmed female role appear in the review list in `summary.md`. The digest does not treat them as eligible. The monitor does not perform OCR.
- News searches cover stage auditions, grants and open calls, musicals, female roles, production companies and stage developments. Custom searches use the tracked keyword and people settings.
- The default news limit is four. Each available category gets a slot first, then the remaining slots go to the highest-ranked distinct stories. An inaccessible article with a strong headline may be shown with a warning and a link.
- The collector reads UTF-8 and Korean CP949/EUC-KR pages. Both chapters appear in the HTML archive. Long Telegram messages are split to preserve source links.
- Check `run_metadata.json` for source failures and actual Gemini/local classification counts. A failed model batch falls back to local processing. The summary also counts articles available only as headlines.

## Quick Start

```bash
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e .
copy .env.example .env
```

Run locally without a key. If you have verified free access and want model classification, set `GEMINI_API_KEY` in `.env` first.

```bash
performing-arts-monitor
```

To skip Gemini, use the following command. It still reads public sites and sends Telegram messages if credentials are configured. Leave the Telegram token and chat ID empty for a local preview.

```bash
performing-arts-monitor --skip-llm
```

Run offline regression tests after installation with `python -m unittest discover -s tests`.

## Main Outputs

Each run writes to `output/YYYYMMDD-HHMMSS/`.

- `raw_items.json`: all collected raw items
- `triaged_items.json`: Gemini or heuristic triage results
- `selected_items.json`: final selected representatives
- `news_raw_items.json`: keyword-news raw items
- `news_triaged_items.json`: keyword-news triage results
- `news_selected_items.json`: final selected keyword-news items
- `digest.json`: machine-readable digest
- `message_digest.md`: Telegram-friendly digest
- `summary.md`: run summary
- `index.html`: run-level archive page
- `run_metadata.json`: machine-readable run metadata

The root `output/index.html` file lists recent runs as a lightweight archive page.

## Key Environment Variables

- `GEMINI_API_KEY`
- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_CHAT_ID`
- `TELEGRAM_THREAD_ID`
- `PERFORMING_ARTS_MONITOR_TELEGRAM_SILENT`
- `PERFORMING_ARTS_MONITOR_OUTPUT_DIR`
- `PERFORMING_ARTS_MONITOR_TIMEZONE`
- `PERFORMING_ARTS_MONITOR_SCHEDULE_HOUR_LOCAL`
- `PERFORMING_ARTS_MONITOR_WEEKDAYS_ONLY`
- `PERFORMING_ARTS_MONITOR_HOURS_BACK` (optional override)
- `PERFORMING_ARTS_MONITOR_TRIAGE_MODEL`
- `PERFORMING_ARTS_MONITOR_MAX_TOTAL_ITEMS`
- `PERFORMING_ARTS_MONITOR_MAX_ITEMS_PER_CATEGORY`
- `PERFORMING_ARTS_MONITOR_SCORE_THRESHOLD`
- `PERFORMING_ARTS_MONITOR_MAX_NEWS_ITEMS`
- `PERFORMING_ARTS_MONITOR_NEWS_SCORE_THRESHOLD`
- `PERFORMING_ARTS_MONITOR_NEWS_PER_QUERY_LIMIT`
- `PERFORMING_ARTS_MONITOR_PUBLIC_ARCHIVE_BASE_URL`
- `PERFORMING_ARTS_MONITOR_TRACKED_PEOPLE`
- `PERFORMING_ARTS_MONITOR_TRACKED_KEYWORDS`

## Sources

The initial MVP collects from:

- EMK
- OTR auditions, support programs and notices
- OD Musical
- Shownote
- SNCO
- Shinsee Company
- CJ ENM Performing Arts and Newsroom
- ACOM

## GitHub Actions

The workflow is defined in `.github/workflows/daily-monitor.yml`.

- The weekday run is scheduled for `18:00 KST` (`09:00 UTC`). Telegram delivery follows collection and processing, so the actual arrival time depends on the Actions queue and run duration.
- Default collection window: from the previous scheduled write slot to the current run time
- Manual `workflow_dispatch` runs default to a `72h` override for easier validation
- Telegram delivery is enabled when Telegram secrets are present
- Scheduled and manual Actions runs use local classification by default. The existing Gemini secret is used only when the repository variable `PERFORMING_ARTS_MONITOR_USE_GEMINI` is `true`. Only enable it after verifying free access for the project and model.
- Repository variables `PERFORMING_ARTS_MONITOR_TRACKED_PEOPLE` and `PERFORMING_ARTS_MONITOR_TRACKED_KEYWORDS` accept comma-separated values. Empty values use the defaults. The base topic searches stay active. Avoid private terms because this repository publishes the run summary.
- Manual runs are supported with `workflow_dispatch`
- A monthly heartbeat commit prevents GitHub from disabling the public repository's scheduled workflow after 60 days of inactivity.
