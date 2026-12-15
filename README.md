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
- Brings stage calls from the boards and news feeds together before selecting industry stories.
- Writes a Telegram digest, an HTML archive, and JSON records for each run.

## Actor briefing

- Start with female roles, followed by mixed and gender-neutral calls. Within each group, musicals come first, then earlier known application dates. The monitor keeps plays and opera as secondary options. A match does not establish individual eligibility.
- A call for adult actors to play teenagers can qualify. Exclude male-only or child-only roles, unrelated entertainment recruiting, result notices and past deadlines. The filter uses explicit full dates and compares calendar days in the configured timezone. Always check the original notice for the cutoff time, age, vocal range and other requirements.
- Calls include the application deadline, pay, audition venue or performance region, preparation and application route when these can be identified in the source text.
- Musical notices without enough text to establish a female role appear separately in Telegram, HTML and `digest.json` under `review_items`. This list is capped at the configured total item limit. The complete review list is in `summary.md`. Posters are not OCR processed.
- Up to eight recommendations and notices are shown by default, plus the review list and four industry stories. Calls found through news searches do not use the industry quota.
- The news selector prioritizes musicals and different topics, including casting changes, production development, tours, opening schedules and audience demand. The topic count covers eligible musical headlines after filtering and deduplication. It describes the collected sample for this run only.

## Collection and verification

- OTR reads up to three listing pages when needed. The posting time on the detail page takes precedence over the date in the listing. Application deadlines are separate.
- Searches include production companies, auditions, female roles, grants, creative development, musical theatre and other stage news. Custom searches use the tracked keyword and people settings.
- An inaccessible article with a strong headline may appear with a warning and a link. The collector reads UTF-8 and Korean CP949/EUC-KR pages. Long Telegram messages are split to preserve source links.
- Check `run_metadata.json` for source failures, `musical_news_topics`, review count and actual Gemini/local classification counts. A failed model batch falls back to local processing.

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
- `selected_items.json`: recommended calls and notices, including calls found in news searches
- `news_raw_items.json`: keyword-news raw items
- `news_triaged_items.json`: keyword-news triage results
- `news_selected_items.json`: selected industry news, excluding calls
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
- [Korea Musical Theatre Association recruitment board](https://kmusical.kr/community/associations/recruit)
- OTR auditions, support programs and notices
- OD Musical
- Shownote
- SNCO
- Shinsee Company
- CJ ENM Performing Arts and Newsroom
- ACOM

## GitHub Actions

The workflow is defined in `.github/workflows/daily-monitor.yml`.

- Weekday triggers are at 18:00, 18:17 and 19:43 KST. The latter two recover missed runs. GitHub may delay or drop scheduled events. Delivery follows collection.
- Both scheduled and manual runs cover the previous weekday at 18:00 (exclusive) through the latest weekday at 18:00 (inclusive), including weekends on Monday. A delayed run after midnight still uses that cutoff. A manual hours override changes only the start.
- A successful send records Telegram message IDs and confirmation time in the dated artifact. The cutoff is stored separately as `end_utc`. Runs are serialized and skip dates with a receipt. A failed send, missing credentials or empty collection with errors fails the job. Check Telegram before retrying a partial send or an interrupted artifact upload.
- For a no-send preview, run locally without Telegram credentials and without `--slot-end`.
- Scheduled and manual Actions runs use local classification by default. The existing Gemini secret is used only when the repository variable `PERFORMING_ARTS_MONITOR_USE_GEMINI` is `true`. Only enable it after verifying free access for the project and model.
- Repository variables `PERFORMING_ARTS_MONITOR_TRACKED_PEOPLE` and `PERFORMING_ARTS_MONITOR_TRACKED_KEYWORDS` accept comma-separated values. Empty values use the defaults. The base topic searches stay active. Avoid private terms because this repository publishes the run summary.
- A monthly heartbeat commit prevents GitHub from disabling the public repository's scheduled workflow after 60 days of inactivity.

## Optional PC backup

Run `python -m performing_arts_monitor.otr_dispatch` from the installed package with GitHub CLI signed in to this repository. This triggers a real delivery. The Windows task `JinjuMusicalMonitor-1800` runs this helper on weekdays at 18:00 KST under the signed-in user. It can catch up after sleep. Refresh the copy of the package in `%LOCALAPPDATA%\JinjuMusicalMonitor` when updating the helper.

The helper supplies public OTR notice IDs, posting times, titles and up to 1,700 characters of text per listing to the public workflow. It strips common phone numbers, email addresses and URLs. Check the original for application contacts. Keep Telegram credentials on GitHub. If the first run missed OTR, a later PC run can send an OTR-only supplement once for that date. When the PC is unavailable, GitHub continues independently and links to unreadable audition boards for manual review.
