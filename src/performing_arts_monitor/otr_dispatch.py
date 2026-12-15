"""Supply public OTR listings from a signed-in PC when hosted runners cannot read the board."""
from __future__ import annotations

import json
import re
import subprocess
import sys
from datetime import UTC, datetime

from performing_arts_monitor import sources
from performing_arts_monitor.config import build_parser, load_config
from performing_arts_monitor.models import CollectedItem

BOARD = next(s for s in sources.SOURCES if s.key == "otr_audition")
REPOSITORY = "SeungMin-Park-psm1757/morning-radio-3-for-jinju"


def _excerpt(text: str) -> str:
    text = re.sub(r"https?://\S+|\S+@\S+|0\d{1,2}[-. ]?\d{3,4}[-. ]?\d{4}", "", text)
    return " ".join(text.split())


def snapshot(items: list[CollectedItem], end: datetime) -> str:
    rows = []
    for item in items:
        match = re.fullmatch(r"https://otr\.co\.kr/audition/\?vid=(\d+)", item.url)
        if match:
            rows.append([match[1], item.published_at.isoformat(), _excerpt(item.title)[:250].strip(),
                         _excerpt(item.body_text)[:1700].strip()])
    if items and not rows:
        raise ValueError("Unexpected OTR listing URLs")
    return json.dumps({"end": end.isoformat(), "rows": rows}, ensure_ascii=False)


def parse_notices(data: str, end: datetime | None) -> list[CollectedItem]:
    payload = json.loads(data)
    if not end or payload["end"] != end.isoformat() or len(payload["rows"]) > 20:
        raise ValueError("Invalid or stale OTR snapshot")
    items = []
    for vid, stamp, title, body in payload["rows"]:
        posted = datetime.fromisoformat(stamp)
        if (not re.fullmatch(r"[0-9]{1,12}", vid) or not posted.tzinfo or posted > end
                or not title or len(title) > 250 or len(body) > 1700
                or _excerpt(title) != title or _excerpt(body) != body):
            raise ValueError("Invalid OTR listing")
        url = f"https://otr.co.kr/audition/?vid={vid}"
        items.append(CollectedItem(
            source_key=BOARD.key, source_label=BOARD.label, site_name=BOARD.site_name,
            source_kind=BOARD.source_kind, title=title, url=url, published_at=posted,
            summary="", body_text=body, attachments=[], external_urls=[],
            source_weight=BOARD.source_weight, fingerprint=sources._fingerprint(title, url, BOARD.key),
            metadata={"detail_failed": not body},
        ))
    return items


def main() -> None:
    config = load_config(build_parser().parse_args(["--skip-llm"]))
    end = config.delivery_slot(datetime.now(UTC))
    start = config.collection_window_start(end)
    inputs = {}
    try:
        items = sources._collect_source(BOARD, config=config, cutoff=start, now=end)
        rows = [item for item in items if start < item.published_at <= end]
        if rows:
            data = snapshot(rows, end)
            parse_notices(data, end)
            inputs["otr_snapshot"] = data
    except Exception as exc:
        # Still wake the hosted workflow, which can retry the board and collect news.
        if sys.stderr:
            print(f"Local OTR unavailable: {type(exc).__name__}", file=sys.stderr)
    result = subprocess.run(
        ["gh", "workflow", "run", "daily-monitor.yml", "--repo", REPOSITORY, "--ref", "main", "--json"],
        input=json.dumps(inputs, ensure_ascii=False).encode("utf8"), check=True,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0), timeout=60, capture_output=True,
    )
    if sys.stdout:
        print(result.stdout.decode("utf8").strip())


if __name__ == "__main__":
    main()
