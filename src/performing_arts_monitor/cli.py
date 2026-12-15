from __future__ import annotations

import os

from performing_arts_monitor.otr_dispatch import parse_notices
from performing_arts_monitor.config import build_parser, load_config
from performing_arts_monitor.pipeline import run_pipeline


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    config = load_config(args)
    snapshot = os.getenv("OTR_SNAPSHOT")
    run_dir = run_pipeline(
        config, slot_end=args.slot_end,
        otr_items=parse_notices(snapshot, args.slot_end) if snapshot else None,
        supplement=os.getenv("OTR_SUPPLEMENT") == "true",
    )
    print(f"Performing arts monitor build completed: {run_dir}")
