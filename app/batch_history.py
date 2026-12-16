"""Read current and legacy batch history without changing archived files."""
from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any


def parse_batch_time(value: object) -> datetime | None:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{8}_[0-9]{6}(?:_[0-9]{1,6})?", value):
        return None
    try:
        return datetime.strptime(value, "%Y%m%d_%H%M%S_%f" if len(value) > 15 else "%Y%m%d_%H%M%S")
    except ValueError:
        return None


def folder_time(folder: Path) -> datetime | None:
    return parse_batch_time(folder.name.removeprefix("batch_"))


def batch_sort_time(folder: Path) -> datetime:
    # Copying or updating a batch changes its mtime, even for an old reprint.
    return folder_time(folder) or datetime.fromtimestamp(folder.stat().st_mtime)


def read_batch_report(path: Path) -> dict[str, Any]:
    try:
        report = json.loads(path.read_text(encoding="utf-8-sig"))
        if not isinstance(report, dict):
            raise ValueError("Expected a batch report")
        rows = report.get("results", [])
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise ValueError("Invalid batch results")
        return report
    except (OSError, ValueError) as error:
        raise ValueError(f"Cannot read {path.parent.name}/{path.name}. Restore the report from backup.") from error
