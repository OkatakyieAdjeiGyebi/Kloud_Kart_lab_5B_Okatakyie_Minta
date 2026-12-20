#!/usr/bin/env python3
"""Profile event-ID reuse and payload conflicts in landed CSV files."""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import shopper_activity as job


def profile_folder(folder: Path) -> dict[str, int]:
    files = sorted(folder.glob("events_*.csv"), key=lambda path: path.name)
    by_event_id: dict[str, list[tuple[str, str]]] = defaultdict(list)
    input_rows = 0
    valid_rows = 0
    quarantined_rows = 0

    for source_file in files:
        landed_at = datetime.fromtimestamp(
            source_file.stat().st_mtime, tz=timezone.utc
        )
        valid, quarantined, _ = job.parse_file(
            str(source_file), landed_at, source_file.read_bytes()
        )
        input_rows += len(valid) + len(quarantined)
        valid_rows += len(valid)
        quarantined_rows += len(quarantined)
        for row in valid:
            by_event_id[row[0]].append((row[1], row[8]))

    repeated = [rows for rows in by_event_id.values() if len(rows) > 1]
    conflicts = [
        rows for rows in repeated if len({payload_hash for payload_hash, _ in rows}) > 1
    ]
    conflicting_rows = sum(
        sum(payload_hash != rows[0][0] for payload_hash, _ in rows)
        for rows in conflicts
    )
    purchase_conflicts = sum(
        event_type == "purchase" and payload_hash != rows[0][0]
        for rows in conflicts
        for payload_hash, event_type in rows
    )

    return {
        "files": len(files),
        "input_rows": input_rows,
        "valid_rows": valid_rows,
        "quarantined_rows": quarantined_rows,
        "distinct_event_ids": len(by_event_id),
        "repeated_id_rows_after_first": sum(len(rows) - 1 for rows in repeated),
        "event_ids_with_multiple_payloads": len(conflicts),
        "rows_with_payload_different_from_first": conflicting_rows,
        "purchase_rows_with_payload_different_from_first": purchase_conflicts,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path, required=True)
    args = parser.parse_args()
    print(profile_folder(args.folder))


if __name__ == "__main__":
    main()
