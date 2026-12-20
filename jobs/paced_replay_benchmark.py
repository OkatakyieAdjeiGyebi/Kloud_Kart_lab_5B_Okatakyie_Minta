#!/usr/bin/env python3
"""Replay exact landed CSV bytes at a controlled event rate."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import time
from pathlib import Path


def count_data_rows(records: list[list[str]]) -> int:
    """Count CSV records, excluding the known event header when present."""
    if records and records[0] and records[0][0].strip().lower() == "event_id":
        return max(0, len(records) - 1)
    return len(records)


def pace_replay(source: Path, output: Path, rate: float) -> None:
    """Copy CSV files byte for byte while pacing their cumulative row count."""
    if rate <= 0:
        raise ValueError("--rate must be greater than zero")

    output.mkdir(parents=True, exist_ok=True)
    files = sorted(source.glob("*.csv"), key=lambda path: path.name)
    started_at = time.monotonic()
    rows_total = 0
    content_digests: list[str] = []

    for index, source_file in enumerate(files, start=1):
        content = source_file.read_bytes()
        text = content.decode("utf-8-sig", errors="replace")
        records = list(csv.reader(io.StringIO(text, newline="")))
        rows_total += count_data_rows(records)

        output_file = output / f"replay_{index:04d}_{source_file.name}"
        temporary_file = output_file.with_suffix(output_file.suffix + ".partial")
        temporary_file.write_bytes(content)
        temporary_file.replace(output_file)
        content_digests.append(hashlib.sha256(content).hexdigest())

        target_elapsed = rows_total / rate
        delay = target_elapsed - (time.monotonic() - started_at)
        if delay > 0:
            time.sleep(delay)

        if index % 20 == 0:
            elapsed = max(time.monotonic() - started_at, 1e-9)
            print(
                f"files={index}/{len(files)} rows={rows_total} "
                f"paced_rate={rows_total / elapsed:.2f}/s",
                flush=True,
            )

    elapsed = max(time.monotonic() - started_at, 1e-9)
    manifest = hashlib.sha256("".join(content_digests).encode()).hexdigest()
    print(
        f"files={len(files)} rows={rows_total} elapsed_seconds={elapsed:.3f} "
        f"achieved_rate={rows_total / elapsed:.3f}/s",
        flush=True,
    )
    print(f"content_manifest_sha256={manifest}", flush=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Replay exact landed CSV bytes at a controlled event rate."
    )
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--rate", type=float, default=27.0)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    pace_replay(args.source, args.out, args.rate)


if __name__ == "__main__":
    main()
