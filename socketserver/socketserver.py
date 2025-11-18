"""Stream movie rating samples to Telegraf using saner timestamp precision."""
from __future__ import annotations

import csv
import os
import random
import socket
import time
from contextlib import closing
from pathlib import Path
from typing import Iterator

HOST = os.getenv("TELEGRAF_HOST", "telegraf")
PORT = int(os.getenv("TELEGRAF_PORT", "10000"))
RATINGS_FILE = Path(os.getenv("RATINGS_FILE", "/data/ratings.csv"))
# Delay between messages so we don't flood Telegraf; tweak via env if needed.
EMIT_DELAY_RANGE = (
    float(os.getenv("EMIT_DELAY_MIN", "0.02")),
    float(os.getenv("EMIT_DELAY_MAX", "0.06")),
)
# Influx accepts nanosecond timestamps, but whole seconds are plenty here.
TIMESTAMP_MULTIPLIER = 1


def line_protocol_rows(source: Path) -> Iterator[str]:
    """Yield Influx line protocol rows parsed from the ratings CSV."""

    with source.open("r", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            try:
                user_id = row["userId"].strip()
                movie_id = row["movieId"].strip()
                rating = float(row["rating"].strip())
                timestamp_sec = float(row["timestamp"].strip())
            except (KeyError, ValueError, AttributeError):
                continue  # Skip malformed rows.

            timestamp_seconds = int(timestamp_sec * TIMESTAMP_MULTIPLIER)
            tags = f"userId={user_id},movieId={movie_id}"
            yield f"ratings,{tags} rating={rating} {timestamp_seconds}\n"


def send_metrics() -> None:
    if not RATINGS_FILE.exists():
        raise FileNotFoundError(f"Ratings file not found: {RATINGS_FILE}")

    with closing(socket.create_connection((HOST, PORT))) as sock:
        for lp in line_protocol_rows(RATINGS_FILE):
            print(lp.strip())
            sock.sendall(lp.encode("utf-8"))
            time.sleep(random.uniform(*EMIT_DELAY_RANGE))


def main() -> None:
    try:
        send_metrics()
    except Exception as exc:  # pragma: no cover - runtime helper
        raise SystemExit(f"socketserver failed: {exc}") from exc


if __name__ == "__main__":
    main()
