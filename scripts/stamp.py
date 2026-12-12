#!/usr/bin/env python3
"""Stamps WebSocket frames with their arrival time.

    python3 -I -u scripts/stamp.py [SECONDS]

Reads frames from stdin, one per line, and writes JSONL lines
{"t_ms": <unix ms>, "raw": "<frame>"}: the format of the replay source in
SPEC §5.5. Given a positive SECONDS, it stops at the first frame that arrives
after that time.
"""
import json
import sys
import time

NS_PER_MS = 1_000_000


def main() -> None:
    """Stamps the frames on stdin until it ends or the time is up."""
    seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 0.0
    deadline = time.monotonic() + seconds if seconds > 0 else None
    for raw in sys.stdin.buffer:
        # The clock is read first: t_ms is the arrival, not the time of writing.
        t_ms = time.time_ns() // NS_PER_MS
        sys.stdout.write(recording_line(t_ms, raw))
        sys.stdout.flush()
        if deadline is not None and time.monotonic() >= deadline:
            break


def recording_line(t_ms: int, raw: bytes) -> str:
    """Returns the JSONL line of a frame that arrived at t_ms."""
    frame = raw.rstrip(b"\r\n").decode("utf-8", "replace")
    return json.dumps({"t_ms": t_ms, "raw": frame}, ensure_ascii=False) + "\n"


if __name__ == "__main__":
    main()
