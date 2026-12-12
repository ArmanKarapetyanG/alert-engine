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


def main() -> None:
    seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 0.0
    deadline = time.monotonic() + seconds if seconds > 0 else None

    for raw in sys.stdin.buffer:
        # The clock is read first: t_ms is the arrival, not the time of writing.
        t_ms = time.time_ns() // 1_000_000

        frame = raw.rstrip(b"\r\n").decode("utf-8", "replace")
        sys.stdout.write(json.dumps({"t_ms": t_ms, "raw": frame}, ensure_ascii=False) + "\n")
        sys.stdout.flush()

        if deadline is not None and time.monotonic() >= deadline:
            break


if __name__ == "__main__":
    main()
