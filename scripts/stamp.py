#!/usr/bin/env python3
"""Stamps WebSocket frames read from stdin (one per line) with their arrival time.

Writes JSONL lines {"t_ms": <unix ms>, "raw": "<frame>"} — the format of the
replay source in SPEC §5.5. Stops after the given number of seconds.
"""
import json
import sys
import time


def main() -> None:
    seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 0.0
    deadline = time.monotonic() + seconds if seconds > 0 else None
    out = sys.stdout
    for raw in sys.stdin.buffer:
        t_ms = time.time_ns() // 1_000_000
        frame = raw.rstrip(b"\r\n").decode("utf-8", "replace")
        out.write(json.dumps({"t_ms": t_ms, "raw": frame}, ensure_ascii=False) + "\n")
        out.flush()
        if deadline is not None and time.monotonic() >= deadline:
            break


if __name__ == "__main__":
    main()
