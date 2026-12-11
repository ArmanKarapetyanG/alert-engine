#!/usr/bin/env python3
"""Tests for scripts/feedstats.py:  python3 -I scripts/feedstats_test.py

Synthetic cases cover the shapes a new feed can bring. FridayRecording checks
the facts SPEC §5.1 records from .recordings/td-fri-1800s.jsonl ("запись
11.12"); it is skipped where the recording is absent, as it is not in git.
RecordFeed runs scripts/record-feed.sh with a fake websocat that only logs its
arguments: no network, and $HOME is a temporary directory with a dummy key.
"""
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "feedstats.py")
RECORD = os.path.join(HERE, "record-feed.sh")
RECORDING = os.path.join(os.path.dirname(HERE), ".recordings", "td-fri-1800s.jsonl")

# -I keeps the script directory off sys.path: load the module by its path,
# without leaving a __pycache__ in scripts/.
sys.dont_write_bytecode = True
_spec = importlib.util.spec_from_file_location("feedstats", SCRIPT)
feedstats = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(feedstats)

T0 = 1796982474000  # an arrival time on a whole second, Unix ms
M0 = 1796982420     # a minute start, Unix s


def line(t_ms, frame):
    """One recording line; frame is a JSON value, or a str taken as the raw text."""
    raw = frame if isinstance(frame, str) else json.dumps(frame)
    return json.dumps({"t_ms": t_ms, "raw": raw}) + "\n"


def tick(symbol, price, ts=M0, **extra):
    event = {"event": "price", "symbol": symbol, "timestamp": ts, "price": price}
    event.update(extra)
    return event


def iso(ms, digits=3, zone="Z", sep="T"):
    """Unix ms as ISO 8601 text: fraction of the given digits (ms, zero-padded), zone suffix."""
    text = feedstats.utc(ms)  # 2026-12-11T09:47:53.750Z
    fraction = (text[20:23] + "000000")[:digits]
    return text[:10] + sep + text[11:19] + ("." + fraction if digits else "") + zone


def strict(constant):
    raise ValueError("not JSON: %s" % constant)


def run_cli(*args, stdin=None):
    return subprocess.run([sys.executable, "-I", SCRIPT] + list(args), input=stdin,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120)


class Case(unittest.TestCase):
    def analyze(self, lines, **options):
        analyzer = feedstats.Analyzer(**options)
        for item in lines:
            analyzer.add_line(item.encode() if isinstance(item, str) else item)
        rep = analyzer.report(source="test")
        ov = rep["overview"]
        self.assertEqual(ov["analyzer_errors"], 0, ov["analyzer_error_example"])
        self.text = feedstats.render(rep)  # both outputs must work for every input
        json.dumps(rep, sort_keys=True)
        return rep

    def assertHint(self, rep, fragment):
        self.assertTrue(any(fragment in h for h in rep["hints"]),
                        "no hint with %r in %r" % (fragment, rep["hints"]))

    def assertNoHint(self, rep, fragment):
        self.assertFalse(any(fragment in h for h in rep["hints"]),
                         "unexpected hint with %r in %r" % (fragment, rep["hints"]))


class InputShapes(Case):
    def test_empty_file(self):
        rep = self.analyze([])
        ov = rep["overview"]
        self.assertEqual((ov["input_lines"], ov["frames"], ov["bad_lines"]), (0, 0, 0))
        self.assertIsNone(ov["span"]["seconds"])
        self.assertIsNone(ov["frame_bytes"]["median"])
        self.assertEqual(rep["rates"]["max_frames_1s"], 0)
        self.assertIsNone(rep["rates"]["frames_per_s"])
        self.assertHint(rep, "no frames")
        for section in ("Overview", "Events", "Rates", "Time", "Fields", "Hints"):
            self.assertIn(section, self.text)

    def test_garbage_lines_are_counted_and_skipped(self):
        bad = [
            "not json\n",
            "\n",
            '{"t_ms": "x", "raw": "{}"}\n',
            '{"t_ms": 1, "raw": 5}\n',
            "42\n",                              # JSON, neither a recording line nor a frame
            '{"t_ms": NaN, "raw": "{}"}\n',
            '{"t_ms": 1e400, "raw": "{}"}\n',
            '{"t_ms": -5, "raw": "{}"}\n',
            b"\xff\xfe\x00 not utf-8\n",
            line(T0, tick("BTC/USD", 1.0))[:40],  # a cut line
        ]
        good = [
            line(T0, "hello"),                   # not JSON
            line(T0 + 1, ""),                    # empty frame
            line(T0 + 2, "[" * 100000),          # nested beyond the parser's limit
            line(T0 + 3, "\ud800"),              # lone surrogate as the frame text
            line(T0 + 4, "42"),                  # JSON, not an object
            line(T0 + 5, '"\\ud800 text"'),      # JSON string with a lone surrogate
            line(T0 + 6, tick("\x1b[31mRED", 1.0)),
            "[1, 2]\n",                          # a raw array frame, without {t_ms, raw}
        ]
        rep = self.analyze(bad + good)
        ov = rep["overview"]
        self.assertEqual(ov["input_lines"], len(bad) + len(good))
        self.assertEqual(ov["bad_lines"], len(bad))
        self.assertEqual(ov["bad_line_example"], "not json")
        self.assertEqual(ov["frames"], len(good))
        self.assertEqual(ov["raw_frame_lines"], 1)
        self.assertEqual(ov["non_json_frames"], 4)
        self.assertEqual(ov["non_json_example"], "hello")
        self.assertEqual(ov["non_object_values"], 4)
        self.assertEqual(rep["rates"]["price_ticks"], 1)
        self.assertEqual(ov["frame_bytes"]["min"], 0)
        self.assertNotIn("\x1b", self.text)
        self.assertHint(rep, "4 frames are not JSON")
        self.assertHint(rep, "10 input lines skipped")
        self.assertNoHint(rep, "cut")  # the cut line is not the last one

    def test_cut_last_line(self):
        lines = [line(T0 + i, tick("A", 1.0)) for i in range(3)]
        rep = self.analyze(lines + [lines[0][:30]])
        self.assertEqual(rep["overview"]["bad_lines"], 1)
        self.assertHint(rep, "the last input line is cut")
        self.assertNoHint(rep, "skipped as unreadable")
        rep = self.analyze([lines[0][:30]] + lines)
        self.assertHint(rep, "1 input lines skipped as unreadable")
        self.assertNoHint(rep, "cut")

    def test_raw_frames_without_arrival_times(self):
        """A websocat | tee dump (PLAN §1.2): frames without the {t_ms, raw} wrapper."""
        frames = [
            {"event": "subscribe-status", "status": "ok", "success": [{"symbol": "A"}],
             "fails": None},
            tick("A", 1.0), tick("A", 1.0), tick("B", 2.0, ts=M0 + 60),
            {"event": "heartbeat", "status": "ok"},
            [tick("A", 1.5, ts=M0 + 60)],
        ]
        rep = self.analyze(["pong\n"] + [json.dumps(f) + "\n" for f in frames])
        ov, ev, rt, tm = rep["overview"], rep["events"], rep["rates"], rep["time"]
        self.assertEqual((ov["bad_lines"], ov["raw_frame_lines"], ov["frames"]), (1, 6, 6))
        self.assertEqual((ov["span"]["seconds"], ov["array_frames"]), (None, 1))
        self.assertEqual((ev["heartbeat_replies"], ev["subscribe_status"][0]["at_s"]), (1, None))
        self.assertEqual((rt["price_ticks"], rt["symbols"]["A"]["ticks"]), (4, 3))
        self.assertEqual(rt["symbols"]["A"]["repeat_share"], 0.5)
        self.assertIsNone(rt["symbols"]["A"]["gap_median_s"])
        self.assertIsNone(rt["ticks_per_s"])
        self.assertEqual((tm["unit"], tm["values"], tm["lag_s"]["median"]), ("s", 4, None))
        self.assertEqual(rep["fields"]["fields"]["price"]["count"], 4)
        self.assertHint(rep, "6 input lines are raw frames, not {t_ms, raw}")
        self.assertNoHint(rep, "no frames")
        self.assertNoHint(rep, "over - s")
        self.assertIn("raw frames", self.text)

    def test_not_a_recording(self):
        rep = self.analyze(["hello\n", "world\n"])
        self.assertHint(rep, "no frames: no input line is a recording line or a JSON frame")
        self.assertNoHint(rep, "the feed sent nothing")

    def test_arrays_of_events(self):
        rep = self.analyze([
            line(T0, [tick("A", 1.0), tick("B", 2.0), tick("A", 1.5)]),
            line(T0 + 10, []),
            line(T0 + 20, [tick("A", 1.5), 7, {"event": "heartbeat", "status": "ok"}]),
            line(T0 + 30, tick("B", 2.0)),
        ])
        ov, ev, rt = rep["overview"], rep["events"], rep["rates"]
        self.assertEqual((ov["frames"], ov["array_frames"], ov["array_max_events"]), (4, 3, 3))
        self.assertEqual(ov["non_object_values"], 1)
        self.assertEqual(ev["total"], 6)
        self.assertEqual(ev["heartbeat_replies"], 1)
        self.assertEqual(rt["price_ticks"], 5)
        self.assertEqual(rt["symbols"]["A"]["ticks"], 3)
        self.assertEqual(rt["symbols"]["A"]["repeat_share"], 0.5)
        self.assertEqual(rt["symbols"]["B"]["repeat_share"], 1.0)
        self.assertHint(rep, "arrays present (3 frames, up to 3 events)")

    def test_no_arrays_no_array_hint(self):
        rep = self.analyze([line(T0, tick("A", 1.0))])
        self.assertNoHint(rep, "arrays")


class Timestamps(Case):
    def ticks_with(self, convert):
        """Five ticks, each 250 ms after its timestamp; convert maps Unix ms to the field."""
        return [line(T0 + 1000 * i, tick("A", 1.0 + i, ts=convert(T0 + 1000 * i - 250)))
                for i in range(5)]

    def test_units_by_digit_count(self):
        cases = [
            ("ms", 13, lambda ms: ms),
            ("us", 16, lambda ms: ms * 1000),
            ("ns", 19, lambda ms: ms * 1000000),
        ]
        for unit, digits, convert in cases:
            with self.subTest(unit=unit):
                tm = self.analyze(self.ticks_with(convert))["time"]
                self.assertEqual(tm["unit"], unit)
                self.assertEqual(tm["digits"], {str(digits): 5})
                self.assertEqual(tm["lag_s"]["min"], 0.25)
                self.assertEqual(tm["lag_s"]["max"], 0.25)
                self.assertEqual(tm["granularity"], "whole milliseconds")

    def test_ms_hint(self):
        rep = self.analyze(self.ticks_with(lambda ms: ms))
        self.assertHint(rep, "timestamp is Unix ms, not seconds")
        self.assertNoHint(rep, "truncated")

    def test_fractional_seconds_strings_and_iso(self):
        cases = [
            ("float seconds", lambda ms: ms / 1000, "s"),
            ("string seconds", lambda ms: "%.3f" % (ms / 1000), "s"),
            ("ISO 8601", lambda ms: feedstats.utc(ms), "iso"),
        ]
        for name, convert, unit in cases:
            with self.subTest(name):
                tm = self.analyze(self.ticks_with(convert))["time"]
                self.assertEqual(tm["unit"], unit)
                self.assertEqual(tm["values"], 5)
                self.assertAlmostEqual(tm["lag_s"]["median"], 0.25, places=3)

    def test_unusable_and_missing(self):
        events = [tick("A", 1.0, ts=v) for v in (None, "soon", True, [1], 1e400)]
        events.append({"event": "price", "symbol": "A", "price": 1.0})
        rep = self.analyze([line(T0 + i, e) for i, e in enumerate(events)])
        tm = rep["time"]
        self.assertEqual((tm["values"], tm["unusable"], tm["missing"]), (0, 5, 1))
        self.assertEqual(tm["unusable_example"], "null")
        self.assertHint(rep, "timestamp missing in 1 and unusable in 5")

    def test_unusable_value_is_shown(self):
        rep = self.analyze([line(T0 + i, tick("A", 1.0, ts="11/12/2026 09:47")) for i in range(3)])
        self.assertHint(rep, 'unusable in 3 price events (first: "11/12/2026 09:47")')
        self.assertIn('"11/12/2026 09:47"', self.text)

    def test_more_than_19_digits_is_not_unix_time(self):
        # 19 digits of ns reach the year 2286; longer numbers fit no unit.
        values = [10 ** 400, 2 * 10 ** 400, -17 * 10 ** 316, 10 ** 317, 10 ** 317, 10 ** 19,
                  -10 ** 19, 1e300, 1.5e19, "1" + "0" * 30]
        rep = self.analyze([line(T0 + i, tick("A", 1.0, ts=v)) for i, v in enumerate(values)])
        tm = rep["time"]
        self.assertEqual((tm["values"], tm["unusable"], tm["digits"]), (0, len(values), {}))
        self.assertHint(rep, "unusable in %d price events" % len(values))
        tm = self.analyze([line(T0, tick("A", 1.0, ts=10 ** 19 - 1))])["time"]
        self.assertEqual((tm["unit"], tm["digits"]), ("ns", {"19": 1}))

    def test_iso_8601_variants(self):
        cases = [
            ("RFC3339Nano, Go's time.Time", lambda ms: iso(ms, 9)),
            ("2-digit fraction", lambda ms: iso(ms, 2)),
            ("4-digit fraction, +0000", lambda ms: iso(ms, 4, "+0000")),
            ("+05:30", lambda ms: iso(ms + 19800000, 3, "+05:30")),
            ("-0800, space", lambda ms: iso(ms - 28800000, 6, "-0800", " ")),
            ("lowercase t and z", lambda ms: iso(ms, 7, "z", "t")),
            ("no zone is UTC", lambda ms: iso(ms, 3, "")),
            ("JavaScript toISOString", lambda ms: iso(ms, 3)),
        ]
        for name, convert in cases:
            with self.subTest(name):
                rep = self.analyze(self.ticks_with(convert))
                tm = rep["time"]
                self.assertEqual((tm["unit"], tm["values"], tm["unusable"]), ("iso", 5, 0))
                self.assertEqual(tm["lag_s"]["min"], 0.25)
                self.assertEqual(tm["lag_s"]["max"], 0.25)
                self.assertHint(rep, 'ISO 8601 string, e.g. "%s"' % convert(T0 - 250))
        tm = self.analyze(self.ticks_with(lambda ms: iso(ms, 9)[:-4] + "123Z"))["time"]
        self.assertEqual((tm["values"], tm["granularity"]), (5, "nanoseconds"))

    def test_iso_8601_rejects(self):
        for text in ("2026-12-11", "2026-13-01T00:00:00Z", "2026-12-11T09:47:54.0123456789Z",
                     "2026-12-11T09:47:54+24:00", "2026-12-11T09:47:54 UTC",
                     "٢٠٢٦-12-11T09:47:54Z"):
            with self.subTest(text):
                tm = self.analyze([line(T0, tick("A", 1.0, ts=text))])["time"]
                self.assertEqual((tm["values"], tm["unusable"]), (0, 1))

    def test_decreasing_within_a_symbol(self):
        a = [M0, M0 + 5, M0 + 3, M0 + 10, M0 - 10]  # back 2 s, then back 20 s
        lines = []
        for i, ts in enumerate(a):
            lines.append(line(T0 + 100 * i, tick("A", 1.0, ts=ts)))
            lines.append(line(T0 + 100 * i + 50, tick("B", 1.0, ts=M0 + 100)))  # higher, other symbol
        rep = self.analyze(lines)
        tm = rep["time"]
        self.assertEqual(tm["decreases"], 2)
        self.assertEqual(tm["max_decrease_s"], 20)
        self.assertEqual(tm["pairs"], 8)
        self.assertAlmostEqual(tm["same_as_previous_share"], 4 / 8)
        self.assertHint(rep, "LATE_POLICY=accept")

    def test_rare_decrease_keeps_drop(self):
        stamps = list(range(M0, M0 + 1000))
        stamps[500] = stamps[499] - 1
        rep = self.analyze([line(T0 + i, tick("A", 1.0, ts=ts)) for i, ts in enumerate(stamps)])
        self.assertEqual(rep["time"]["decreases"], 1)
        self.assertHint(rep, "at 1 of 999 ticks (up to 1 s): rare, keep LATE_POLICY=drop")

    def test_never_decreasing(self):
        rep = self.analyze([line(T0 + i, tick("A", 1.0, ts=M0 + i)) for i in range(3)])
        self.assertHint(rep, "never decreases")

    def test_minute_timestamps_and_new_values(self):
        def at(seconds_after_m0, symbol, minute):
            return line((M0 + seconds_after_m0) * 1000, tick(symbol, 1.0, ts=M0 + 60 * minute))
        rep = self.analyze([
            at(5, "A", 0), at(7, "B", 0),
            at(61.5, "A", 1), at(64, "B", 1),   # minute 1 starts 1.5 s late; B 4 s
            at(121.2, "B", 2), at(126, "A", 2),  # minute 2 starts 1.2 s late; A 6 s
        ])
        tm = rep["time"]
        self.assertEqual(tm["granularity_s"], 60)
        self.assertEqual(tm["granularity"], "multiples of 60 s")
        self.assertEqual(tm["minute_multiple_share"], 1.0)
        self.assertEqual(tm["new_values"], 2)
        self.assertEqual((tm["new_value_lag_s"]["min"], tm["new_value_lag_s"]["max"]), (1.2, 1.5))
        self.assertEqual(tm["symbol_new_values"], 4)
        self.assertEqual((tm["symbol_new_value_lag_s"]["min"],
                          tm["symbol_new_value_lag_s"]["max"]), (1.2, 6.0))
        self.assertEqual((tm["lag_s"]["min"], tm["lag_s"]["max"]), (1.2, 7.0))
        self.assertHint(rep, "timestamp truncated to minutes: use receive time for windows and cooldown")

    def test_one_value_in_a_short_probe(self):
        rep = self.analyze([line(T0 + 1000 * i, tick("A", 1.0)) for i in range(12)])
        self.assertIsNone(rep["time"]["granularity_s"])
        self.assertHint(rep, "timestamp never changed in 12 ticks")


class Prices(Case):
    def test_string_and_number(self):
        prices = ["1.0850", 1.0851, "1.0851", "abc", None, True, -1]
        rep = self.analyze([line(T0 + i, tick("A", p)) for i, p in enumerate(prices)])
        fl = rep["fields"]
        self.assertEqual(fl["fields"]["price"]["types"],
                         {"string": 3, "number": 2, "null": 1, "other": 1})
        self.assertEqual(fl["price_invalid"], 4)
        sym = rep["rates"]["symbols"]["A"]
        self.assertEqual((sym["repeats"], sym["repeat_share"]), (1, 0.5))  # "1.0851" == 1.0851
        self.assertHint(rep, "price is a JSON string in 42.9 % of price events")
        self.assertHint(rep, "4 price events have no positive finite price")

    def test_all_strings(self):
        rep = self.analyze([line(T0 + i, tick("A", "1.5")) for i in range(3)])
        self.assertHint(rep, "price is a JSON string: decode it from a string")

    def test_numbers_only(self):
        rep = self.analyze([line(T0 + i, tick("A", 1.5)) for i in range(3)])
        self.assertNoHint(rep, "JSON string")

    def test_repeats(self):
        lines = [line(T0 + i, tick("A", p)) for i, p in enumerate([1, 1, 2, 2, 2, 3])]
        lines.append(line(T0 + 10, tick("B", 5)))
        rep = self.analyze(lines)
        rt = rep["rates"]
        self.assertEqual(rt["symbols"]["A"]["repeats"], 3)
        self.assertEqual(rt["symbols"]["A"]["repeat_share"], 0.6)
        self.assertIsNone(rt["symbols"]["B"]["repeat_share"])
        self.assertEqual(rt["repeat_share"], 0.6)
        self.assertHint(rep, "60 % of ticks repeat the previous price")


class Rates(Case):
    def test_sliding_100ms_window(self):
        # Calendar 100 ms buckets hold 3 at most; the window 950..1049 holds 4.
        rep = self.analyze([line(T0 + d, tick("A", 1.0)) for d in (900, 950, 960, 1020, 1040, 1200)])
        rt = rep["rates"]
        self.assertEqual(rt["max_frames_100ms"], 4)
        self.assertEqual(rt["max_frames_1s"], 6)

    def test_window_is_half_open(self):
        rep = self.analyze([line(T0 + d, tick("A", 1.0)) for d in (0, 100, 200, 1200)])
        self.assertEqual(rep["rates"]["max_frames_100ms"], 1)
        self.assertEqual(rep["rates"]["max_frames_1s"], 3)
        rep = self.analyze([line(T0 + d, tick("A", 1.0)) for d in (0, 99)])
        self.assertEqual(rep["rates"]["max_frames_100ms"], 2)

    def test_arrival_going_back_uses_sorted_times(self):
        rep = self.analyze([line(T0 + d, tick("A", 1.0)) for d in (0, 50, 500, 60)])
        self.assertEqual(rep["overview"]["arrival_backwards"], 1)
        self.assertEqual(rep["rates"]["max_frames_100ms"], 3)
        self.assertHint(rep, "arrival time goes back at 1 frames")

    def test_rates_and_gaps(self):
        # A every second for 10 s, B every 2 s; span 10 s.
        lines = [line(T0 + 1000 * i, tick("A", 1.0 + i)) for i in range(11)]
        lines += [line(T0 + 2000 * i + 5, tick("B", 2.0)) for i in range(5)]
        lines.sort(key=lambda l: json.loads(l)["t_ms"])
        rt = self.analyze(lines)["rates"]
        self.assertEqual(rt["symbols"]["A"]["ticks_per_s"], 1.1)
        self.assertEqual(rt["symbols"]["A"]["gap_median_s"], 1.0)
        self.assertEqual(rt["symbols"]["B"]["gap_max_s"], 2.0)
        self.assertEqual(rt["ticks_per_s"], 1.6)
        self.assertEqual(rt["frames_per_s"], 1.6)
        self.assertEqual(list(rt["symbols"]), ["A", "B"])


class Events(Case):
    def subscribe(self, fails, status="ok"):
        event = {"event": "subscribe-status", "status": status,
                 "success": [{"symbol": "BTC/USD"}, {"symbol": "AAPL"}]}
        if fails != "missing":
            event["fails"] = fails
        return event

    def test_subscribe_status_fails_null(self):
        rep = self.analyze([line(T0, self.subscribe(None)), line(T0 + 950, tick("BTC/USD", 1.0))])
        ev = rep["events"]
        status = ev["subscribe_status"][0]
        self.assertEqual((status["status"], status["fails_kind"], status["fails"]), ("ok", "null", None))
        self.assertEqual(status["success"], ["BTC/USD", "AAPL"])
        self.assertEqual(ev["first_price_after_subscribe_s"], 0.95)
        self.assertEqual(rep["rates"]["subscribed_without_ticks"], ["AAPL"])
        self.assertHint(rep, "fails is null, not []")
        self.assertIn("fails null (not [])", self.text)

    def test_subscribe_status_fails_list_and_empty(self):
        rep = self.analyze([line(T0, self.subscribe([{"symbol": "ETH/USD"}], "warning")),
                            line(T0 + 1, self.subscribe([])),
                            line(T0 + 2, self.subscribe("missing"))])
        kinds = [s["fails_kind"] for s in rep["events"]["subscribe_status"]]
        self.assertEqual(kinds, ["list", "empty", "missing"])
        self.assertEqual(rep["events"]["subscribe_status"][0]["fails"], ["ETH/USD"])
        self.assertHint(rep, "rejected by subscribe: ETH/USD")
        self.assertNoHint(rep, "fails is null")

    def test_unknown_types_and_no_event_field(self):
        long_event = {"event": "news", "text": "x" * 500}
        rep = self.analyze([
            line(T0, long_event),
            line(T0 + 1, long_event),
            line(T0 + 2, {"event": 5}),
            line(T0 + 3, {"symbol": "A", "price": 1.0, "timestamp": M0}),  # price event without "event"
            line(T0 + 4, {"hello": "world"}),
            line(T0 + 5, {"event": "heartbeat", "status": "ok"}),
            line(T0 + 6, {"event": "heartbeat", "status": "error"}),
        ])
        ev = rep["events"]
        self.assertEqual(ev["unknown"]["news"]["count"], 2)
        self.assertEqual(len(ev["unknown"]["news"]["example"]), 200)
        self.assertEqual(ev["unknown"]["(number) 5"]["count"], 1)
        self.assertEqual(ev["no_event_field"], 2)
        self.assertEqual(rep["rates"]["price_ticks"], 1)
        self.assertEqual(ev["heartbeat_status"], {"ok": 1, "error": 1})

    def test_other_field_names(self):
        frames = [line(T0 + 1000 * i, {"type": "tick", "s": "BTC", "p": "1.5", "ts": T0 + 1000 * i - 20})
                  for i in range(3)]
        rep = self.analyze(frames)
        self.assertEqual(rep["rates"]["price_ticks"], 0)
        self.assertHint(rep, "no price events")
        rep = self.analyze(frames, event_field="type", price_event="tick", symbol_field="s",
                           price_field="p", ts_field="ts")
        self.assertEqual(rep["rates"]["symbols"]["BTC"]["ticks"], 3)
        self.assertEqual(rep["time"]["unit"], "ms")
        self.assertHint(rep, "price is a JSON string")
        self.assertIn("price_field=p", self.text)


class Fields(Case):
    def test_presence_overall_and_per_symbol(self):
        rep = self.analyze([
            line(T0, tick("A", 1.0, exchange="X")),
            line(T0 + 1, tick("A", 1.0, exchange="X")),
            line(T0 + 2, tick("A", 1.0)),
            line(T0 + 3, tick("B", 1.0)),
            line(T0 + 4, tick("B", 1.0, exchange=None)),
        ])
        fl = rep["fields"]
        self.assertEqual(fl["fields"]["exchange"]["share"], 0.6)
        self.assertEqual(fl["fields"]["exchange"]["types"], {"string": 2, "null": 1})
        self.assertEqual(fl["fields"]["price"]["share"], 1.0)
        self.assertEqual(fl["partial_by_symbol"], {"A": {"exchange": 0.6667}, "B": {"exchange": 0.5}})
        self.assertHint(rep, "no bid/ask/day_volume")

    def test_bid_ask_and_sequence(self):
        rep = self.analyze([line(T0 + i, tick("A", 1.0, bid=0.9, ask=1.1, seq=i)) for i in range(3)])
        self.assertNoHint(rep, "no bid/ask")
        self.assertHint(rep, 'price events carry "seq"')
        self.assertEqual(rep["fields"]["partial_by_symbol"], {})

    def test_sequence_must_be_an_integer_increasing_within_each_symbol(self):
        def ticks(field, value, n=40):
            return [line(T0 + i, tick("AB"[i % 2], 1.0, **{field: value(i)})) for i in range(n)]
        rep = self.analyze(ticks("seq", lambda i: 1000 + i))  # one counter for the whole stream
        self.assertHint(rep, 'price events carry "seq", increasing within each symbol: fill Tick.Seq')
        self.assertEqual(rep["fields"]["sequence"]["seq"]["increasing"], 38)
        resend = ticks("sequence", lambda i: 3 if i == 100 else i, 202)  # 1 step back in 200
        self.assertHint(self.analyze(resend), 'price events carry "sequence"')
        cases = [
            ("instrument id", "id", lambda i: "instrument-" + "AB"[i % 2], "a string"),
            ("request id", "id", lambda i: 7, "constant within a symbol"),
            ("cycling", "seq", lambda i: i % 3, "increases within a symbol in only 34 % of ticks"),
        ]
        for name, field, value, reason in cases:
            with self.subTest(name):
                rep = self.analyze(ticks(field, value))
                self.assertNoHint(rep, "price events carry")
                self.assertHint(rep, 'field "%s" is not a sequence (%s): leave Tick.Seq 0'
                                % (field, reason))
        rep = self.analyze([line(T0 + i, tick("S%d" % i, 1.0, offset=i)) for i in range(40)])
        self.assertNoHint(rep, "price events carry")
        self.assertHint(rep, 'field "offset": every symbol has one tick, so it may or may not be '
                             'a sequence')


class TextReport(Case):
    def rows(self, n):
        """n unknown event types, n optional fields, 2n symbols: the text must not grow."""
        lines = [line(T0 + i, {"event": "chan-%d" % i, "note": "x" * 300}) for i in range(n)]
        for i in range(10 * n):
            extra = {"f%03d" % k: 1.0 for k in range(n) if (i + k) % 3 == 0}
            lines.append(line(T0 + 1000 + i, tick("S%03d" % (i % (2 * n)), 1.0 + i, **extra)))
        rep = self.analyze(lines)
        return rep, self.text.splitlines()

    def test_every_block_is_capped(self):
        rep, rows = self.rows(60)
        _, more = self.rows(120)
        self.assertEqual(len(rows), len(more), "\n".join(more))
        self.assertLessEqual(len(rows), 75, "\n".join(rows))  # every block full: 72
        self.assertLessEqual(max(len(r) for r in rows + more), 120)
        self.assertEqual(len(rep["events"]["unknown"]), 50)  # --json keeps the detail
        self.assertEqual(len(rep["fields"]["fields"]), 64)
        self.assertEqual(len(rep["fields"]["partial_by_symbol"]), 120)
        self.assertIn("more fields (see --json)", "\n".join(rows))


class NestedFeeds(Case):
    def binance(self):
        """A Binance-style combined stream: an ack, then trades nested in "data"."""
        lines = [line(T0, {"result": None, "id": 1})]
        for i in range(20):
            t = T0 + 100 * (i + 1)
            lines.append(line(t, {"stream": "btcusdt@trade", "data": {
                "e": "trade", "E": t - 20, "s": "BTCUSDT" if i % 2 else "ETHUSDT",
                "p": "%.2f" % (100 + i), "T": t - 25}}))
        return lines

    def test_keys_of_all_events_when_no_price_event_is_found(self):
        rep = self.analyze(self.binance())
        every = rep["fields"]["all_events"]
        self.assertEqual(every["events"], 21)
        self.assertEqual(every["keys"]["data"], {"count": 20, "share": 0.9524, "types": {"object": 20}})
        self.assertEqual(every["keys"]["data.p"]["types"], {"string": 20})
        self.assertEqual(every["keys"]["result"]["types"], {"null": 1})
        self.assertEqual(len(every["examples"]), 2)
        self.assertTrue(every["examples"][0].startswith('{"stream": "btcusdt@trade"'))
        self.assertIn("data.p", self.text)
        self.assertHint(rep, "--ts-field; data.p reads a nested field")

    def test_dotted_paths_read_nested_fields(self):
        rep = self.analyze(self.binance(), event_field="data.e", price_event="trade",
                           symbol_field="data.s", price_field="data.p", ts_field="data.T")
        ev, rt, tm, fl = rep["events"], rep["rates"], rep["time"], rep["fields"]
        self.assertEqual((ev["by_type"], ev["no_event_field"]), ({"trade": 20}, 1))
        self.assertEqual((rt["price_ticks"], rt["symbols"]["BTCUSDT"]["ticks"]), (20, 10))
        self.assertEqual((tm["unit"], tm["lag_s"]["min"], tm["lag_s"]["max"]), ("ms", 0.025, 0.025))
        self.assertEqual(fl["fields"]["data.p"]["types"], {"string": 20})
        self.assertHint(rep, "price is a JSON string")
        self.assertIn("symbol_field=data.s", self.text)

    def test_a_key_with_a_dot_wins_over_the_path(self):
        rep = self.analyze([line(T0, {"symbol": "A", "price.last": 2.0, "price": {"last": "x"}})],
                           price_field="price.last")
        self.assertEqual(rep["rates"]["price_ticks"], 1)
        self.assertEqual(rep["fields"]["price_invalid"], 0)


class CommandLine(unittest.TestCase):
    def test_huge_timestamps_keep_the_report_and_strict_json(self):
        # Once an OverflowError and no report, once a lag median of -Infinity.
        for stamps in ([10 ** 400, 2 * 10 ** 400], [10 ** 317, 10 ** 317]):
            with self.subTest(digits=len(str(stamps[0]))):
                data = "".join(line(T0 + 1000 * i, tick("A", 1.0, ts=v))
                               for i, v in enumerate(stamps)).encode()
                text = run_cli("-", stdin=data)
                self.assertEqual(text.returncode, 0, text.stderr)
                self.assertIn(b"\nHints", text.stdout)
                res = run_cli("--json", "-", stdin=data)
                self.assertEqual(res.returncode, 0, res.stderr)
                rep = json.loads(res.stdout, parse_constant=strict)
                self.assertEqual((rep["time"]["unusable"], rep["overview"]["analyzer_errors"]),
                                 (2, 0))
        self.assertEqual(feedstats.finite({"a": [float("inf"), 1.5], "b": float("nan"), "c": "x"}),
                         {"a": [None, 1.5], "b": None, "c": "x"})

    def test_json_text_and_stdin(self):
        data = "".join(line(T0 + 1000 * i, tick("A", 1.0 + i % 2)) for i in range(5))
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "rec.jsonl")
            with open(path, "w") as f:
                f.write(data)
            res = run_cli("--json", path)
            self.assertEqual(res.returncode, 0, res.stderr)
            rep = json.loads(res.stdout)
            self.assertEqual(sorted(rep), ["events", "fields", "hints", "options", "overview",
                                           "rates", "source", "time"])
            self.assertEqual(rep["rates"]["price_ticks"], 5)
            self.assertEqual(res.stdout.decode(), json.dumps(rep, sort_keys=True, indent=2) + "\n")
            text = run_cli(path)
            self.assertEqual(text.returncode, 0, text.stderr)
            positions = [text.stdout.index(s.encode()) for s in
                         ("\nOverview", "\nEvents", "\nRates", "\nTime", "\nFields", "\nHints")]
            self.assertEqual(positions, sorted(positions))
        piped = run_cli("--json", "-", stdin=data.encode())
        self.assertEqual(piped.returncode, 0, piped.stderr)
        self.assertEqual(json.loads(piped.stdout)["rates"]["price_ticks"], 5)

    def test_empty_and_missing_file(self):
        empty = run_cli("-", stdin=b"")
        self.assertEqual(empty.returncode, 0, empty.stderr)
        self.assertIn(b"no frames", empty.stdout)
        missing = run_cli("/nonexistent/recording.jsonl")
        self.assertEqual(missing.returncode, 1)
        self.assertIn(b"No such file", missing.stderr)


FAKE_WEBSOCAT = '#!/bin/sh\nprintf "%s\\n" "$@" >"$FAKE_WEBSOCAT_LOG"\n'
TD_URL = "wss://ws.twelvedata.com/v1/quotes/price"


@unittest.skipUnless(shutil.which("bash"), "no bash")
class RecordFeed(unittest.TestCase):
    """Which key scripts/record-feed.sh sends where."""

    def websocat_args(self, **env):
        """The arguments the script gives websocat; env adds variables, KEYFILE names a key file."""
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin, home = os.path.join(tmp, "bin"), os.path.join(tmp, "home")
            os.mkdir(fake_bin)
            os.mkdir(home)
            fake, key_file = os.path.join(fake_bin, "websocat"), os.path.join(tmp, "key")
            for path, text in ((fake, FAKE_WEBSOCAT), (os.path.join(home, ".td_key"), "HOMEKEY\n"),
                               (key_file, "FILEKEY\n")):
                with open(path, "w") as f:
                    f.write(text)
            os.chmod(fake, 0o755)
            run_env = {"PATH": fake_bin + os.pathsep + os.environ.get("PATH", ""), "HOME": home,
                       "FAKE_WEBSOCAT_LOG": os.path.join(tmp, "args"), "HEARTBEAT": ""}
            run_env.update((k, v.replace("KEYFILE", key_file)) for k, v in env.items())
            # Only the fake may run: the URLs below are never dialled.
            self.assertEqual(shutil.which("websocat", path=run_env["PATH"]), fake)
            res = subprocess.run(["bash", RECORD, "X", "1", os.path.join(tmp, "out.jsonl")],
                                 env=run_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                 timeout=60)
            self.assertEqual(res.returncode, 0, res.stderr)
            with open(run_env["FAKE_WEBSOCAT_LOG"]) as f:
                args = f.read().splitlines()
        self.assertNotIn("HOMEKEY", res.stderr.decode())  # the key is never printed
        return args

    def headers(self, **env):
        args = self.websocat_args(**env)
        return [args[i + 1] for i, a in enumerate(args) if a == "-H"]

    def test_the_home_key_goes_to_twelve_data_only(self):
        cases = [
            ({}, ["X-TD-APIKEY: HOMEKEY"]),
            ({"TD_WS_URL": "wss://WS.TwelveData.com:443/v1/quotes/price"}, ["X-TD-APIKEY: HOMEKEY"]),
            ({"TD_WS_URL": "ws://127.0.0.1:9/feed"}, []),
            ({"TD_WS_URL": "wss://ws.twelvedata.com.example.org/feed"}, []),
            ({"TD_WS_URL": "wss://example.org/?ws.twelvedata.com"}, []),
            ({"TD_WS_URL": "wss://ws.twelvedata.com@example.org/feed"}, []),
        ]
        for env, expected in cases:
            with self.subTest(env):
                self.assertEqual(self.headers(**env), expected)

    def test_a_named_key_file_goes_anywhere(self):
        local = "ws://127.0.0.1:9/feed"
        self.assertEqual(self.headers(TD_WS_URL=local, TD_KEY_FILE="KEYFILE"),
                         ["X-TD-APIKEY: FILEKEY"])
        self.assertEqual(self.headers(TD_WS_URL=local, TD_KEY_FILE="KEYFILE",
                                      KEY_HEADER="Authorization"), ["Authorization: FILEKEY"])

    def test_empty_or_none_sends_no_key(self):
        for env in ({"TD_KEY_FILE": ""}, {"TD_KEY_FILE": "none"},
                    {"TD_KEY_FILE": "KEYFILE", "KEY_HEADER": ""}):
            with self.subTest(env):
                args = self.websocat_args(**env)
                self.assertNotIn("-H", args)
                self.assertIn(TD_URL, args)


@unittest.skipUnless(os.path.exists(RECORDING), "no .recordings/td-fri-1800s.jsonl (not in git)")
class FridayRecording(unittest.TestCase):
    """SPEC §5.1, rows marked "запись 11.12": 30 minutes of the live stream."""

    @classmethod
    def setUpClass(cls):
        res = run_cli("--json", RECORDING)
        assert res.returncode == 0, res.stderr
        cls.rep = json.loads(res.stdout)
        cls.text = run_cli(RECORDING).stdout.decode()

    def test_rates(self):
        sym = self.rep["rates"]["symbols"]
        for name, rate in (("BTC/USD", 0.92), ("EUR/USD", 0.50), ("XAU/USD", 0.48)):
            self.assertAlmostEqual(sym[name]["ticks_per_s"], rate, delta=0.01, msg=name)
        self.assertEqual(self.rep["rates"]["subscribed_without_ticks"], ["AAPL"])
        self.assertEqual(self.rep["rates"]["price_ticks"], 3433)  # §5.2: "ни в одном из 3433 тиков"

    def test_inter_arrival(self):
        sym = self.rep["rates"]["symbols"]
        for name, gap in (("BTC/USD", 1.0), ("EUR/USD", 2.0), ("XAU/USD", 2.0)):
            self.assertAlmostEqual(sym[name]["gap_median_s"], gap, delta=0.05, msg=name)
        # SPEC: "максимум 4–6,5 с". Measured 4.106 / 6.554 / 5.111 s: the top is 6.6 rounded.
        for name, gap in (("BTC/USD", 4.11), ("EUR/USD", 6.55), ("XAU/USD", 5.11)):
            self.assertAlmostEqual(sym[name]["gap_max_s"], gap, delta=0.01, msg=name)

    def test_repeats(self):
        shares = [self.rep["rates"]["symbols"][s]["repeat_share"]
                  for s in ("BTC/USD", "EUR/USD", "XAU/USD")]
        self.assertEqual((round(100 * min(shares)), round(100 * max(shares))), (23, 34))

    def test_timestamps(self):
        tm = self.rep["time"]
        self.assertEqual(tm["unit"], "s")
        self.assertEqual(tm["granularity_s"], 60)
        self.assertEqual(tm["minute_multiple_share"], 1.0)
        self.assertEqual(tm["decreases"], 0)
        self.assertGreaterEqual(tm["lag_s"]["min"], 1)
        self.assertLessEqual(tm["lag_s"]["max"], 61.5)

    def test_first_tick_of_a_new_minute(self):
        # SPEC: "Первый тик новой минуты приходит через 1,1–6,4 с после её начала".
        # That range is per symbol (EUR/USD is the slow one). Over the whole stream
        # the first tick of every new minute came 1.1–2.1 s after it started.
        sym = self.rep["time"]["symbol_new_value_lag_s"]
        self.assertEqual((round(sym["min"], 1), round(sym["max"], 1)), (1.1, 6.4))
        stream = self.rep["time"]["new_value_lag_s"]
        self.assertEqual((round(stream["min"], 1), round(stream["max"], 1)), (1.1, 2.1))
        self.assertEqual(self.rep["time"]["new_values"], 30)

    def test_frames_per_second(self):
        # SPEC: "Во всём потоке не больше 5 кадров в секунду" holds per calendar
        # second; a sliding 1 s window (what the analyzer reports) catches 6.
        per_second = {}
        with open(RECORDING, "rb") as f:
            for raw in f:
                sec = json.loads(raw)["t_ms"] // 1000
                per_second[sec] = per_second.get(sec, 0) + 1
        self.assertEqual(max(per_second.values()), 5)
        self.assertEqual(self.rep["rates"]["max_frames_1s"], 6)

    def test_heartbeats_and_subscribe_status(self):
        ev = self.rep["events"]
        self.assertEqual(ev["heartbeat_replies"], 179)
        self.assertEqual(ev["heartbeat_status"], {"ok": 179})
        self.assertEqual(ev["subscribe_status_count"], 1)
        status = ev["subscribe_status"][0]
        self.assertEqual((status["status"], status["fails_kind"]), ("ok", "null"))
        self.assertEqual(status["success"], ["BTC/USD", "EUR/USD", "XAU/USD", "AAPL"])
        self.assertAlmostEqual(ev["first_price_after_subscribe_s"], 1.0, delta=0.1)

    def test_frames(self):
        ov = self.rep["overview"]
        self.assertEqual(ov["frame_bytes"]["max"], 342)
        self.assertEqual(ov["frame_bytes"]["median"], 178)
        # §5.2: every frame is one JSON object.
        self.assertEqual((ov["bad_lines"], ov["non_json_frames"], ov["array_frames"]), (0, 0, 0))

    def test_fields(self):
        fl = self.rep["fields"]
        for name in ("bid", "ask", "day_volume"):
            self.assertNotIn(name, fl["fields"])
        self.assertEqual(fl["fields"]["price"]["types"], {"number": 3433})
        partial = fl["partial_by_symbol"]
        self.assertNotIn("exchange", partial["BTC/USD"])
        self.assertEqual(partial["EUR/USD"]["exchange"], 0)
        self.assertEqual(partial["EUR/USD"]["currency"], 0)
        self.assertNotIn("XAU/USD", partial)  # currency, exchange, mic_code always there

    def test_text_report_is_compact(self):
        self.assertLessEqual(len(self.text.splitlines()), 60)
        self.assertIn("timestamp truncated to minutes", self.text)


if __name__ == "__main__":
    unittest.main()
