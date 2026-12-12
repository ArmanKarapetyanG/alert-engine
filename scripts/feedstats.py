#!/usr/bin/env python3
"""Summarizes a WebSocket feed recording: the first look at an unknown feed.

    python3 -I scripts/feedstats.py [--json] [options] FILE.jsonl

Reads the JSONL written by scripts/record-feed.sh (scripts/stamp.py), one line
per frame: {"t_ms": <arrival unix ms>, "raw": "<frame text>"}; the file "-" is
stdin. A line that is a JSON object without t_ms and raw, or a JSON array, is
a raw frame without an arrival time (a websocat | tee dump, PLAN §1.2): it
counts everywhere except rates, gaps and lags. A frame that is a JSON object
is one event, a JSON array is a batch of events. Price events are objects
whose "event" is "price", or objects without "event" that have both "symbol"
and "price"; the options rename these fields for a feed of another shape, and
a dotted name such as data.p reads a field of a nested object.

Timestamps are numbers or numeric strings, their unit by digit count (10 s,
13 ms, 16 us, 19 ns; more digits fit no Unix time and are unusable), or ISO
8601 / RFC 3339 strings with up to 9 fraction digits, no zone meaning UTC.

The text report has six sections: Overview, Events, Rates, Time, Fields and
Hints (derived facts with the SPEC section they affect); long lists in it are
cut. --json prints all the data as one JSON object with sorted keys, for
scripts and diffs. Without price events, Fields lists the keys of all events,
nested objects one level deep.

Definitions: medians average the two middle values, p99 is the nearest rank.
Windows are sliding: "max frames in 100 ms" counts frames whose arrival times
differ by less than 100 ms, so it can exceed a count per calendar interval.
Repeats, timestamp order and inter-arrival gaps are measured against the
previous tick of the same symbol. A "new timestamp value" is one above every
timestamp seen before, in the whole stream and, separately, per symbol; its
"first tick after" is that tick's arrival minus the value.

No input stops the analysis: unreadable lines are counted and skipped, frames
that are not JSON are counted, and the JSON output is strict (no NaN or
Infinity). Standard library only, Python 3.9; a million frames take about 7 s
and 100-260 MB on the laptop.
"""
import argparse
import array
import collections
import datetime
import json
import math
import os
import re
import sys

# Fields of price events that are looked for by name.
SEQ_FIELDS = ("seq", "sequence", "seq_no", "seqno", "sequence_number", "id",
              "msg_id", "message_id", "offset")
SEQ_FIELD_SET = frozenset(SEQ_FIELDS)
TD_OPTIONAL_FIELDS = ("bid", "ask", "day_volume")

# Bounds of what is kept of the input.
EXAMPLE_CHARS = 200  # An unknown event or unreadable input.
NAME_CHARS = 40  # An event type or a subscribed symbol that is no string.
SYMBOL_CHARS = 64  # A symbol of a price event that is no string.
UNUSABLE_TS_CHARS = 40  # The first timestamp that no unit fits.
ISO_TS_CHARS = 60  # The first ISO 8601 timestamp.
KEEP_TYPES = 1000  # Event types reported: a feed may put ids into "event".
KEEP_EXAMPLES = 50  # Unknown event types kept with an example.
KEEP_SHAPES = 1000  # Key layouts kept for the keys of all events.
KEEP_SUBSCRIBES = 10  # Subscribe-status events kept in detail.
KEEP_KEY_SETS = 3  # Most frequent key sets shown by an example.

# Bounds of the text report: longer lists and lines are cut.
TEXT_WIDTH = 120  # A line with an example.
TEXT_ROWS = 12  # Symbols; event types.
TEXT_FIELDS = 15  # Fields, or keys of all events.
TEXT_GROUPS = 5  # Rows under "below 100 % per symbol".
TEXT_GROUP_SYMBOLS = 3  # Symbols named in such a row.
TEXT_GROUP_FIELDS = 6  # Fields named in such a row.
TEXT_SUBSCRIBES = 3  # Subscribe-status events.
TEXT_NAMES = 8  # Symbols in a listing.
TEXT_EXAMPLE_CHARS = 100  # An example on a line of its own.
TEXT_INLINE_EXAMPLE_CHARS = 80  # An example after other text.
TYPE_WIDTH = 24  # The event type column.
SYMBOL_WIDTH = 16  # The symbol column.
# The field column is as wide as its longest name, within these bounds.
KEY_WIDTH_MIN = 18
KEY_WIDTH_MAX = 32

# Thresholds of the hints.
HINT_NAMES = 10  # Symbols named in a hint.
LATE_SHARE = 0.003  # SPEC §8.4: decreases above a few tenths of a percent.
# A sequence: in this share of price events, rising at this share of steps.
SEQ_SHARE = 0.99
COMMON_SHARE = 0.1  # Repeats of the previous price or timestamp.
STALE_TICKS = 10  # Ticks with one timestamp before it is called stale.
CLOCK_SKEW_S = 1  # A timestamp further ahead of its arrival: clocks differ.

MAX_ARRIVAL_MS = 32503680000000  # Year 3000; a larger t_ms makes a bad line.
TS_LIMIT = 10 ** 19  # 20 digits fit no Unix time unit before the year 2286.
SECONDS_PER_MINUTE = 60
SECONDS_PER_HOUR = 3600
SECONDS_PER_DAY = 86400
NS_PER_SECOND = 10 ** 9
NS_PER_MINUTE = SECONDS_PER_MINUTE * NS_PER_SECOND
NS_PER_UNIT = {"?": NS_PER_SECOND, "s": NS_PER_SECOND, "ms": 10 ** 6,
               "us": 10 ** 3, "ns": 1}
EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
ISO_TIME = re.compile(
    r"(\d{4})-(\d\d)-(\d\d)[Tt ](\d\d):(\d\d)(?::(\d\d)(?:[.,](\d{1,9}))?)?"
    r"(?:[Zz]|([+-])(\d\d):?(\d\d))?\Z", re.ASCII)

TYPE_NAMES = {int: "number", float: "number", str: "string",
              type(None): "null", dict: "object", list: "array"}
# What the text report prints for subscribe-status fails that name no symbol,
# by fails_kind().
FAILS_LABELS = {"null": "null (not [])", "empty": "[]", "missing": "missing",
                "other": "not a list"}
# How Tick.TS (Unix ms) comes from a timestamp in a finer unit.
TICK_TS_BY_UNIT = {"ms": "timestamp", "us": "timestamp / 1000",
                   "ns": "timestamp / 1e6"}
_MISSING = object()
# C0 controls, DEL and C1 controls.
_CONTROL_ESCAPES = {code: "\\x%02x" % code
                    for code in (*range(32), *range(127, 160))}


def main(argv=None):
    """Prints the report on the recording in argv; returns the exit status."""
    args = parse_args(argv)
    sys.stdout.reconfigure(errors="backslashreplace")
    analyzer = Analyzer(args.event_field, args.price_event, args.symbol_field,
                        args.price_field, args.ts_field)
    try:
        stream = open_recording(args.file)
    except OSError as error:
        print("feedstats: %s" % error, file=sys.stderr)
        return 1
    with stream:
        for line in stream:
            analyzer.add_line(line)
    report = analyzer.report(source=args.file)
    write_stdout(to_json(report) if args.json else render(report))
    return 0


def parse_args(argv):
    """Returns the parsed command line; an argv of None means sys.argv."""
    parser = argparse.ArgumentParser(
        description="Summarize a feed recording ({t_ms, raw} JSONL from "
                    "scripts/record-feed.sh; raw frames, one per line, are "
                    "read without arrival times).",
        epilog="A dotted field name reads a nested object: "
               "--price-field data.p.")
    parser.add_argument("file", help='recording; "-" reads stdin')
    parser.add_argument("--json", action="store_true",
                        help="print one JSON object instead of text")
    parser.add_argument("--event-field", default="event",
                        help="event type field (event)")
    parser.add_argument("--price-event", default="price",
                        help="event type of price ticks (price)")
    parser.add_argument("--symbol-field", default="symbol",
                        help="symbol field (symbol)")
    parser.add_argument("--price-field", default="price",
                        help="price field (price)")
    parser.add_argument("--ts-field", default="timestamp",
                        help="timestamp field (timestamp)")
    return parser.parse_args(argv)


def open_recording(path):
    """Returns the recording as a binary stream; "-" is stdin."""
    return sys.stdin.buffer if path == "-" else open(path, "rb")


def to_json(report):
    """Returns the report as strict JSON text with sorted keys."""
    return json.dumps(finite(report), sort_keys=True, indent=2,
                      allow_nan=False)


def write_stdout(text):
    """Writes the text and a newline; a reader that has left is no error."""
    try:
        sys.stdout.write(text + "\n")
        sys.stdout.flush()
    except BrokenPipeError:
        # Piped into head, for one. Without a new target the interpreter
        # flushes stdout again at exit and fails a second time.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())


class Analyzer:
    """Streaming analyzer: add_line() for every input line, then report().

    JSON values are told apart by their exact type (type(x) is int, never
    isinstance): true and false must not count as numbers.

    Attributes:
        options: The field names in use, as given to the constructor.
    """

    def __init__(self, event_field="event", price_event="price",
                 symbol_field="symbol", price_field="price",
                 ts_field="timestamp"):
        """Initializes the analyzer for a feed with these field names.

        A dotted field name such as data.p reads a field of a nested object.

        Args:
            event_field: The field that holds the event type.
            price_event: The event type of price ticks.
            symbol_field: The symbol field of a price event.
            price_field: The price field of a price event.
            ts_field: The timestamp field of a price event.
        """
        self.options = {"event_field": event_field, "price_event": price_event,
                        "symbol_field": symbol_field,
                        "price_field": price_field, "ts_field": ts_field}
        self.event_field = event_field
        self.price_event = price_event
        self.symbol_field = symbol_field
        self.price_field = price_field
        self.ts_field = ts_field
        self.event_path = dotted_path(event_field)
        self.symbol_path = dotted_path(symbol_field)
        self.price_path = dotted_path(price_field)
        self.ts_path = dotted_path(ts_field)
        # (name, path) of every sequence candidate: the top-level ones, and
        # those next to a nested price ("data.seq" for data.p).
        self.seq_candidates = [(name, None) for name in SEQ_FIELDS]
        if self.price_path:
            parent = self.price_path[:-1]
            self.seq_candidates += [
                (".".join(parent + (name,)), parent + (name,))
                for name in SEQ_FIELDS]

        self.lines = 0
        self.bad_lines = 0
        self.bad_example = None
        self.bad_first = None  # Line numbers of the first and last bad line.
        self.bad_last = None
        self.raw_lines = 0  # Raw frames: lines without the {t_ms, raw} wrapper.
        self.frames = 0
        self.non_json = 0
        self.non_json_example = None
        self.arrays = 0
        self.array_max = 0
        self.non_object = 0
        self.non_object_example = None
        self.errors = 0
        self.error_example = None
        self.frame_sizes = collections.Counter()  # Bytes -> frames.
        self.arrivals = array.array("q")  # Unix ms.
        self.arrival_back = 0

        self.events = 0
        self.types = collections.Counter()
        self.examples = {}
        self.no_event = 0
        self.no_event_example = None
        self.subscribes = []
        self.subscribe_count = 0
        self.subscribe_ms = None
        self.price_after_subscribe_ms = None
        self.heartbeats = collections.Counter()
        # Layout of an event that is no price event -> [count, example].
        self.event_shapes = {}
        self.shapes_dropped = 0

        self.ticks = 0
        self.symbols = {}  # Name -> _Symbol.
        # Layout of a price event -> [Counter of symbol names, example].
        self.price_shapes = {}
        self.price_invalid = 0
        self.sequences = {}  # Sequence candidate field -> _Sequence.

        self.ts_missing = 0
        self.ts_unusable = 0
        self.ts_unusable_example = None
        self.ts_iso_example = None
        self.ts_strings = 0
        self.ts_fractional = 0
        self.ts_digits = collections.Counter()
        self.ts_units = collections.Counter()
        self.ts_count = 0
        self.ts_first = None
        self.ts_varied = False
        self.ts_gcd = 0  # Of all timestamps, in ns: their granularity.
        self.ts_minutes = 0
        self.lags = array.array("d")  # Arrival minus timestamp, in seconds.
        self.ts_newest = None
        self.new_value_lags = array.array("d")
        self.symbol_new_value_lags = array.array("d")

    def add_line(self, line):
        """Takes one input line (bytes or str) of the recording."""
        self.lines += 1
        try:
            record = json.loads(line)
        except (ValueError, RecursionError):
            self._add_bad_line(line)
            return
        kind = type(record)
        if kind is dict and ("raw" in record or "t_ms" in record):
            raw = record.get("raw")
            t_ms = record.get("t_ms")
            if (type(raw) is not str or type(t_ms) not in (int, float)
                    or not 0 <= t_ms <= MAX_ARRIVAL_MS):
                self._add_bad_line(line)
                return
            t_ms, value = int(t_ms), _MISSING
        elif kind is dict or kind is list:
            # A raw frame, as websocat | tee writes them.
            self.raw_lines += 1
            if isinstance(line, bytes):
                line = line.decode("utf-8-sig", "replace")
            raw, t_ms, value = line.rstrip("\r\n"), None, record
        else:
            self._add_bad_line(line)
            return
        try:
            self._add_frame(t_ms, raw, value)
        except Exception as error:  # A bug must not cost the whole report.
            self.errors += 1
            if self.error_example is None:
                self.error_example = (
                    "%s: %s" % (type(error).__name__, error))[:EXAMPLE_CHARS]

    def _add_bad_line(self, line):
        """Counts a line that is neither a recording line nor a JSON frame."""
        self.bad_lines += 1
        self.bad_last = self.lines
        if self.bad_example is None:
            self.bad_first = self.lines
            if isinstance(line, bytes):
                line = line.decode("utf-8", "replace")
            self.bad_example = line.rstrip("\r\n")[:EXAMPLE_CHARS]

    def _add_frame(self, t_ms, raw, value):
        """Counts one frame and its events.

        Args:
            t_ms: The arrival time; None for a raw frame.
            raw: The frame text.
            value: The parsed frame, or _MISSING when raw is not parsed yet.
        """
        self.frames += 1
        size = (len(raw) if raw.isascii()
                else len(raw.encode("utf-8", "surrogatepass")))
        self.frame_sizes[size] += 1
        if t_ms is not None:
            if self.arrivals and t_ms < self.arrivals[-1]:
                self.arrival_back += 1
            self.arrivals.append(t_ms)
        if value is _MISSING:
            try:
                value = json.loads(raw)
            except (ValueError, RecursionError):
                self.non_json += 1
                if self.non_json_example is None:
                    self.non_json_example = raw[:EXAMPLE_CHARS]
                return
        kind = type(value)
        if kind is dict:
            self._add_event(value, t_ms, raw)
        elif kind is list:
            self.arrays += 1
            if len(value) > self.array_max:
                self.array_max = len(value)
            for item in value:
                if type(item) is dict:
                    self._add_event(item, t_ms, None)
                else:
                    self._add_non_object(item)
        else:
            self._add_non_object(value)

    def _add_non_object(self, value):
        """Counts a JSON value that is no object where an event is expected."""
        self.non_object += 1
        if self.non_object_example is None:
            self.non_object_example = compact(value)[:EXAMPLE_CHARS]

    def _add_event(self, event, t_ms, raw):
        """Counts one event by its type; raw is None for an event of a batch."""
        self.events += 1
        shape = shape_of(event)
        name = event.get(self.event_field, _MISSING)
        if name is _MISSING and self.event_path:
            name = field(event, self.event_field, self.event_path)
        if name is _MISSING:
            self.no_event += 1
            if self.no_event_example is None:
                self.no_event_example = (raw or compact(event))[:EXAMPLE_CHARS]
            symbol = field(event, self.symbol_field, self.symbol_path)
            price = field(event, self.price_field, self.price_path)
            if symbol is _MISSING or price is _MISSING:
                self._add_shape(shape, event, raw)
            else:
                self._add_tick(event, t_ms, shape, raw)
            return
        if type(name) is not str:
            name = "(%s) %s" % (TYPE_NAMES.get(type(name), "other"),
                                compact(name)[:NAME_CHARS])
        counted = name in self.types or len(self.types) < KEEP_TYPES
        if counted:
            self.types[name] += 1
        if name == self.price_event:
            self._add_tick(event, t_ms, shape, raw)
            return
        self._add_shape(shape, event, raw)
        if name == "subscribe-status":
            self._add_subscribe_status(event, t_ms)
        elif name == "heartbeat":
            status = event.get("status")
            if type(status) is not str:
                status = compact(status)
            self.heartbeats[status] += 1
        elif (counted and name not in self.examples
              and len(self.examples) < KEEP_EXAMPLES):
            self.examples[name] = (raw or compact(event))[:EXAMPLE_CHARS]

    def _add_shape(self, shape, event, raw):
        """Counts the key layout of an event that is no price event."""
        seen = self.event_shapes.get(shape)
        if seen is not None:
            seen[0] += 1
        elif len(self.event_shapes) < KEEP_SHAPES:
            self.event_shapes[shape] = [
                1, (raw or compact(event))[:EXAMPLE_CHARS]]
        else:
            self.shapes_dropped += 1

    def _add_subscribe_status(self, event, t_ms):
        """Counts an answer to a subscribe; keeps the first KEEP_SUBSCRIBES."""
        self.subscribe_count += 1
        if self.subscribe_ms is None and t_ms is not None:
            self.subscribe_ms = t_ms
        if len(self.subscribes) >= KEEP_SUBSCRIBES:
            return
        fails = event.get("fails", _MISSING)
        status = event.get("status")
        self.subscribes.append({
            "t_ms": t_ms,
            "status": status if type(status) is str else compact(status),
            "success": symbol_names(event.get("success")),
            "fails": symbol_names(fails) if fails is not _MISSING else None,
            "fails_kind": fails_kind(fails),
        })

    def _add_tick(self, event, t_ms, shape, raw):
        """Counts a price event: symbol, layout, sequence, price, timestamp."""
        self.ticks += 1
        name = event.get(self.symbol_field, _MISSING)
        if name is _MISSING and self.symbol_path:
            name = field(event, self.symbol_field, self.symbol_path)
        if type(name) is not str:
            name = ("(none)" if name is None or name is _MISSING
                    else compact(name)[:SYMBOL_CHARS])
        symbol = self.symbols.get(name)
        if symbol is None:
            symbol = self.symbols[name] = _Symbol()
        symbol.ticks += 1
        if t_ms is not None:
            if (self.subscribe_ms is not None
                    and self.price_after_subscribe_ms is None):
                self.price_after_subscribe_ms = t_ms - self.subscribe_ms
            symbol.arrivals.append(t_ms)
        seen = self.price_shapes.get(shape)
        if seen is None:
            example = None
            if len(self.price_shapes) < KEEP_SHAPES:
                example = (raw or compact(event))[:EXAMPLE_CHARS]
            seen = self.price_shapes[shape] = [collections.Counter(), example]
        seen[0][name] += 1
        if self.price_path or not SEQ_FIELD_SET.isdisjoint(shape[0]):
            self._add_sequence_values(symbol, event)
        self._add_price(symbol, event)
        ts = event.get(self.ts_field, _MISSING)
        if ts is _MISSING and self.ts_path:
            ts = field(event, self.ts_field, self.ts_path)
        if ts is _MISSING:
            self.ts_missing += 1
            return
        ns, unit = self._parse_timestamp(ts)
        if ns is not None:
            self._add_timestamp(symbol, ns, unit, t_ms)

    def _add_sequence_values(self, symbol, event):
        """Counts the value of every sequence candidate field of the event."""
        for candidate, path in self.seq_candidates:
            value = (event.get(candidate, _MISSING) if path is None
                     else field(event, candidate, path))
            if value is not _MISSING:
                self._add_sequence_value(symbol, candidate, value)

    def _add_sequence_value(self, symbol, name, value):
        """Counts a SEQ_FIELDS value: an integer above the symbol's last one?"""
        sequence = self.sequences.get(name)
        if sequence is None:
            sequence = self.sequences[name] = _Sequence()
        sequence.values += 1
        last = symbol.last_seq
        if last is None:
            last = symbol.last_seq = {}
        if type(value) is not int:
            if type(value) is str:
                sequence.strings += 1
            last.pop(name, None)
            return
        sequence.integers += 1
        previous = last.get(name)
        if previous is not None:
            sequence.pairs += 1
            if value > previous:
                sequence.increasing += 1
            elif value == previous:
                sequence.equal += 1
        last[name] = value

    def _add_price(self, symbol, event):
        """Counts the price: a positive finite number, a repeat of the last?"""
        price = event.get(self.price_field, _MISSING)
        if price is _MISSING and self.price_path:
            price = field(event, self.price_field, self.price_path)
        kind = type(price)
        if kind is str:
            try:
                price = float(price)
                kind = float
            except ValueError:
                kind = None
        if ((kind is int or kind is float and math.isfinite(price))
                and price > 0):
            if symbol.price is not None:
                symbol.pairs += 1
                if price == symbol.price:
                    symbol.repeats += 1
            symbol.price = price
        else:
            self.price_invalid += 1
            symbol.price = None

    def _parse_timestamp(self, value):
        """Returns (nanoseconds, unit) of a timestamp value, or (None, None)."""
        original = value
        kind = type(value)
        if kind is str:
            self.ts_strings += 1
            text = value.strip()
            try:
                value = int(text)
            except ValueError:
                try:
                    value = float(text)
                except ValueError:
                    return self._parse_iso(original, text)
            kind = type(value)
        # NaN and infinities fail the range test too.
        if kind not in (int, float) or not -TS_LIMIT < value < TS_LIMIT:
            return self._unusable_timestamp(original)
        whole = int(value)
        digits = len(str(-whole if whole < 0 else whole))
        unit = unit_for_digits(digits)
        self.ts_digits[digits] += 1
        if value == whole:
            return whole * NS_PER_UNIT[unit], unit
        self.ts_fractional += 1
        per_us = NS_PER_UNIT[unit] // 1000  # Floats carry microseconds at best.
        return (int(round(value * per_us)) * 1000 if per_us else whole), unit

    def _parse_iso(self, value, text):
        """Returns exact (nanoseconds, "iso") of ISO 8601 text; no zone: UTC."""
        match = ISO_TIME.match(text)
        if match is None:
            return self._unusable_timestamp(value)
        (year, month, day, hour, minute, second, fraction, sign, offset_hours,
         offset_minutes) = match.groups()
        try:
            moment = datetime.datetime(
                int(year), int(month), int(day), int(hour), int(minute),
                int(second or 0), tzinfo=datetime.timezone.utc)
        except ValueError:
            return self._unusable_timestamp(value)
        offset_s = 0
        if sign:
            if int(offset_hours) > 23 or int(offset_minutes) > 59:
                return self._unusable_timestamp(value)
            offset_s = ((int(offset_hours) * SECONDS_PER_HOUR
                         + int(offset_minutes) * SECONDS_PER_MINUTE)
                        * (1 if sign == "+" else -1))
        if self.ts_iso_example is None:
            self.ts_iso_example = cut(compact(value), ISO_TS_CHARS)
        delta = moment - EPOCH
        seconds = delta.days * SECONDS_PER_DAY + delta.seconds - offset_s
        return (seconds * NS_PER_SECOND + int((fraction or "").ljust(9, "0")),
                "iso")

    def _unusable_timestamp(self, value):
        """Counts a timestamp no unit fits; returns (None, None)."""
        self.ts_unusable += 1
        if self.ts_unusable_example is None:
            self.ts_unusable_example = cut(compact(value), UNUSABLE_TS_CHARS)
        return None, None

    def _add_timestamp(self, symbol, ns, unit, t_ms):
        """Counts a parsed timestamp: its unit, lag and order in the symbol."""
        self.ts_count += 1
        self.ts_units[unit] += 1
        if self.ts_first is None:
            self.ts_first = ns
        elif ns != self.ts_first:
            self.ts_varied = True
        self.ts_gcd = math.gcd(self.ts_gcd, ns)
        if ns % NS_PER_MINUTE == 0:
            self.ts_minutes += 1
        if unit != "?" and t_ms is not None:
            lag = t_ms / 1000 - ns / NS_PER_SECOND
            self.lags.append(lag)
            if self.ts_newest is None:
                self.ts_newest = ns
            elif ns > self.ts_newest:
                self.ts_newest = ns
                self.new_value_lags.append(lag)
            if symbol.ts_top is None:
                symbol.ts_top = ns
            elif ns > symbol.ts_top:
                symbol.ts_top = ns
                self.symbol_new_value_lags.append(lag)
        previous = symbol.ts
        if previous is not None:
            symbol.ts_pairs += 1
            if ns == previous:
                symbol.ts_same += 1
            elif ns < previous:
                symbol.ts_down += 1
                symbol.ts_down_max = max(symbol.ts_down_max, previous - ns)
        symbol.ts = ns

    def report(self, source=None):
        """Returns all results as plain JSON values, in the text's order."""
        arrivals = (sorted(self.arrivals) if self.arrival_back
                    else self.arrivals)
        first_ms = arrivals[0] if arrivals else None
        last_ms = arrivals[-1] if arrivals else None
        span_s = (last_ms - first_ms) / 1000 if arrivals else None
        report = {
            "source": source,
            "options": dict(self.options),
            "overview": self._overview(first_ms, last_ms, span_s),
            "events": self._events(first_ms),
            "rates": self._rates(arrivals, span_s or None),
            "time": self._time(),
            "fields": self._fields(),
        }
        report["hints"] = hints(report)
        return report

    def _overview(self, first_ms, last_ms, span_s):
        """Returns the counts of lines and frames, the span and frame sizes."""
        return {
            "input_lines": self.lines,
            "bad_lines": self.bad_lines,
            "bad_line_example": self.bad_example,
            "bad_first_line": self.bad_first,
            "last_line_bad": (self.bad_last is not None
                              and self.bad_last == self.lines),
            "raw_frame_lines": self.raw_lines,
            "frames": self.frames,
            "non_json_frames": self.non_json,
            "non_json_example": self.non_json_example,
            "array_frames": self.arrays,
            "array_max_events": self.array_max,
            "non_object_values": self.non_object,
            "non_object_example": self.non_object_example,
            "arrival_backwards": self.arrival_back,
            "analyzer_errors": self.errors,
            "analyzer_error_example": self.error_example,
            "span": {"first_ms": first_ms, "last_ms": last_ms,
                     "first_utc": utc(first_ms), "last_utc": utc(last_ms),
                     "seconds": rounded(span_s, 3)},
            "frame_bytes": spread(sorted(self.frame_sizes.elements())),
        }

    def _events(self, first_ms):
        """Returns the events by type, the subscribe answers and heartbeats."""
        subscribes = []
        for status in self.subscribes:
            at_ms = None
            if status["t_ms"] is not None and first_ms is not None:
                at_ms = status["t_ms"] - first_ms
            subscribes.append(dict(status, at_s=ms_to_seconds(at_ms)))
        unknown = {name: {"count": self.types[name], "example": example}
                   for name, example in self.examples.items()}
        return {
            "total": self.events,
            "by_type": dict(sorted(self.types.items(),
                                   key=lambda item: (-item[1], item[0]))),
            "no_event_field": self.no_event,
            "no_event_example": self.no_event_example,
            "subscribe_status_count": self.subscribe_count,
            "subscribe_status": subscribes,
            "first_price_after_subscribe_s": ms_to_seconds(
                self.price_after_subscribe_ms),
            "heartbeat_replies": sum(self.heartbeats.values()),
            "heartbeat_status": dict(self.heartbeats),
            "unknown": unknown,
        }

    def _rates(self, arrivals, span_s):
        """Returns counts of all ticks; rates and gaps of the timed ones."""
        symbols = self._symbols_by_ticks()
        timed = sum(len(symbol.arrivals) for _, symbol in symbols)
        pairs = sum(symbol.pairs for _, symbol in symbols)
        repeats = sum(symbol.repeats for _, symbol in symbols)
        subscribed = dict.fromkeys(
            name for status in self.subscribes
            for name in status["success"] or ())
        return {
            "frames_per_s": ratio(len(arrivals), span_s),
            "price_ticks": self.ticks,
            "ticks_per_s": ratio(timed, span_s),
            "max_frames_100ms": max_in_window(arrivals, 100),
            "max_frames_1s": max_in_window(arrivals, 1000),
            "repeat_share": ratio(repeats, pairs),
            "symbols_total": len(self.symbols),
            "symbols": {name: symbol.rates(span_s) for name, symbol in symbols},
            "subscribed_without_ticks": [
                name for name in subscribed if name not in self.symbols],
        }

    def _time(self):
        """Returns what the timestamps are: unit, granularity, order and lag."""
        symbols = self.symbols.values()
        pairs = sum(symbol.ts_pairs for symbol in symbols)
        same = sum(symbol.ts_same for symbol in symbols)
        decreases = sum(symbol.ts_down for symbol in symbols)
        down_max = max((symbol.ts_down_max for symbol in symbols), default=0)
        new_value_lags = sorted(self.new_value_lags)
        symbol_new_value_lags = sorted(self.symbol_new_value_lags)
        unit = self.ts_units.most_common(1)[0][0] if self.ts_units else None
        granularity = self.ts_gcd if self.ts_varied else None
        return {
            "field": self.ts_field,
            "values": self.ts_count,
            "missing": self.ts_missing,
            "unusable": self.ts_unusable,
            "unusable_example": self.ts_unusable_example,
            "iso_example": self.ts_iso_example,
            "strings": self.ts_strings,
            "fractional": self.ts_fractional,
            "digits": {str(digits): count
                       for digits, count in sorted(self.ts_digits.items())},
            "units": dict(self.ts_units.most_common()),
            "unit": unit,
            "granularity_s": (None if granularity is None
                              else rounded(granularity / NS_PER_SECOND, 9)),
            "granularity": (None if granularity is None
                            else granularity_label(granularity)),
            "minute_multiple_share": ratio(self.ts_minutes, self.ts_count),
            "decreases": decreases,
            "max_decrease_s": rounded(down_max / NS_PER_SECOND, 3),
            "pairs": pairs,
            "same_as_previous_share": ratio(same, pairs),
            "lag_s": spread(sorted(self.lags)),
            "new_values": len(new_value_lags),
            "new_value_lag_s": extremes(new_value_lags),
            "symbol_new_values": len(symbol_new_value_lags),
            "symbol_new_value_lag_s": extremes(symbol_new_value_lags),
        }

    def _fields(self):
        """Returns the fields of price events and the keys of all events."""
        price_layouts = [
            (shape, sum(per_symbol.values()), example)
            for shape, (per_symbol, example) in self.price_shapes.items()]
        all_layouts = price_layouts + [
            (shape, count, example)
            for shape, (count, example) in self.event_shapes.items()]
        table = key_table(
            ((shape, count) for shape, count, _ in price_layouts), self.ticks)
        return {
            "price_events": self.ticks,
            "price_invalid": self.price_invalid,
            "fields": table,
            "partial_by_symbol": self._partial_fields(table),
            "sequence": {name: sequence.summary(self.ticks)
                         for name, sequence in self.sequences.items()},
            "all_events": {
                "events": self.events,
                "keys": key_table(
                    ((shape, count) for shape, count, _ in all_layouts),
                    self.events),
                "examples": top_examples(all_layouts),
                "not_counted": self.shapes_dropped,
            },
        }

    def _partial_fields(self, table):
        """Returns {symbol: {field: share}} of fields only some ticks have."""
        by_symbol = {}
        for shape, (per_symbol, _) in self.price_shapes.items():
            keys = [key for key, _ in shape_keys(shape)]
            for name, count in per_symbol.items():
                counts = by_symbol.setdefault(name, collections.Counter())
                for key in keys:
                    counts[key] += count
        partial = {}
        for name, symbol in self._symbols_by_ticks():
            counts = by_symbol.get(name, collections.Counter())
            missing = {key: ratio(counts[key], symbol.ticks) for key in table
                       if counts[key] < symbol.ticks}
            if missing:
                partial[name] = missing
        return partial

    def _symbols_by_ticks(self):
        """Returns (name, _Symbol) pairs, most ticks first, then by name."""
        return sorted(self.symbols.items(),
                      key=lambda item: (-item[1].ticks, item[0]))


class _Symbol:
    """Per-symbol state; comparisons are with the symbol's previous tick.

    Timestamps (ts, ts_top) and their largest decrease (ts_down_max) are in ns.
    """

    __slots__ = ("ticks", "arrivals", "price", "pairs", "repeats", "last_seq",
                 "ts", "ts_top", "ts_pairs", "ts_same", "ts_down",
                 "ts_down_max")

    def __init__(self):
        self.ticks = 0
        self.arrivals = array.array("q")  # Of the ticks with an arrival time.
        self.last_seq = None  # Sequence candidate field -> its last integer.
        self.price = None
        self.pairs = 0
        self.repeats = 0
        self.ts = None
        self.ts_top = None
        self.ts_pairs = 0
        self.ts_same = 0
        self.ts_down = 0
        self.ts_down_max = 0

    def rates(self, span_s):
        """Returns the ticks, rate, gaps and repeats for the report."""
        arrivals = self.arrivals
        gaps = sorted(later - earlier
                      for earlier, later in zip(arrivals, arrivals[1:]))
        return {
            "ticks": self.ticks,
            "ticks_per_s": ratio(len(arrivals), span_s),
            "gap_median_s": ms_to_seconds(median(gaps)),
            "gap_max_s": ms_to_seconds(gaps[-1] if gaps else None),
            "repeats": self.repeats,
            "repeat_share": ratio(self.repeats, self.pairs),
        }


class _Sequence:
    """A sequence-number candidate field of price events (SEQ_FIELDS)."""

    __slots__ = ("values", "integers", "strings", "pairs", "increasing",
                 "equal")

    def __init__(self):
        self.values = self.integers = self.strings = 0
        # Of consecutive integers of one symbol.
        self.pairs = self.increasing = self.equal = 0

    def summary(self, ticks):
        """Returns the counts and the verdict for the report."""
        is_sequence, why_not = self.verdict()
        return {"values": self.values, "share": ratio(self.values, ticks),
                "integers": self.integers, "strings": self.strings,
                "pairs": self.pairs, "increasing": self.increasing,
                "equal": self.equal, "sequence": is_sequence,
                "why_not": why_not}

    def verdict(self):
        """Returns (is a sequence, why not); (None, None) when undecided."""
        if self.integers < self.values:
            return False, ("a string" if self.strings == self.values else
                           "not an integer" if not self.integers else
                           "not always an integer")
        if not self.pairs:
            return None, None
        if self.increasing >= SEQ_SHARE * self.pairs:
            return True, None
        if self.equal == self.pairs:
            return False, "constant within a symbol"
        return False, ("increases within a symbol in only %.0f %% of ticks"
                       % (100.0 * self.increasing / self.pairs))


def hints(report):
    """Returns short facts derived from the report, each only when true."""
    overview, events, rates = (
        report["overview"], report["events"], report["rates"])
    timestamps, fields, options = (
        report["time"], report["fields"], report["options"])
    return [
        *frame_hints(overview, rates, options),
        *timestamp_format_hints(timestamps),
        *timestamp_step_hints(timestamps, overview["span"]["seconds"]),
        *timestamp_order_hints(timestamps),
        *price_hints(fields, options),
        *subscribe_hints(events, rates),
        *sequence_hints(fields),
        *repeat_hints(rates),
        *damaged_input_hints(overview),
    ]


def frame_hints(overview, rates, options):
    """Yields hints about the frames: none, no prices, raw, arrays, no JSON."""
    if overview["analyzer_errors"]:
        yield ("analyzer failed on %d frames (%s): the report is partial"
               % (overview["analyzer_errors"],
                  overview["analyzer_error_example"]))
    if not overview["frames"] and overview["bad_lines"]:
        yield ("no frames: no input line is a recording line or a JSON frame "
               "- is this a scripts/record-feed.sh recording?")
    elif not overview["frames"]:
        yield ("no frames: the feed sent nothing "
               "- check URL, key and subscribe message")
    elif not rates["price_ticks"]:
        yield ('no price events (%s == "%s", or objects with "%s" and "%s"): '
               "find their fields among the keys under Fields"
               % (options["event_field"], options["price_event"],
                  options["symbol_field"], options["price_field"]))
        yield ("then rerun with --event-field, --price-event, --symbol-field, "
               "--price-field, --ts-field; data.p reads a nested field")
    if overview["raw_frame_lines"]:
        yield ("%d input lines are raw frames, not {t_ms, raw} "
               "(websocat | tee?): no rates, gaps or lags "
               "- use scripts/record-feed.sh" % overview["raw_frame_lines"])
    if overview["array_frames"]:
        yield ("arrays present (%d frames, up to %d events): "
               "decoder must accept arrays"
               % (overview["array_frames"], overview["array_max_events"]))
    if overview["non_json_frames"]:
        yield ("%d frames are not JSON: decoder must skip them, not stop"
               % overview["non_json_frames"])


def timestamp_format_hints(timestamps):
    """Yields hints about how timestamps are written: unit, type, gaps."""
    units, unit = timestamps["units"], timestamps["unit"]
    if len(units) > 1:
        yield ("timestamp units are mixed (%s): convert per value"
               % ", ".join("%s %d" % item for item in units.items()))
    elif unit == "?":
        yield ("timestamp has fewer than 9 digits: not Unix time "
               "- use receive time")
    elif unit == "iso":
        yield ("timestamp is an ISO 8601 string, e.g. %s: "
               "parse it in the adapter (SPEC §5.3 wants ms)"
               % timestamps["iso_example"])
    elif unit in TICK_TS_BY_UNIT:
        yield ("timestamp is Unix %s, not seconds: Tick.TS = %s (SPEC §5.3)"
               % (unit, TICK_TS_BY_UNIT[unit]))
    if timestamps["strings"] and unit != "iso":
        yield "timestamp is a JSON string in %d events" % timestamps["strings"]
    if timestamps["missing"] or timestamps["unusable"]:
        example = timestamps["unusable_example"]
        first = "" if example is None else " (first: %s)" % example
        yield ("timestamp missing in %d and unusable in %d price events%s: "
               "Tick.TS needs a fallback"
               % (timestamps["missing"], timestamps["unusable"], first))


def timestamp_step_hints(timestamps, span_s):
    """Yields a hint about a coarse timestamp: stale, truncated or shared."""
    step_s = timestamps["granularity_s"]
    same_share = timestamps["same_as_previous_share"] or 0
    if timestamps["values"] >= STALE_TICKS and step_s is None:
        over = "" if span_s is None else " over %s s" % format_number(span_s)
        yield ("timestamp never changed in %d ticks%s: "
               "coarse (minute?) or stale - record longer"
               % (timestamps["values"], over))
    elif step_s and step_s >= SECONDS_PER_MINUTE:
        yield ("timestamp truncated to %s: "
               "use receive time for windows and cooldown (SPEC §5.2)"
               % ("minutes" if step_s % SECONDS_PER_HOUR else "hours"))
    elif step_s and step_s >= 1 and same_share >= COMMON_SHARE:
        yield ("timestamp resolution %g s and %.0f %% of ticks repeat the "
               "previous one: (symbol, timestamp) is not a tick identity "
               "(SPEC §8.4)" % (step_s, 100 * same_share))


def timestamp_order_hints(timestamps):
    """Yields hints about timestamps that go back or run ahead of arrival."""
    if timestamps["pairs"]:
        yield late_policy_hint(timestamps)
    if (timestamps["lag_s"]["min"] or 0) < -CLOCK_SKEW_S:
        yield ("timestamp is ahead of arrival by up to %g s: clocks differ, "
               "do not compare feed time with local time"
               % -timestamps["lag_s"]["min"])


def late_policy_hint(timestamps):
    """Returns the LATE_POLICY the share of decreasing timestamps calls for."""
    pairs, decreases = timestamps["pairs"], timestamps["decreases"]
    share = decreases / pairs
    if share > LATE_SHARE:
        return ("timestamp decreases within a symbol in %.2f %% of ticks "
                "(up to %g s): LATE_POLICY=accept (SPEC §8.4)"
                % (100 * share, timestamps["max_decrease_s"]))
    if decreases:
        return ("timestamp decreases within a symbol at %d of %d ticks "
                "(up to %g s): rare, keep LATE_POLICY=drop (SPEC §8.4)"
                % (decreases, pairs, timestamps["max_decrease_s"]))
    return ("timestamp never decreases within a symbol: "
            "LATE_POLICY=drop is safe (SPEC §8.4)")


def price_hints(fields, options):
    """Yields hints about prices that are strings or no positive numbers."""
    price = fields["fields"].get(options["price_field"])
    if price and price["types"].get("string"):
        share = price["types"]["string"] / fields["price_events"]
        part = "" if share == 1 else (
            " in %.1f %% of price events" % (100 * share))
        yield "price is a JSON string%s: decode it from a string" % part
    if fields["price_invalid"]:
        yield ("%d price events have no positive finite price: "
               "the decoder rejects them (SPEC §5.4)"
               % fields["price_invalid"])


def subscribe_hints(events, rates):
    """Yields hints about subscribe answers: null fails, refused symbols."""
    statuses = events["subscribe_status"]
    if any(status["fails_kind"] == "null" for status in statuses):
        yield ("subscribe-status fails is null, not []: "
               "treat null as no failures")
    rejected = list(dict.fromkeys(
        name for status in statuses for name in status["fails"] or ()))
    if rejected:
        yield "rejected by subscribe: %s" % ", ".join(rejected[:HINT_NAMES])
    silent = rates["subscribed_without_ticks"]
    if silent:
        yield ("subscribed but silent: %s (market closed?)"
               % ", ".join(silent[:HINT_NAMES]))


def sequence_hints(fields):
    """Yields hints about the fields for Tick.Seq and the optional ones."""
    if not fields["price_events"]:
        return
    has_sequence = False
    # SPEC §8.4 drops a tick whose Seq is not above the symbol's last one.
    for name, candidate in fields["sequence"].items():
        if candidate["share"] < SEQ_SHARE:
            continue
        if candidate["sequence"] and not has_sequence:
            yield ('price events carry "%s", increasing within each symbol: '
                   "fill Tick.Seq, deduplication becomes exact (SPEC §8.4)"
                   % name)
            has_sequence = True
        elif candidate["sequence"] is None:
            yield ('field "%s": every symbol has one tick, so it may or may '
                   "not be a sequence - record longer before using it as "
                   "Tick.Seq" % name)
        elif candidate["sequence"] is False:
            yield ('field "%s" is not a sequence (%s): '
                   "leave Tick.Seq 0 (SPEC §5.3)"
                   % (name, candidate["why_not"]))
    if not any(key in fields["fields"] for key in TD_OPTIONAL_FIELDS):
        yield "no bid/ask/day_volume in price events"


def repeat_hints(rates):
    """Yields a hint when many ticks repeat the previous price."""
    if (rates["repeat_share"] or 0) >= COMMON_SHARE:
        yield ("%.0f %% of ticks repeat the previous price of their symbol: "
               "a repeat is not a duplicate (SPEC §5.2)"
               % (100 * rates["repeat_share"]))


def damaged_input_hints(overview):
    """Yields hints about unreadable lines and arrivals that go back."""
    if (overview["bad_lines"] == 1 and overview["last_line_bad"]
            and overview["frames"]):
        yield ("the last input line is cut "
               "(normal when a recording stops): skipped")
    elif overview["bad_lines"]:
        yield ("%d input lines skipped as unreadable (first: line %d)"
               % (overview["bad_lines"], overview["bad_first_line"]))
    if overview["arrival_backwards"]:
        yield ("arrival time goes back at %d frames: joined recordings? "
               "windows use sorted times" % overview["arrival_backwards"])


def render(report):
    """Returns the text report, about 50 lines for a 30-minute recording."""
    overview, events, options = (
        report["overview"], report["events"], report["options"])
    return "\n".join([
        title_line(report["source"], options),
        *overview_lines(overview),
        *event_lines(events, overview["frames"], options["event_field"]),
        *rate_lines(report["rates"]),
        *time_lines(report["time"]),
        *field_lines(report["fields"]),
        *hint_lines(report["hints"]),
    ])


def title_line(source, options):
    """Returns the source and the options that differ from the defaults."""
    title = "feedstats %s" % clean(str(source or "-"))
    defaults = Analyzer().options
    changed = ["%s=%s" % (key, value) for key, value in options.items()
               if defaults[key] != value]
    if changed:
        title += "  (" + ", ".join(clean(option) for option in changed) + ")"
    return title


def overview_lines(overview):
    """Yields the Overview section: lines, frames, span and frame sizes."""
    yield ""
    yield "Overview"
    yield ("  input lines    %d, bad %d"
           % (overview["input_lines"], overview["bad_lines"]))
    if overview["bad_line_example"] is not None:
        yield "    first bad    %s" % clean(
            overview["bad_line_example"][:TEXT_EXAMPLE_CHARS])
    if overview["raw_frame_lines"]:
        yield ("  raw frames     %d lines without {t_ms, raw}: "
               "no arrival times" % overview["raw_frame_lines"])
    yield ("  frames         %d: non-JSON %d, arrays %d (max %d events)"
           % (overview["frames"], overview["non_json_frames"],
              overview["array_frames"], overview["array_max_events"]))
    if overview["non_json_example"] is not None:
        yield "    non-JSON     %s" % clean(
            overview["non_json_example"][:TEXT_EXAMPLE_CHARS])
    if overview["non_object_values"]:
        yield "  non-object     %d JSON values, e.g. %s" % (
            overview["non_object_values"],
            clean(overview["non_object_example"][:TEXT_INLINE_EXAMPLE_CHARS]))
    if overview["span"]["first_utc"]:
        yield span_line(overview["span"])
    frame_bytes = overview["frame_bytes"]
    yield "  frame bytes    min %s, median %s, p99 %s, max %s" % tuple(
        "-" if frame_bytes[key] is None else "%g" % frame_bytes[key]
        for key in ("min", "median", "p99", "max"))
    if overview["arrival_backwards"]:
        yield "  arrival back   %d times" % overview["arrival_backwards"]
    if overview["analyzer_errors"]:
        yield "  ANALYZER ERRORS %d: %s" % (
            overview["analyzer_errors"],
            clean(overview["analyzer_error_example"]))


def span_line(span):
    """Returns the first and last arrival; the last without a repeated date."""
    first, last = (stamp[:-1].replace("T", " ")
                   for stamp in (span["first_utc"], span["last_utc"]))
    first_date, _, _ = first.partition(" ")
    last_date, _, last_time = last.partition(" ")
    return "  span           %s .. %s UTC (%.1f s)" % (
        first, last_time if last_date == first_date else last, span["seconds"])


def event_lines(events, frames, event_field):
    """Yields the Events section: event types and subscribe answers."""
    yield ""
    yield "Events  (%d in %d frames)" % (events["total"], frames)
    yield from event_type_rows(events)
    if events["no_event_field"]:
        yield "  %-*s %6d  e.g. %s" % (
            TYPE_WIDTH, "(no %s field)" % event_field, events["no_event_field"],
            clean(events["no_event_example"][:TEXT_INLINE_EXAMPLE_CHARS]))
    yield from subscribe_rows(events)
    if events["first_price_after_subscribe_s"] is not None:
        yield ("  first price tick %s s after the first subscribe-status"
               % format_number(events["first_price_after_subscribe_s"]))


def event_type_rows(events):
    """Yields a row per event type, most frequent first, TEXT_ROWS at most."""
    types = list(events["by_type"].items())
    for name, count in types[:TEXT_ROWS]:
        extra = ""
        if name == "heartbeat":
            extra = "  status " + ", ".join(
                "%s %d" % (clean(status), replies)
                for status, replies in events["heartbeat_status"].items())
        elif name in events["unknown"]:
            extra = "  e.g. " + clean(events["unknown"][name]["example"])
        yield cut("  %-*s %6d%s" % (
            TYPE_WIDTH, clean(name)[:TYPE_WIDTH], count, extra), TEXT_WIDTH)
    if len(types) > TEXT_ROWS:
        yield "  ... %d more types, %d events (see --json)" % (
            len(types) - TEXT_ROWS,
            sum(count for _, count in types[TEXT_ROWS:]))


def subscribe_rows(events):
    """Yields a row per subscribe-status event, TEXT_SUBSCRIBES at most."""
    for status in events["subscribe_status"][:TEXT_SUBSCRIBES]:
        fails = FAILS_LABELS.get(status["fails_kind"])
        if fails is None:
            fails = "%d: %s" % (len(status["fails"]), listing(status["fails"]))
        success = "-"
        if status["success"] is not None:
            success = "%d: %s" % (len(status["success"]),
                                  listing(status["success"]))
        at = ""
        if status["at_s"] is not None:
            at = " at +%s s" % format_number(status["at_s"])
        yield ("  subscribe-status%s: %s; success %s; fails %s"
               % (at, clean(status["status"] or "-"), success, fails))
    if events["subscribe_status_count"] > TEXT_SUBSCRIBES:
        yield ("  ... %d more subscribe-status (reconnects?)"
               % (events["subscribe_status_count"] - TEXT_SUBSCRIBES))


def rate_lines(rates):
    """Yields the Rates section: frame and tick rates, a row per symbol."""
    yield ""
    yield "Rates"
    yield ("  frames/s %s, price ticks/s %s; "
           "max frames in 100 ms %d, in 1 s %d"
           % (format_number(rates["frames_per_s"]),
              format_number(rates["ticks_per_s"]),
              rates["max_frames_100ms"], rates["max_frames_1s"]))
    if rates["symbols"]:
        yield from symbol_rows(rates["symbols"])
    if rates["subscribed_without_ticks"]:
        yield ("  subscribed, no ticks: %s"
               % listing(rates["subscribed_without_ticks"]))


def symbol_rows(symbols):
    """Yields a table of the symbols, most ticks first, TEXT_ROWS at most."""
    yield "  %-*s %7s %8s %8s %8s %8s" % (
        SYMBOL_WIDTH, "symbol", "ticks", "ticks/s", "gap med", "gap max",
        "repeats")
    rows = list(symbols.items())
    for name, symbol in rows[:TEXT_ROWS]:
        yield "  %-*s %7d %8s %8s %8s %8s" % (
            SYMBOL_WIDTH, clean(name)[:SYMBOL_WIDTH], symbol["ticks"],
            format_number(symbol["ticks_per_s"]),
            format_number(symbol["gap_median_s"], " s"),
            format_number(symbol["gap_max_s"], " s"),
            format_percent(symbol["repeat_share"]))
    if len(rows) > TEXT_ROWS:
        yield "  ... %d more symbols, %d ticks" % (
            len(rows) - TEXT_ROWS,
            sum(symbol["ticks"] for _, symbol in rows[TEXT_ROWS:]))


def time_lines(timestamps):
    """Yields the Time section: unit, granularity, order and lag."""
    yield ""
    yield 'Time  ("%s" of price events)' % clean(timestamps["field"])
    if not timestamps["values"]:
        example = timestamps["unusable_example"]
        yield "  no usable timestamps (missing %d, unusable %d%s)" % (
            timestamps["missing"], timestamps["unusable"],
            "" if example is None else ", the first %s" % clean(example))
        return
    yield unit_line(timestamps)
    minutes = format_percent(timestamps["minute_multiple_share"])
    if timestamps["granularity"]:
        yield ("  granularity    all %s; multiples of 60 s %s"
               % (timestamps["granularity"], minutes))
    else:
        yield ("  granularity    one value in all %d ticks; "
               "multiples of 60 s %s" % (timestamps["values"], minutes))
    largest = ""
    if timestamps["decreases"]:
        largest = " (max %s s)" % format_number(timestamps["max_decrease_s"])
    yield ("  order          %d decreases within a symbol%s; "
           "%s equal to the previous tick's"
           % (timestamps["decreases"], largest,
              format_percent(timestamps["same_as_previous_share"])))
    lag = timestamps["lag_s"]
    yield ("  lag            arrival - timestamp: "
           "min %s, median %s, p99 %s, max %s s"
           % tuple(format_number(lag[key])
                   for key in ("min", "median", "p99", "max")))
    if timestamps["new_values"]:
        stream = timestamps["new_value_lag_s"]
        per_symbol = timestamps["symbol_new_value_lag_s"]
        yield ("  new value      first tick %s .. %s s after it starts "
               "(%d values); per symbol %s .. %s s (%d)"
               % (format_number(stream["min"]), format_number(stream["max"]),
                  timestamps["new_values"], format_number(per_symbol["min"]),
                  format_number(per_symbol["max"]),
                  timestamps["symbol_new_values"]))


def unit_line(timestamps):
    """Returns the unit and what the values look like: digits, strings, gaps."""
    notes = [", ".join("%s digits %d" % item
                       for item in timestamps["digits"].items())]
    for key, label in (("fractional", "fractional"),
                       ("strings", "JSON strings"), ("missing", "missing"),
                       ("unusable", "unusable")):
        if timestamps[key]:
            notes.append("%s %d" % (label, timestamps[key]))
    return "  unit           %s (%s)" % (
        timestamps["unit"], "; ".join(note for note in notes if note))


def field_lines(fields):
    """Yields the Fields section: the keys of price events or of all events."""
    all_events = fields["all_events"]
    if fields["price_events"] or not all_events["keys"]:
        yield ""
        yield "Fields  (%d price events)" % fields["price_events"]
        yield from key_rows(fields["fields"], "fields")
    else:
        yield from all_key_lines(all_events)
    if fields["price_invalid"]:
        yield ("  price not a positive finite number: %d"
               % fields["price_invalid"])
    if fields["partial_by_symbol"]:
        yield from partial_field_rows(fields["partial_by_symbol"])


def all_key_lines(all_events):
    """Yields what the frames hold, to choose --event-field and the others."""
    yield ""
    yield ("Fields  (no price events: keys of all %d events)"
           % all_events["events"])
    yield from key_rows(all_events["keys"], "keys")
    if all_events["not_counted"]:
        yield ("  ... and %d events of rarer key sets"
               % all_events["not_counted"])
    for example in all_events["examples"]:
        yield cut("  e.g. %s" % clean(example), TEXT_WIDTH)


def partial_field_rows(partial_by_symbol):
    """Yields the fields symbols lack; those missing the same share a row."""
    groups = {}
    for name, missing in partial_by_symbol.items():
        groups.setdefault(tuple(missing.items()), []).append(name)
    yield "  below 100 % per symbol:"
    rows = list(groups.items())
    for missing, symbols in rows[:TEXT_GROUPS]:
        shown = ", ".join(
            "%s %s" % (clean(key), format_percent(share).replace(".0 %", " %"))
            for key, share in missing[:TEXT_GROUP_FIELDS])
        if len(missing) > TEXT_GROUP_FIELDS:
            shown += " +%d more" % (len(missing) - TEXT_GROUP_FIELDS)
        yield cut("    %s: %s" % (
            listing(symbols, TEXT_GROUP_SYMBOLS), shown), TEXT_WIDTH)
    if len(rows) > TEXT_GROUPS:
        yield ("    ... %d more symbols (see --json)"
               % sum(len(symbols) for _, symbols in rows[TEXT_GROUPS:]))


def hint_lines(found):
    """Yields the Hints section; a lone dash when there is none."""
    yield ""
    yield "Hints"
    if not found:
        yield "  -"
    for hint in found:
        yield "  - " + clean(hint)


def key_rows(table, noun):
    """Yields rows of a key table: share and types, TEXT_FIELDS at most."""
    rows = list(table.items())
    width = min(KEY_WIDTH_MAX, max(
        [KEY_WIDTH_MIN] + [len(clean(name)) for name, _ in rows[:TEXT_FIELDS]]))
    for name, key in rows[:TEXT_FIELDS]:
        types = key["types"]
        shown = next(iter(types))
        if len(types) > 1:
            shown = ", ".join("%s %d" % item for item in types.items())
        yield "  %-*s %8s  %s" % (
            width, clean(name)[:width], format_percent(key["share"]), shown)
    if len(rows) > TEXT_FIELDS:
        yield "  ... %d more %s (see --json)" % (len(rows) - TEXT_FIELDS, noun)


def listing(names, limit=TEXT_NAMES):
    """Returns the first names, comma-separated, and how many more there are."""
    shown = ", ".join(clean(name) for name in names[:limit])
    if len(names) > limit:
        shown += " +%d more" % (len(names) - limit)
    return shown


def format_number(value, unit=""):
    """Returns a number with about three significant digits; "-" for None."""
    if value is None:
        return "-"
    if isinstance(value, int):
        return "%d%s" % (value, unit)
    magnitude = abs(value)
    if magnitude >= 100:
        text = "%.0f" % value
    elif magnitude >= 10:
        text = "%.1f" % value
    elif magnitude >= 0.1 or magnitude == 0:
        text = "%.2f" % value
    else:
        text = "%.3g" % value
    return text + unit


def format_percent(share):
    """Returns a share as a percentage with one decimal; "-" for None."""
    return "-" if share is None else "%.1f %%" % (100 * share)


def clean(text):
    """Returns text safe for a terminal: no control characters or surrogates."""
    return (text.translate(_CONTROL_ESCAPES)
            .encode("utf-8", "backslashreplace").decode("utf-8"))


def cut(text, width):
    """Returns text of at most width characters, ending in "..." when cut."""
    return text if len(text) <= width else text[:width - 3] + "..."


def compact(value):
    """Returns one-line JSON for an example; never raises."""
    try:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError, RecursionError):
        return repr(value)


def finite(value):
    """Returns the value with None for every non-finite float: strict JSON."""
    if type(value) is float:
        return value if math.isfinite(value) else None
    if type(value) is dict:
        return {key: finite(item) for key, item in value.items()}
    if type(value) is list:
        return [finite(item) for item in value]
    return value


def dotted_path(name):
    """Returns the key path of a dotted name ("data.p"); None for a plain."""
    return tuple(name.split(".")) if "." in name else None


def field(obj, name, path):
    """Returns obj[name], else the value at the dotted path, else _MISSING.

    The per-event callers look up obj[name] themselves first: a call for every
    field of every event is what they avoid.
    """
    value = obj.get(name, _MISSING)
    if value is _MISSING and path:
        for key in path:
            if type(obj) is not dict:
                return _MISSING
            obj = obj.get(key, _MISSING)
        value = obj
    return value


def shape_of(obj):
    """Returns the hashable layout of an object.

    The layout is its keys and value types, and those of its nested objects.
    """
    kinds = tuple(map(type, obj.values()))
    if dict not in kinds:
        return tuple(obj), kinds, ()
    return tuple(obj), kinds, tuple(
        (key, tuple(value), tuple(map(type, value.values())))
        for key, value in obj.items() if type(value) is dict)


def shape_keys(shape):
    """Returns the (key, type name) pairs of a layout.

    A nested key is "parent.key" and follows its parent.
    """
    keys, kinds, nested = shape
    inner = {key: (inner_keys, inner_kinds)
             for key, inner_keys, inner_kinds in nested}
    pairs = []
    for key, kind in zip(keys, kinds):
        pairs.append((key, TYPE_NAMES.get(kind, "other")))
        if key in inner:
            inner_keys, inner_kinds = inner[key]
            pairs.extend(
                ("%s.%s" % (key, inner_key),
                 TYPE_NAMES.get(inner_kind, "other"))
                for inner_key, inner_kind in zip(inner_keys, inner_kinds))
    return pairs


def key_table(shapes, total):
    """Returns {key: count, share of total, types}, most frequent key first.

    Args:
        shapes: (layout, count) pairs.
        total: The number of events the shares refer to.
    """
    counts = collections.Counter()
    types = {}
    for shape, count in shapes:
        for key, kind in shape_keys(shape):
            counts[key] += count
            types.setdefault(key, collections.Counter())[kind] += count
    return {key: {"count": count, "share": ratio(count, total),
                  "types": dict(types[key].most_common())}
            for key, count in counts.most_common()}


def top_examples(layouts):
    """Returns an example of each of the KEEP_KEY_SETS most frequent key sets.

    A key set counts all its layouts, whatever their value types, and is shown
    by the example of its most frequent layout.

    Args:
        layouts: (layout, count, example or None) triples.
    """
    key_sets = {}  # Keys -> [events, events of the best layout, its example].
    for shape, count, example in layouts:
        key_set = key_sets.setdefault(frozenset(shape[0]), [0, 0, None])
        key_set[0] += count
        if example is not None and count > key_set[1]:
            key_set[1], key_set[2] = count, example
    top = sorted(key_sets.values(), key=lambda key_set: -key_set[0])
    return [example for _, _, example in top[:KEEP_KEY_SETS]
            if example is not None]


def symbol_names(value):
    """Returns the names in a subscribe-status list; None when it is no list."""
    if type(value) is not list:
        return None
    names = []
    for item in value:
        if type(item) is dict:
            item = item.get("symbol", item)
        names.append(item if type(item) is str else compact(item)[:NAME_CHARS])
    return names


def fails_kind(fails):
    """Returns how a subscribe-status spells its failures."""
    if fails is _MISSING:
        return "missing"
    if fails is None:
        return "null"
    if type(fails) is list:
        return "list" if fails else "empty"
    return "other"


def unit_for_digits(digits):
    """Returns the Unix time unit by digit count: 10 s, 13 ms, 16 us, 19 ns.

    Below 9 digits it is "?": no Unix time.
    """
    if digits < 9:
        return "?"
    if digits <= 11:
        return "s"
    if digits <= 14:
        return "ms"
    if digits <= 17:
        return "us"
    return "ns"


def granularity_label(gcd_ns):
    """Returns in words what all timestamps are multiples of."""
    for step_ns, label in (
            (SECONDS_PER_DAY * NS_PER_SECOND, "multiples of 1 day"),
            (SECONDS_PER_HOUR * NS_PER_SECOND, "multiples of 3600 s"),
            (NS_PER_MINUTE, "multiples of 60 s"),
            (NS_PER_SECOND, "whole seconds"),
            (10 ** 6, "whole milliseconds"),
            (10 ** 3, "whole microseconds")):
        if gcd_ns % step_ns == 0:
            return label
    return "nanoseconds"


def utc(ms):
    """Returns Unix ms as ISO 8601 UTC text with milliseconds; None for None."""
    if ms is None:
        return None
    moment = datetime.datetime.fromtimestamp(
        ms // 1000, tz=datetime.timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%S") + ".%03dZ" % (ms % 1000)


def max_in_window(times, width):
    """Returns the most values of a sorted sequence within less than width."""
    best = 0
    start = 0
    for end, current in enumerate(times):
        while current - times[start] >= width:
            start += 1
        if end - start + 1 > best:
            best = end - start + 1
    return best


def spread(values, digits=3):
    """Returns min / median / p99 / max of a sorted sequence, rounded."""
    stats = {"min": None, "median": None, "p99": None, "max": None}
    if values:
        stats = {"min": values[0], "median": median(values),
                 "p99": percentile(values, 99), "max": values[-1]}
    return {key: rounded(value, digits) for key, value in stats.items()}


def extremes(values, digits=3):
    """Returns min / median / max of a sorted sequence, rounded."""
    return {"min": rounded(values[0] if values else None, digits),
            "median": rounded(median(values), digits),
            "max": rounded(values[-1] if values else None, digits)}


def median(values):
    """Returns the median of a sorted sequence; None when it is empty."""
    count = len(values)
    if count == 0:
        return None
    middle = count // 2
    if count % 2:
        return values[middle]
    return (values[middle - 1] + values[middle]) / 2


def percentile(values, percent):
    """Returns the nearest-rank percentile of a sorted sequence."""
    count = len(values)
    if count == 0:
        return None
    return values[max(1, -(-percent * count // 100)) - 1]


def rounded(value, digits):
    """Returns a float rounded to digits; None and integers as they are."""
    if value is None or isinstance(value, int):
        return value
    return round(value, digits)


def ms_to_seconds(ms):
    """Returns milliseconds as seconds, rounded to 1 ms; None for None."""
    return None if ms is None else round(ms / 1000, 3)


def ratio(part, whole, digits=4):
    """Returns part / whole, rounded; None when whole is zero or None."""
    return round(part / whole, digits) if whole else None


if __name__ == "__main__":
    sys.exit(main())
