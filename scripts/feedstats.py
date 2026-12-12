#!/usr/bin/env python3
"""Summarizes a WebSocket feed recording: the first look at an unknown feed.

    python3 -I scripts/feedstats.py [--json] [options] FILE.jsonl    ("-" = stdin)

Reads the JSONL written by scripts/record-feed.sh (scripts/stamp.py), one line
per frame: {"t_ms": <arrival unix ms>, "raw": "<frame text>"}. A line that is
a JSON object without t_ms and raw, or a JSON array, is a raw frame without an
arrival time (a websocat | tee dump, PLAN §1.2): it counts everywhere except
rates, gaps and lags. A frame that is a JSON object is one event, a JSON array
is a batch of events. Price events are objects whose "event" is "price", or
objects without "event" that have both "symbol" and "price"; the options rename
these fields for a feed of another shape, and a dotted name such as data.p
reads a field of a nested object.

Timestamps are numbers or numeric strings, their unit by digit count (10 s,
13 ms, 16 us, 19 ns; more digits fit no Unix time and are unusable), or ISO
8601 / RFC 3339 strings with up to 9 fraction digits, no zone meaning UTC.

The text report has six sections: Overview, Events, Rates, Time, Fields and
Hints (derived facts with the SPEC section they affect); long lists in it are
cut. --json prints all the data as one JSON object with sorted keys, for tests
and diffs. Without price events, Fields lists the keys of all events, nested
objects one level deep.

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
import datetime
import json
import math
import os
import re
import sys
from array import array
from collections import Counter

EXAMPLE_CHARS = 200     # examples of unknown events and unreadable input
TEXT_ROWS = 12          # symbols and event types listed in the text report
TEXT_FIELDS = 15        # fields (or keys of all events) listed in the text report
TEXT_GROUPS = 5         # symbol groups listed under "below 100 % per symbol"
TEXT_WIDTH = 120        # lines with examples are cut to this width
KEEP_TYPES = 1000       # event types reported (a feed may put ids into "event")
KEEP_EXAMPLES = 50      # unknown event types kept with an example
KEEP_SHAPES = 1000      # key layouts kept for the keys of all events
KEEP_SUBSCRIBES = 10    # subscribe-status events kept in detail
LATE_SHARE = 0.003      # SPEC §8.4: decreases above a few tenths of a percent
SEQ_SHARE = 0.99        # a sequence: in this share of price events, rising at this share of steps
MAX_T_MS = 32503680000000  # year 3000; larger arrival times make a bad line
TS_LIMIT = 10 ** 19     # 20 digits fit no Unix time unit before the year 2286
NS = 10 ** 9
MINUTE_NS = 60 * NS
NS_PER_UNIT = {"?": NS, "s": NS, "ms": 10 ** 6, "us": 10 ** 3, "ns": 1}
EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
ISO_TIME = re.compile(r"(\d{4})-(\d\d)-(\d\d)[Tt ](\d\d):(\d\d)(?::(\d\d)(?:[.,](\d{1,9}))?)?"
                      r"(?:[Zz]|([+-])(\d\d):?(\d\d))?\Z", re.ASCII)
TYPE_NAMES = {int: "number", float: "number", str: "string", type(None): "null",
              dict: "object", list: "array"}
SEQ_FIELDS = ("seq", "sequence", "seq_no", "seqno", "sequence_number", "id",
              "msg_id", "message_id", "offset")
SEQ_SET = frozenset(SEQ_FIELDS)
TD_OPTIONAL = ("bid", "ask", "day_volume")
_MISSING = object()
_CTRL = {c: "\\x%02x" % c for c in list(range(32)) + list(range(127, 160))}


def unit_for_digits(digits):
    """Unix time unit by digit count: 10 s, 13 ms, 16 us, 19 ns; "?" below 9."""
    if digits < 9:
        return "?"
    if digits <= 11:
        return "s"
    if digits <= 14:
        return "ms"
    if digits <= 17:
        return "us"
    return "ns"


def compact(value):
    """One-line JSON for examples; never raises."""
    try:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError, RecursionError):
        return repr(value)


def clean(text):
    """Makes input text safe for a terminal: no control characters or surrogates."""
    return text.translate(_CTRL).encode("utf-8", "backslashreplace").decode("utf-8")


def cut(text, width):
    return text if len(text) <= width else text[:width - 3] + "..."


def finite(value):
    """The value with every non-finite float replaced by None: it dumps as strict JSON."""
    if type(value) is float:
        return value if math.isfinite(value) else None
    if type(value) is dict:
        return {k: finite(v) for k, v in value.items()}
    if type(value) is list:
        return [finite(v) for v in value]
    return value


def dotted(name):
    """The key path of a dotted field name ("data.p"), or None for a plain name."""
    return tuple(name.split(".")) if "." in name else None


def field(obj, name, path):
    """obj[name]; when obj has no such key, the value at the dotted path; else _MISSING."""
    value = obj.get(name, _MISSING)
    if value is _MISSING and path:
        for key in path:
            if type(obj) is not dict:
                return _MISSING
            obj = obj.get(key, _MISSING)
        value = obj
    return value


def shape_of(obj):
    """Hashable layout of an object: keys and value types, and those of its nested objects."""
    kinds = tuple(map(type, obj.values()))
    if dict not in kinds:
        return tuple(obj), kinds, ()
    return tuple(obj), kinds, tuple((k, tuple(v), tuple(map(type, v.values())))
                                    for k, v in obj.items() if type(v) is dict)


def shape_keys(shape):
    """(key, type name) pairs of a layout; a nested key is "parent.key", after its parent."""
    keys, kinds, nested = shape
    inner = {k: (sub_keys, sub_kinds) for k, sub_keys, sub_kinds in nested}

    out = []
    for key, kind in zip(keys, kinds):
        out.append((key, TYPE_NAMES.get(kind, "other")))
        if key in inner:
            sub_keys, sub_kinds = inner[key]
            out.extend(("%s.%s" % (key, k), TYPE_NAMES.get(t, "other"))
                       for k, t in zip(sub_keys, sub_kinds))
    return out


def key_table(shapes, total):
    """{key: count, share of total, types} over (layout, count) pairs, most frequent first."""
    counts = Counter()
    types = {}
    for shape, n in shapes:
        for key, kind in shape_keys(shape):
            counts[key] += n
            types.setdefault(key, Counter())[kind] += n

    return {key: {"count": n, "share": ratio(n, total), "types": dict(types[key].most_common())}
            for key, n in counts.most_common()}


def median(values):
    """Median of a sorted sequence; None when empty."""
    n = len(values)
    if n == 0:
        return None
    m = n // 2
    return values[m] if n % 2 else (values[m - 1] + values[m]) / 2


def rank(values, percent):
    """Nearest-rank percentile (integer percent) of a sorted sequence."""
    n = len(values)
    if n == 0:
        return None
    return values[max(1, -(-percent * n // 100)) - 1]


def spread(values, digits=3):
    """min / median / p99 / max of a sorted sequence."""
    out = {"min": None, "median": None, "p99": None, "max": None}
    if values:
        out = {"min": values[0], "median": median(values), "p99": rank(values, 99),
               "max": values[-1]}
    return {k: rnd(v, digits) for k, v in out.items()}


def rnd(value, digits):
    if value is None or isinstance(value, int):
        return value
    return round(value, digits)


def ratio(part, whole, digits=4):
    return round(part / whole, digits) if whole else None


def max_in_window(times, width):
    """Most values of a sorted sequence that differ by less than width."""
    best = 0
    i = 0
    for j, t in enumerate(times):
        while t - times[i] >= width:
            i += 1
        if j - i + 1 > best:
            best = j - i + 1
    return best


def utc(ms):
    if ms is None:
        return None
    d = datetime.datetime.fromtimestamp(ms // 1000, tz=datetime.timezone.utc)
    return d.strftime("%Y-%m-%dT%H:%M:%S") + ".%03dZ" % (ms % 1000)


def granularity_label(gcd_ns):
    for step, label in ((86400 * NS, "multiples of 1 day"), (3600 * NS, "multiples of 3600 s"),
                        (MINUTE_NS, "multiples of 60 s"), (NS, "whole seconds"),
                        (10 ** 6, "whole milliseconds"), (10 ** 3, "whole microseconds")):
        if gcd_ns % step == 0:
            return label
    return "nanoseconds"


def symbol_names(value):
    """Symbol names from a subscribe-status list ("success" or "fails")."""
    if type(value) is not list:
        return None

    names = []
    for item in value:
        if type(item) is dict:
            item = item.get("symbol", item)
        names.append(item if type(item) is str else compact(item)[:40])
    return names


class _Symbol:
    """Per-symbol state. Comparisons are with the previous tick of the symbol."""

    __slots__ = ("ticks", "arrivals", "price", "pairs", "repeats", "seq",
                 "ts", "ts_top", "ts_pairs", "ts_same", "ts_down", "ts_down_max")

    def __init__(self):
        self.ticks = 0
        self.arrivals = array("q")  # of the ticks with an arrival time
        self.seq = None             # sequence candidate field -> its last integer
        self.price = None
        self.pairs = 0
        self.repeats = 0
        self.ts = None
        self.ts_top = None
        self.ts_pairs = 0
        self.ts_same = 0
        self.ts_down = 0
        self.ts_down_max = 0


class _Sequence:
    """A sequence-number candidate field of price events (SEQ_FIELDS)."""

    __slots__ = ("values", "integers", "strings", "pairs", "increasing", "equal")

    def __init__(self):
        self.values = self.integers = self.strings = 0
        self.pairs = self.increasing = self.equal = 0  # consecutive integers of a symbol

    def verdict(self):
        """(True, None) for a sequence, (False, why) for none, (None, None) if it cannot be told."""
        if self.integers < self.values:
            return False, ("a string" if self.strings == self.values else
                           "not an integer" if not self.integers else "not always an integer")
        if not self.pairs:
            return None, None
        if self.increasing >= SEQ_SHARE * self.pairs:
            return True, None
        if self.equal == self.pairs:
            return False, "constant within a symbol"
        return False, ("increases within a symbol in only %.0f %% of ticks"
                       % (100.0 * self.increasing / self.pairs))


class Analyzer:
    """Streaming analyzer: add_line() for every input line, then report()."""

    def __init__(self, event_field="event", price_event="price", symbol_field="symbol",
                 price_field="price", ts_field="timestamp"):
        self.options = {"event_field": event_field, "price_event": price_event,
                        "symbol_field": symbol_field, "price_field": price_field,
                        "ts_field": ts_field}

        self.event_field = event_field
        self.price_event = price_event
        self.symbol_field = symbol_field
        self.price_field = price_field
        self.ts_field = ts_field

        self.event_path = dotted(event_field)
        self.symbol_path = dotted(symbol_field)
        self.price_path = dotted(price_field)
        self.ts_path = dotted(ts_field)

        # Sequence candidates: top-level, and next to a nested price ("data.seq" for data.p).
        self.seq_fields = [(name, None) for name in SEQ_FIELDS]
        if self.price_path:
            parent = self.price_path[:-1]
            self.seq_fields += [(".".join(parent + (name,)), parent + (name,))
                                for name in SEQ_FIELDS]

        self.lines = 0
        self.bad_lines = 0
        self.bad_example = None
        self.bad_first = None   # line numbers of the first and the last bad line
        self.bad_last = None
        self.raw_lines = 0      # raw frames: lines without the {t_ms, raw} wrapper
        self.frames = 0
        self.non_json = 0
        self.non_json_example = None
        self.arrays = 0
        self.array_max = 0
        self.non_object = 0
        self.non_object_example = None
        self.errors = 0
        self.error_example = None
        self.sizes = Counter()
        self.arrivals = array("q")
        self.arrival_back = 0

        self.events = 0
        self.types = Counter()
        self.examples = {}
        self.no_event = 0
        self.no_event_example = None
        self.subscribes = []
        self.subscribe_count = 0
        self.subscribe_ms = None
        self.price_after_subscribe_ms = None
        self.heartbeats = Counter()

        self.event_shapes = {}  # layout of an event that is no price -> [count, example]
        self.shapes_dropped = 0

        self.ticks = 0
        self.symbols = {}
        self.price_shapes = {}  # layout of a price event -> [Counter(symbol), example]
        self.price_invalid = 0
        self.seq = {}            # sequence candidate field -> _Sequence

        self.ts_missing = 0
        self.ts_unusable = 0
        self.ts_unusable_example = None
        self.ts_iso_example = None
        self.ts_strings = 0
        self.ts_fractional = 0
        self.ts_digits = Counter()
        self.ts_units = Counter()
        self.ts_count = 0
        self.ts_first = None
        self.ts_varied = False
        self.ts_gcd = 0
        self.ts_minutes = 0
        self.lags = array("d")
        self.ts_newest = None
        self.new_value_lags = array("d")
        self.symbol_new_value_lags = array("d")

    # --- input --------------------------------------------------------------

    def add_line(self, line):
        """Takes one input line (bytes or str) of the recording."""
        self.lines += 1
        try:
            rec = json.loads(line)
        except (ValueError, RecursionError):
            return self._bad(line)

        kind = type(rec)
        if kind is dict and ("raw" in rec or "t_ms" in rec):
            raw = rec.get("raw")
            t = rec.get("t_ms")
            if type(raw) is not str or type(t) not in (int, float) or not 0 <= t <= MAX_T_MS:
                return self._bad(line)
            t, value = int(t), _MISSING
        elif kind is dict or kind is list:  # a raw frame, as websocat | tee writes them
            self.raw_lines += 1
            if isinstance(line, bytes):
                line = line.decode("utf-8-sig", "replace")
            raw, t, value = line.rstrip("\r\n"), None, rec
        else:
            return self._bad(line)

        try:
            self._frame(t, raw, value)
        except Exception as e:  # a bug here must not cost the rest of the report
            self.errors += 1
            if self.error_example is None:
                self.error_example = ("%s: %s" % (type(e).__name__, e))[:EXAMPLE_CHARS]

    def _bad(self, line):
        self.bad_lines += 1
        self.bad_last = self.lines
        if self.bad_example is None:
            self.bad_first = self.lines
            if isinstance(line, bytes):
                line = line.decode("utf-8", "replace")
            self.bad_example = line.rstrip("\r\n")[:EXAMPLE_CHARS]

    def _frame(self, t, raw, value=_MISSING):
        """One frame; t is its arrival time (None for a raw frame), value its parsed JSON."""
        self.frames += 1
        self.sizes[len(raw) if raw.isascii() else len(raw.encode("utf-8", "surrogatepass"))] += 1

        if t is not None:
            if self.arrivals and t < self.arrivals[-1]:
                self.arrival_back += 1
            self.arrivals.append(t)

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
            self._event(value, t, raw)
        elif kind is list:
            self.arrays += 1
            if len(value) > self.array_max:
                self.array_max = len(value)
            for item in value:
                if type(item) is dict:
                    self._event(item, t, None)
                else:
                    self._non_object(item)
        else:
            self._non_object(value)

    def _non_object(self, value):
        self.non_object += 1
        if self.non_object_example is None:
            self.non_object_example = compact(value)[:EXAMPLE_CHARS]

    def _event(self, obj, t, raw):
        self.events += 1
        shape = shape_of(obj)
        name = obj.get(self.event_field, _MISSING)
        if name is _MISSING and self.event_path:
            name = field(obj, self.event_field, self.event_path)

        if name is _MISSING:
            self.no_event += 1
            if self.no_event_example is None:
                self.no_event_example = (raw or compact(obj))[:EXAMPLE_CHARS]
            if (field(obj, self.symbol_field, self.symbol_path) is not _MISSING
                    and field(obj, self.price_field, self.price_path) is not _MISSING):
                return self._price(obj, t, shape, raw)
            return self._other_shape(shape, obj, raw)

        if type(name) is not str:
            name = "(%s) %s" % (TYPE_NAMES.get(type(name), "other"), compact(name)[:40])
        counted = name in self.types or len(self.types) < KEEP_TYPES
        if counted:
            self.types[name] += 1

        if name == self.price_event:
            return self._price(obj, t, shape, raw)

        self._other_shape(shape, obj, raw)
        if name == "subscribe-status":
            self._subscribe_status(obj, t)
        elif name == "heartbeat":
            status = obj.get("status")
            self.heartbeats[status if type(status) is str else compact(status)] += 1
        elif counted and name not in self.examples and len(self.examples) < KEEP_EXAMPLES:
            self.examples[name] = (raw or compact(obj))[:EXAMPLE_CHARS]

    def _other_shape(self, shape, obj, raw):
        """Counts the key layout of an event that is no price event."""
        seen = self.event_shapes.get(shape)
        if seen is not None:
            seen[0] += 1
        elif len(self.event_shapes) < KEEP_SHAPES:
            self.event_shapes[shape] = [1, (raw or compact(obj))[:EXAMPLE_CHARS]]
        else:
            self.shapes_dropped += 1

    def _subscribe_status(self, obj, t):
        self.subscribe_count += 1
        if self.subscribe_ms is None and t is not None:
            self.subscribe_ms = t

        if len(self.subscribes) >= KEEP_SUBSCRIBES:
            return

        fails = obj.get("fails", _MISSING)
        if fails is _MISSING:
            fails_kind = "missing"
        elif fails is None:
            fails_kind = "null"
        elif type(fails) is list:
            fails_kind = "list" if fails else "empty"
        else:
            fails_kind = "other"

        status = obj.get("status")
        self.subscribes.append({
            "t_ms": t,
            "status": status if type(status) is str else compact(status),
            "success": symbol_names(obj.get("success")),
            "fails": symbol_names(fails) if fails is not _MISSING else None,
            "fails_kind": fails_kind,
        })

    def _price(self, obj, t, shape, raw):
        self.ticks += 1

        sym = obj.get(self.symbol_field, _MISSING)
        if sym is _MISSING and self.symbol_path:
            sym = field(obj, self.symbol_field, self.symbol_path)
        if type(sym) is not str:
            sym = "(none)" if sym is None or sym is _MISSING else compact(sym)[:64]

        st = self.symbols.get(sym)
        if st is None:
            st = self.symbols[sym] = _Symbol()
        st.ticks += 1

        if t is not None:
            if self.subscribe_ms is not None and self.price_after_subscribe_ms is None:
                self.price_after_subscribe_ms = t - self.subscribe_ms
            st.arrivals.append(t)

        layout = self.price_shapes.get(shape)
        if layout is None:
            example = None
            if len(self.price_shapes) < KEEP_SHAPES:
                example = (raw or compact(obj))[:EXAMPLE_CHARS]
            layout = self.price_shapes[shape] = [Counter(), example]
        layout[0][sym] += 1

        if self.price_path or not SEQ_SET.isdisjoint(shape[0]):
            for name, path in self.seq_fields:
                value = obj.get(name, _MISSING) if path is None else field(obj, name, path)
                if value is not _MISSING:
                    self._sequence(st, name, value)

        p = obj.get(self.price_field, _MISSING)
        if p is _MISSING and self.price_path:
            p = field(obj, self.price_field, self.price_path)
        kind = type(p)
        if kind is str:
            try:
                p = float(p)
                kind = float
            except ValueError:
                kind = None

        if (kind is int or kind is float and math.isfinite(p)) and p > 0:
            if st.price is not None:
                st.pairs += 1
                if p == st.price:
                    st.repeats += 1
            st.price = p
        else:
            self.price_invalid += 1
            st.price = None

        ts = obj.get(self.ts_field, _MISSING)
        if ts is _MISSING and self.ts_path:
            ts = field(obj, self.ts_field, self.ts_path)
        if ts is _MISSING:
            self.ts_missing += 1
            return
        ns, unit = self._timestamp(ts)
        if ns is None:
            return

        self.ts_count += 1
        self.ts_units[unit] += 1
        if self.ts_first is None:
            self.ts_first = ns
        elif ns != self.ts_first:
            self.ts_varied = True
        self.ts_gcd = math.gcd(self.ts_gcd, ns)
        if ns % MINUTE_NS == 0:
            self.ts_minutes += 1

        if unit != "?" and t is not None:
            lag = t / 1000 - ns / NS
            self.lags.append(lag)
            if self.ts_newest is None:
                self.ts_newest = ns
            elif ns > self.ts_newest:
                self.ts_newest = ns
                self.new_value_lags.append(lag)
            if st.ts_top is None:
                st.ts_top = ns
            elif ns > st.ts_top:
                st.ts_top = ns
                self.symbol_new_value_lags.append(lag)

        prev = st.ts
        if prev is not None:
            st.ts_pairs += 1
            if ns == prev:
                st.ts_same += 1
            elif ns < prev:
                st.ts_down += 1
                if prev - ns > st.ts_down_max:
                    st.ts_down_max = prev - ns
        st.ts = ns

    def _sequence(self, st, name, value):
        """Counts a SEQ_FIELDS value: an integer, and above the symbol's previous one?"""
        seq = self.seq.get(name)
        if seq is None:
            seq = self.seq[name] = _Sequence()
        seq.values += 1

        last = st.seq
        if last is None:
            last = st.seq = {}

        if type(value) is not int:  # bool is no integer here
            if type(value) is str:
                seq.strings += 1
            last.pop(name, None)
            return

        seq.integers += 1
        prev = last.get(name)
        if prev is not None:
            seq.pairs += 1
            if value > prev:
                seq.increasing += 1
            elif value == prev:
                seq.equal += 1
        last[name] = value

    def _timestamp(self, value):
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
                    return self._iso(original, text)
            kind = type(value)

        # NaN and infinities fail the range test too.
        if (kind is int or kind is float) and -TS_LIMIT < value < TS_LIMIT:
            whole = int(value)
            digits = len(str(-whole if whole < 0 else whole))
            unit = unit_for_digits(digits)
            self.ts_digits[digits] += 1
            if value == whole:
                return whole * NS_PER_UNIT[unit], unit
            self.ts_fractional += 1
            per_us = NS_PER_UNIT[unit] // 1000  # floats carry microseconds at best
            return (int(round(value * per_us)) * 1000 if per_us else whole), unit

        return self._unusable(original)

    def _unusable(self, value):
        self.ts_unusable += 1
        if self.ts_unusable_example is None:
            self.ts_unusable_example = cut(compact(value), 40)
        return None, None

    def _iso(self, value, text):
        """ISO 8601 / RFC 3339 to exact nanoseconds; no zone means UTC."""
        m = ISO_TIME.match(text)
        if m is None:
            return self._unusable(value)

        year, month, day, hour, minute, second, fraction, sign, off_h, off_m = m.groups()
        try:
            d = datetime.datetime(int(year), int(month), int(day), int(hour), int(minute),
                                  int(second or 0), tzinfo=datetime.timezone.utc)
        except ValueError:
            return self._unusable(value)

        offset = 0
        if sign:
            if int(off_h) > 23 or int(off_m) > 59:
                return self._unusable(value)
            offset = (int(off_h) * 3600 + int(off_m) * 60) * (1 if sign == "+" else -1)

        if self.ts_iso_example is None:
            self.ts_iso_example = cut(compact(value), 60)

        delta = d - EPOCH
        seconds = delta.days * 86400 + delta.seconds - offset
        return seconds * NS + int((fraction or "").ljust(9, "0")), "iso"

    # --- report -------------------------------------------------------------

    def report(self, source=None):
        """All results as a dict of plain JSON values (insertion order = text order)."""
        times = self.arrivals if not self.arrival_back else sorted(self.arrivals)
        first = times[0] if times else None
        last = times[-1] if times else None
        span_s = (last - first) / 1000 if times else None
        rate_base = span_s if span_s else None

        sizes = []
        for size in sorted(self.sizes):
            sizes.extend([size] * self.sizes[size])

        overview = {
            "input_lines": self.lines,
            "bad_lines": self.bad_lines,
            "bad_line_example": self.bad_example,
            "bad_first_line": self.bad_first,
            "last_line_bad": self.bad_last is not None and self.bad_last == self.lines,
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
            "span": {"first_ms": first, "last_ms": last, "first_utc": utc(first),
                     "last_utc": utc(last), "seconds": rnd(span_s, 3)},
            "frame_bytes": spread(sizes),
        }

        subscribes = [dict(s, at_s=None if s["t_ms"] is None or first is None
                           else rnd((s["t_ms"] - first) / 1000, 3)) for s in self.subscribes]
        unknown = {name: {"count": self.types[name], "example": example}
                   for name, example in self.examples.items()}
        events = {
            "total": self.events,
            "by_type": dict(sorted(self.types.items(), key=lambda kv: (-kv[1], kv[0]))),
            "no_event_field": self.no_event,
            "no_event_example": self.no_event_example,
            "subscribe_status_count": self.subscribe_count,
            "subscribe_status": subscribes,
            "first_price_after_subscribe_s": rnd(
                None if self.price_after_subscribe_ms is None
                else self.price_after_subscribe_ms / 1000, 3),
            "heartbeat_replies": sum(self.heartbeats.values()),
            "heartbeat_status": dict(self.heartbeats),
            "unknown": unknown,
        }

        rates, time_, fields = self._rates(times, rate_base), self._time(), self._fields()
        out = {
            "source": source,
            "options": dict(self.options),
            "overview": overview,
            "events": events,
            "rates": rates,
            "time": time_,
            "fields": fields,
        }
        out["hints"] = hints(out)
        return out

    def _rates(self, times, span_s):
        """Counts of all ticks; rates and gaps of those with an arrival time."""
        per_symbol = {}
        pairs = repeats = timed = 0

        order = sorted(self.symbols.items(), key=lambda kv: (-kv[1].ticks, kv[0]))
        for name, st in order:
            arr = st.arrivals
            timed += len(arr)
            gaps = sorted(b - a for a, b in zip(arr, arr[1:]))
            pairs += st.pairs
            repeats += st.repeats
            per_symbol[name] = {
                "ticks": st.ticks,
                "ticks_per_s": ratio(len(arr), span_s),
                "gap_median_s": rnd(None if not gaps else median(gaps) / 1000, 3),
                "gap_max_s": rnd(None if not gaps else gaps[-1] / 1000, 3),
                "repeats": st.repeats,
                "repeat_share": ratio(st.repeats, st.pairs),
            }

        subscribed = []
        for s in self.subscribes:
            for name in s["success"] or ():
                if name not in subscribed:
                    subscribed.append(name)

        return {
            "frames_per_s": ratio(len(times), span_s),
            "price_ticks": self.ticks,
            "ticks_per_s": ratio(timed, span_s),
            "max_frames_100ms": max_in_window(times, 100),
            "max_frames_1s": max_in_window(times, 1000),
            "repeat_share": ratio(repeats, pairs),
            "symbols_total": len(self.symbols),
            "symbols": per_symbol,
            "subscribed_without_ticks": [n for n in subscribed if n not in self.symbols],
        }

    def _time(self):
        pairs = same = down = 0
        down_max = 0
        for st in self.symbols.values():
            pairs += st.ts_pairs
            same += st.ts_same
            down += st.ts_down
            down_max = max(down_max, st.ts_down_max)

        lags = sorted(self.lags)
        fresh = sorted(self.new_value_lags)
        fresh_sym = sorted(self.symbol_new_value_lags)

        unit = None
        if self.ts_units:
            unit = self.ts_units.most_common(1)[0][0]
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
            "digits": {str(d): n for d, n in sorted(self.ts_digits.items())},
            "units": dict(self.ts_units.most_common()),
            "unit": unit,
            "granularity_s": None if granularity is None else rnd(granularity / NS, 9),
            "granularity": None if granularity is None else granularity_label(granularity),
            "minute_multiple_share": ratio(self.ts_minutes, self.ts_count),
            "decreases": down,
            "max_decrease_s": rnd(down_max / NS, 3),
            "pairs": pairs,
            "same_as_previous_share": ratio(same, pairs),
            "lag_s": spread(lags),
            "new_values": len(fresh),
            "new_value_lag_s": {"min": rnd(fresh[0] if fresh else None, 3),
                                "median": rnd(median(fresh), 3),
                                "max": rnd(fresh[-1] if fresh else None, 3)},
            "symbol_new_values": len(fresh_sym),
            "symbol_new_value_lag_s": {"min": rnd(fresh_sym[0] if fresh_sym else None, 3),
                                       "median": rnd(median(fresh_sym), 3),
                                       "max": rnd(fresh_sym[-1] if fresh_sym else None, 3)},
        }

    def _fields(self):
        by_symbol = {}
        price_counts = []  # (layout, count, example) of price events
        for shape, (per_symbol, example) in self.price_shapes.items():
            keys = [key for key, _ in shape_keys(shape)]
            for sym, n in per_symbol.items():
                sym_counts = by_symbol.setdefault(sym, Counter())
                for key in keys:
                    sym_counts[key] += n
            price_counts.append((shape, sum(per_symbol.values()), example))

        every = price_counts + [(shape, n, example)
                                for shape, (n, example) in self.event_shapes.items()]
        table = key_table(((shape, n) for shape, n, _ in price_counts), self.ticks)

        partial = {}
        for sym, st in sorted(self.symbols.items(), key=lambda kv: (-kv[1].ticks, kv[0])):
            sym_counts = by_symbol.get(sym, Counter())
            missing = {key: ratio(sym_counts[key], st.ticks) for key in table
                       if sym_counts[key] < st.ticks}
            if missing:
                partial[sym] = missing

        sequence = {}
        for name, seq in self.seq.items():
            is_seq, why = seq.verdict()
            sequence[name] = {"values": seq.values, "share": ratio(seq.values, self.ticks),
                              "integers": seq.integers, "strings": seq.strings,
                              "pairs": seq.pairs, "increasing": seq.increasing,
                              "equal": seq.equal, "sequence": is_seq, "why_not": why}

        # Examples of the three most frequent key sets.
        groups = {}
        for shape, n, example in every:
            group = groups.setdefault(frozenset(shape[0]), [0, 0, None])
            group[0] += n
            if example is not None and n > group[1]:
                group[1], group[2] = n, example
        examples = [g[2] for g in sorted(groups.values(), key=lambda g: -g[0])[:3]
                    if g[2] is not None]

        return {
            "price_events": self.ticks,
            "price_invalid": self.price_invalid,
            "fields": table,
            "partial_by_symbol": partial,
            "sequence": sequence,
            "all_events": {
                "events": self.events,
                "keys": key_table(((shape, n) for shape, n, _ in every), self.events),
                "examples": examples,
                "not_counted": self.shapes_dropped,
            },
        }


def hints(rep):
    """Short derived facts; each line only when it is true."""
    ov, ev, rt, tm, fl = rep["overview"], rep["events"], rep["rates"], rep["time"], rep["fields"]
    opts = rep["options"]
    out = []

    if ov["analyzer_errors"]:
        out.append("analyzer failed on %d frames (%s): the report is partial"
                   % (ov["analyzer_errors"], ov["analyzer_error_example"]))

    if not ov["frames"] and ov["bad_lines"]:
        out.append("no frames: no input line is a recording line or a JSON frame - is this a "
                   "scripts/record-feed.sh recording?")
    elif not ov["frames"]:
        out.append("no frames: the feed sent nothing - check URL, key and subscribe message")
    elif not rt["price_ticks"]:
        out.append('no price events (%s == "%s", or objects with "%s" and "%s"): find their '
                   "fields among the keys under Fields"
                   % (opts["event_field"], opts["price_event"], opts["symbol_field"],
                      opts["price_field"]))
        out.append("then rerun with --event-field, --price-event, --symbol-field, --price-field, "
                   "--ts-field; data.p reads a nested field")

    if ov["raw_frame_lines"]:
        out.append("%d input lines are raw frames, not {t_ms, raw} (websocat | tee?): no rates, "
                   "gaps or lags - use scripts/record-feed.sh" % ov["raw_frame_lines"])
    if ov["array_frames"]:
        out.append("arrays present (%d frames, up to %d events): decoder must accept arrays"
                   % (ov["array_frames"], ov["array_max_events"]))
    if ov["non_json_frames"]:
        out.append("%d frames are not JSON: decoder must skip them, not stop"
                   % ov["non_json_frames"])

    units = tm["units"]
    if len(units) > 1:
        out.append("timestamp units are mixed (%s): convert per value"
                   % ", ".join("%s %d" % kv for kv in units.items()))
    elif tm["unit"] == "?":
        out.append("timestamp has fewer than 9 digits: not Unix time - use receive time")
    elif tm["unit"] == "iso":
        out.append("timestamp is an ISO 8601 string, e.g. %s: parse it in the adapter "
                   "(SPEC §5.3 wants ms)" % tm["iso_example"])
    elif tm["unit"] in ("ms", "us", "ns"):
        out.append("timestamp is Unix %s, not seconds: Tick.TS = %s (SPEC §5.3)"
                   % (tm["unit"], {"ms": "timestamp", "us": "timestamp / 1000",
                                   "ns": "timestamp / 1e6"}[tm["unit"]]))

    if tm["strings"] and tm["unit"] != "iso":
        out.append("timestamp is a JSON string in %d events" % tm["strings"])
    if tm["missing"] or tm["unusable"]:
        first = "" if tm["unusable_example"] is None else " (first: %s)" % tm["unusable_example"]
        out.append("timestamp missing in %d and unusable in %d price events%s: Tick.TS needs a "
                   "fallback" % (tm["missing"], tm["unusable"], first))

    step = tm["granularity_s"]
    if tm["values"] >= 10 and step is None:
        over = "" if ov["span"]["seconds"] is None else " over %s s" % num(ov["span"]["seconds"])
        out.append("timestamp never changed in %d ticks%s: coarse (minute?) or stale - "
                   "record longer" % (tm["values"], over))
    elif step and step >= 60:
        out.append("timestamp truncated to %s: use receive time for windows and cooldown (SPEC §5.2)"
                   % ("minutes" if step % 3600 else "hours"))
    elif step and step >= 1 and (tm["same_as_previous_share"] or 0) >= 0.1:
        out.append("timestamp resolution %g s and %.0f %% of ticks repeat the previous one: "
                   "(symbol, timestamp) is not a tick identity (SPEC §8.4)"
                   % (step, 100 * tm["same_as_previous_share"]))

    if tm["pairs"]:
        share = tm["decreases"] / tm["pairs"]
        if share > LATE_SHARE:
            out.append("timestamp decreases within a symbol in %.2f %% of ticks (up to %g s): "
                       "LATE_POLICY=accept (SPEC §8.4)" % (100 * share, tm["max_decrease_s"]))
        elif tm["decreases"]:
            out.append("timestamp decreases within a symbol at %d of %d ticks (up to %g s): rare, "
                       "keep LATE_POLICY=drop (SPEC §8.4)"
                       % (tm["decreases"], tm["pairs"], tm["max_decrease_s"]))
        else:
            out.append("timestamp never decreases within a symbol: LATE_POLICY=drop is safe (SPEC §8.4)")

    if (tm["lag_s"]["min"] or 0) < -1:
        out.append("timestamp is ahead of arrival by up to %g s: clocks differ, do not compare "
                   "feed time with local time" % -tm["lag_s"]["min"])

    price = fl["fields"].get(opts["price_field"])
    if price and price["types"].get("string"):
        share = price["types"]["string"] / fl["price_events"]
        out.append("price is a JSON string%s: decode it from a string"
                   % ("" if share == 1 else " in %.1f %% of price events" % (100 * share)))
    if fl["price_invalid"]:
        out.append("%d price events have no positive finite price: the decoder rejects them (SPEC §5.4)"
                   % fl["price_invalid"])

    for s in ev["subscribe_status"]:
        if s["fails_kind"] == "null":
            out.append("subscribe-status fails is null, not []: treat null as no failures")
            break
    rejected = []
    for s in ev["subscribe_status"]:
        for name in s["fails"] or ():
            if name not in rejected:
                rejected.append(name)
    if rejected:
        out.append("rejected by subscribe: %s" % ", ".join(rejected[:10]))
    if rt["subscribed_without_ticks"]:
        out.append("subscribed but silent: %s (market closed?)"
                   % ", ".join(rt["subscribed_without_ticks"][:10]))

    if fl["price_events"]:
        found = False
        for name, s in fl["sequence"].items():  # SPEC §8.4 drops Seq <= lastSeq of the symbol
            if s["share"] < SEQ_SHARE:
                continue
            if s["sequence"] and not found:
                out.append('price events carry "%s", increasing within each symbol: fill '
                           "Tick.Seq, deduplication becomes exact (SPEC §8.4)" % name)
                found = True
            elif s["sequence"] is None:
                out.append('field "%s": every symbol has one tick, so it may or may not be a '
                           "sequence - record longer before using it as Tick.Seq" % name)
            elif s["sequence"] is False:
                out.append('field "%s" is not a sequence (%s): leave Tick.Seq 0 (SPEC §5.3)'
                           % (name, s["why_not"]))
        if not any(k in fl["fields"] for k in TD_OPTIONAL):
            out.append("no bid/ask/day_volume in price events")

    if (rt["repeat_share"] or 0) >= 0.1:
        out.append("%.0f %% of ticks repeat the previous price of their symbol: a repeat is not "
                   "a duplicate (SPEC §5.2)" % (100 * rt["repeat_share"]))

    if ov["bad_lines"] == 1 and ov["last_line_bad"] and ov["frames"]:
        out.append("the last input line is cut (normal when a recording stops): skipped")
    elif ov["bad_lines"]:
        out.append("%d input lines skipped as unreadable (first: line %d)"
                   % (ov["bad_lines"], ov["bad_first_line"]))
    if ov["arrival_backwards"]:
        out.append("arrival time goes back at %d frames: joined recordings? windows use sorted times"
                   % ov["arrival_backwards"])

    return out


# --- text ---------------------------------------------------------------------


def num(value, unit=""):
    """Compact number for the text report."""
    if value is None:
        return "-"
    if isinstance(value, int):
        return "%d%s" % (value, unit)

    a = abs(value)
    if a >= 100:
        text = "%.0f" % value
    elif a >= 10:
        text = "%.1f" % value
    elif a >= 0.1 or a == 0:
        text = "%.2f" % value
    else:
        text = "%.3g" % value
    return text + unit


def pct(share):
    return "-" if share is None else "%.1f %%" % (100 * share)


def listing(names, limit=8):
    shown = ", ".join(clean(n) for n in names[:limit])
    return shown + (" +%d more" % (len(names) - limit) if len(names) > limit else "")


def key_rows(table, noun):
    """Text rows of a key table (most frequent first): share and types, TEXT_FIELDS at most."""
    rows = list(table.items())
    width = min(32, max([18] + [len(clean(name)) for name, _ in rows[:TEXT_FIELDS]]))
    out = []

    for name, f in rows[:TEXT_FIELDS]:
        kinds = f["types"]
        out.append("  %-*s %8s  %s" % (width, clean(name)[:width], pct(f["share"]),
                                       ", ".join("%s %d" % kv for kv in kinds.items())
                                       if len(kinds) > 1 else next(iter(kinds))))
    if len(rows) > TEXT_FIELDS:
        out.append("  ... %d more %s (see --json)" % (len(rows) - TEXT_FIELDS, noun))
    return out


def render(rep):
    """The text report, about 50 lines for a 30-minute recording."""
    ov, ev, rt, tm, fl = rep["overview"], rep["events"], rep["rates"], rep["time"], rep["fields"]
    opts = rep["options"]
    out = ["feedstats %s" % clean(str(rep["source"] or "-"))]
    defaults = Analyzer().options
    changed = ["%s=%s" % (k, v) for k, v in opts.items() if defaults[k] != v]
    if changed:
        out[0] += "  (" + ", ".join(clean(c) for c in changed) + ")"

    out += ["", "Overview"]
    out.append("  input lines    %d, bad %d" % (ov["input_lines"], ov["bad_lines"]))
    if ov["bad_line_example"] is not None:
        out.append("    first bad    %s" % clean(ov["bad_line_example"][:100]))
    if ov["raw_frame_lines"]:
        out.append("  raw frames     %d lines without {t_ms, raw}: no arrival times"
                   % ov["raw_frame_lines"])
    out.append("  frames         %d: non-JSON %d, arrays %d (max %d events)"
               % (ov["frames"], ov["non_json_frames"], ov["array_frames"], ov["array_max_events"]))
    if ov["non_json_example"] is not None:
        out.append("    non-JSON     %s" % clean(ov["non_json_example"][:100]))
    if ov["non_object_values"]:
        out.append("  non-object     %d JSON values, e.g. %s"
                   % (ov["non_object_values"], clean(ov["non_object_example"][:80])))

    span = ov["span"]
    if span["first_utc"]:
        first, last = (u[:-1].replace("T", " ") for u in (span["first_utc"], span["last_utc"]))
        out.append("  span           %s .. %s UTC (%.1f s)" % (
            first, last[11:] if last[:10] == first[:10] else last, span["seconds"]))
    fb = ov["frame_bytes"]
    out.append("  frame bytes    min %s, median %s, p99 %s, max %s" % tuple(
        "-" if fb[k] is None else "%g" % fb[k] for k in ("min", "median", "p99", "max")))

    if ov["arrival_backwards"]:
        out.append("  arrival back   %d times" % ov["arrival_backwards"])
    if ov["analyzer_errors"]:
        out.append("  ANALYZER ERRORS %d: %s" % (ov["analyzer_errors"],
                                                 clean(ov["analyzer_error_example"])))

    out += ["", "Events  (%d in %d frames)" % (ev["total"], ov["frames"])]
    types = list(ev["by_type"].items())
    for name, n in types[:TEXT_ROWS]:
        extra = ""
        if name == "heartbeat":
            extra = "  status " + ", ".join("%s %d" % (clean(k), v)
                                            for k, v in ev["heartbeat_status"].items())
        elif name in ev["unknown"]:
            extra = "  e.g. " + clean(ev["unknown"][name]["example"])
        out.append(cut("  %-24s %6d%s" % (clean(name)[:24], n, extra), TEXT_WIDTH))
    if len(types) > TEXT_ROWS:
        out.append("  ... %d more types, %d events (see --json)"
                   % (len(types) - TEXT_ROWS, sum(n for _, n in types[TEXT_ROWS:])))
    if ev["no_event_field"]:
        out.append("  %-24s %6d  e.g. %s" % ("(no %s field)" % opts["event_field"],
                                              ev["no_event_field"],
                                              clean(ev["no_event_example"][:80])))

    for s in ev["subscribe_status"][:3]:
        fails = {"null": "null (not [])", "empty": "[]", "missing": "missing",
                 "other": "not a list"}.get(s["fails_kind"])
        if fails is None:
            fails = "%d: %s" % (len(s["fails"]), listing(s["fails"]))
        success = "-" if s["success"] is None else "%d: %s" % (len(s["success"]),
                                                               listing(s["success"]))
        out.append("  subscribe-status%s: %s; success %s; fails %s"
                   % ("" if s["at_s"] is None else " at +%s s" % num(s["at_s"]),
                      clean(s["status"] or "-"), success, fails))
    if ev["subscribe_status_count"] > 3:
        out.append("  ... %d more subscribe-status (reconnects?)" % (ev["subscribe_status_count"] - 3))
    if ev["first_price_after_subscribe_s"] is not None:
        out.append("  first price tick %s s after the first subscribe-status"
                   % num(ev["first_price_after_subscribe_s"]))

    out += ["", "Rates"]
    out.append("  frames/s %s, price ticks/s %s; max frames in 100 ms %d, in 1 s %d"
               % (num(rt["frames_per_s"]), num(rt["ticks_per_s"]), rt["max_frames_100ms"],
                  rt["max_frames_1s"]))
    if rt["symbols"]:
        out.append("  %-16s %7s %8s %8s %8s %8s"
                   % ("symbol", "ticks", "ticks/s", "gap med", "gap max", "repeats"))
        rows = list(rt["symbols"].items())
        for name, s in rows[:TEXT_ROWS]:
            out.append("  %-16s %7d %8s %8s %8s %8s"
                       % (clean(name)[:16], s["ticks"], num(s["ticks_per_s"]),
                          num(s["gap_median_s"], " s"), num(s["gap_max_s"], " s"),
                          pct(s["repeat_share"])))
        if len(rows) > TEXT_ROWS:
            out.append("  ... %d more symbols, %d ticks" % (len(rows) - TEXT_ROWS,
                                                           sum(s["ticks"] for _, s in rows[TEXT_ROWS:])))
    if rt["subscribed_without_ticks"]:
        out.append("  subscribed, no ticks: %s" % listing(rt["subscribed_without_ticks"]))

    out += ["", 'Time  ("%s" of price events)' % clean(tm["field"])]
    if not tm["values"]:
        out.append("  no usable timestamps (missing %d, unusable %d%s)" % (
            tm["missing"], tm["unusable"], "" if tm["unusable_example"] is None
            else ", the first %s" % clean(tm["unusable_example"])))
    else:
        digits = ", ".join("%s digits %d" % kv for kv in tm["digits"].items())
        notes = [x for x in (digits,
                             tm["fractional"] and "fractional %d" % tm["fractional"],
                             tm["strings"] and "JSON strings %d" % tm["strings"],
                             tm["missing"] and "missing %d" % tm["missing"],
                             tm["unusable"] and "unusable %d" % tm["unusable"]) if x]
        out.append("  unit           %s (%s)" % (tm["unit"], "; ".join(notes)))
        if tm["granularity"]:
            out.append("  granularity    all %s; multiples of 60 s %s"
                       % (tm["granularity"], pct(tm["minute_multiple_share"])))
        else:
            out.append("  granularity    one value in all %d ticks; multiples of 60 s %s"
                       % (tm["values"], pct(tm["minute_multiple_share"])))
        out.append("  order          %d decreases within a symbol%s; %s equal to the previous tick's"
                   % (tm["decreases"], " (max %s s)" % num(tm["max_decrease_s"]) if tm["decreases"]
                      else "", pct(tm["same_as_previous_share"])))

        lag = tm["lag_s"]
        out.append("  lag            arrival - timestamp: min %s, median %s, p99 %s, max %s s"
                   % (num(lag["min"]), num(lag["median"]), num(lag["p99"]), num(lag["max"])))
        nv, sv = tm["new_value_lag_s"], tm["symbol_new_value_lag_s"]
        if tm["new_values"]:
            out.append("  new value      first tick %s .. %s s after it starts (%d values); "
                       "per symbol %s .. %s s (%d)"
                       % (num(nv["min"]), num(nv["max"]), tm["new_values"], num(sv["min"]),
                          num(sv["max"]), tm["symbol_new_values"]))

    every = fl["all_events"]
    if fl["price_events"] or not every["keys"]:
        out += ["", "Fields  (%d price events)" % fl["price_events"]]
        out += key_rows(fl["fields"], "fields")
    else:  # what the frames hold, to choose --event-field, --price-field, ...
        out += ["", "Fields  (no price events: keys of all %d events)" % every["events"]]
        out += key_rows(every["keys"], "keys")
        if every["not_counted"]:
            out.append("  ... and %d events of rarer key sets" % every["not_counted"])
        out += [cut("  e.g. %s" % clean(e), TEXT_WIDTH) for e in every["examples"]]

    if fl["price_invalid"]:
        out.append("  price not a positive finite number: %d" % fl["price_invalid"])

    if fl["partial_by_symbol"]:
        out.append("  below 100 % per symbol:")
        groups = {}  # symbols that miss the same fields share a row
        for sym, missing in fl["partial_by_symbol"].items():
            groups.setdefault(tuple(missing.items()), []).append(sym)
        rows = list(groups.items())
        for missing, symbols in rows[:TEXT_GROUPS]:
            shown = ", ".join("%s %s" % (clean(k), pct(v).replace(".0 %", " %"))
                              for k, v in missing[:6])
            if len(missing) > 6:
                shown += " +%d more" % (len(missing) - 6)
            out.append(cut("    %s: %s" % (listing(symbols, 3), shown), TEXT_WIDTH))
        if len(rows) > TEXT_GROUPS:
            out.append("    ... %d more symbols (see --json)"
                       % sum(len(symbols) for _, symbols in rows[TEXT_GROUPS:]))

    out += ["", "Hints"]
    out += ["  - " + clean(h) for h in rep["hints"]] or ["  -"]
    return "\n".join(out)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Summarize a feed recording ({t_ms, raw} JSONL from scripts/record-feed.sh; "
                    "raw frames, one per line, are read without arrival times).",
        epilog="A dotted field name reads a nested object: --price-field data.p.")
    parser.add_argument("file", help='recording; "-" reads stdin')
    parser.add_argument("--json", action="store_true", help="print one JSON object instead of text")
    parser.add_argument("--event-field", default="event", help="event type field (event)")
    parser.add_argument("--price-event", default="price", help="event type of price ticks (price)")
    parser.add_argument("--symbol-field", default="symbol", help="symbol field (symbol)")
    parser.add_argument("--price-field", default="price", help="price field (price)")
    parser.add_argument("--ts-field", default="timestamp", help="timestamp field (timestamp)")
    args = parser.parse_args(argv)
    sys.stdout.reconfigure(errors="backslashreplace")

    analyzer = Analyzer(args.event_field, args.price_event, args.symbol_field,
                        args.price_field, args.ts_field)
    try:
        stream = sys.stdin.buffer if args.file == "-" else open(args.file, "rb")
    except OSError as e:
        print("feedstats: %s" % e, file=sys.stderr)
        return 1
    with stream:
        for line in stream:
            analyzer.add_line(line)

    rep = analyzer.report(source=args.file)
    text = (json.dumps(finite(rep), sort_keys=True, indent=2, allow_nan=False) if args.json
            else render(rep))

    try:
        sys.stdout.write(text + "\n")
        sys.stdout.flush()
    except BrokenPipeError:  # e.g. piped into head
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
    return 0


if __name__ == "__main__":
    sys.exit(main())
