# Design

Written on 12.12.2026 after the task was published. The task is docs/TASK.md; this file says how the engine
is built. Later decisions are one line each in README `## Decision log`.

## Packages

| Package | Responsibility |
| --- | --- |
| `cmd/alertd` | `main` without logic: it calls `command.Execute()` |
| `internal/command` | cobra commands `serve` and `healthcheck` |
| `internal/app` | builds the components in start order |
| `internal/platform/httpx` | `gin.New()`, the explicit middleware chain, the error shape, the time format |
| `internal/platform/event` | `Topic[T]`: in-process publish/subscribe between domains |
| `internal/platform/{conf,diag,lifecycle,pgpool}`, `internal/adapters/postgres` | kept from the skeleton |
| `app/rule` | the `Rule` model and its events `Created`, `Deleted` |
| `app/rule/condition` | the rule language: tree, operands, operators, firing. No I/O |
| `app/rule/{controller,service,repository}` | rules API, validation, SQL |
| `app/alert/{controller,service,repository}` | alerts API, SQL |
| `app/stream/{controller,service,repository,worker}` | `POST /eval/ticks`, the tick path (a state machine), its SQL, the event loop |
| `app/market` | `Tick` and `Candle` |
| `app/market/worker` | the Twelve Data WebSocket feed |
| `app/market/controller` | `GET /api/feed`: what the feed reports about itself |
| `app/market/indicator` | indicators on the stream: incremental formulas, their registry, the API's indicator names |
| `app/market/service` | the only Twelve Data REST client: credits, cache, `429` |
| `app/daily/{controller,service,worker}` | backtest and the daily evaluation |

Dependencies point one way: `condition` ← `rule` ← the other domains. SQL lives in `repository` packages only.

## Events

The engine is event-driven: a domain announces what happened and does not call the domains that react.

| Event | Published by | Consumed by |
| --- | --- | --- |
| `market.Tick` | the WebSocket feed (a channel), `POST /eval/ticks` (a request that waits for its result) | the stream event loop |
| `rule.Created`, `rule.Deleted` | the rules service, after the store changed | the stream event loop, the daily worker |
| live symbols changed | the stream event loop | the feed: subscribe, unsubscribe |
| closed daily candle, fresh fundamentals, news item (levels 7 and 8) | the market workers | the daily event loop |
| alert fired | an event loop, inside the commit: the `alerts` table is the durable log of these events | `GET /alerts`; the live UI stream reads on from the last id it saw |

`event.Topic[T]` delivers an event to its subscribers and returns when all have handled it, so `201` is
answered only after the rule is watched. Each event loop is one goroutine that owns its state and reacts to
one event at a time from its inbox: no locks, a total order of events, and one transaction per event.

## Rule language (`app/rule/condition`)

- `Parse(json)` builds a tree of `all`, `any` and comparisons and rejects everything else with the JSON path
  and the fix: `condition.all[1].left: unknown operand "vibes": use one of field, indicator, price, value`.
- Operands and operators are two registries (name → constructor, name → function). A new operand or
  operator is one file and one line in its registry; the tree, the engines and the API do not change.
- An operand reads its value from `Values`: `Price()`, `Indicator(spec)`, `Field(path)`, `News()`. The
  stream and the daily path each implement `Values`; a new data source is one method there and one operand
  file (`news.go` is the example: the number of fresh news items of the step).
- An indicator operand is a name, an interval and the API's parameters; `output` picks the line of an
  indicator with several (`macd`, `bbands`), the first line without it, and an unknown one is a `400`.
- A value that does not exist (no tick yet, an indicator still warming up, a `field` path that is absent)
  makes every comparison with it false.
- `Holds(prev, cur)` evaluates one step. `prev` is the previous step of the same symbol (the previous tick,
  the previous candle): `crosses_above` is `prev.left <= prev.right && cur.left > cur.right`, `crosses_below`
  the mirror, and without a previous step a crossing is false.
- Firing: `Fires(active, holds) = holds && !active`. A rule fires when its condition becomes true and again
  only after it has been false.
- `Needs()` lists the price, indicators and fields a condition reads, so that the engines provision data;
  `Observe(cur)` returns the operand values for the alert.

## Tick path (`app/stream`)

`service.Engine` is a state machine without I/O, clock or goroutines: the index `symbol → rules of that
symbol`, the last tick of each symbol, and `active` and `firing` of each rule on each symbol. One method,
`Engine.Ticks(ticks, strict, now)`, takes every tick, from the feed and from `POST /eval/ticks` alike, and
returns the `Commit` it caused: new alerts and changed rule states. The differences are the ones the task
states: `EVAL:` symbols are never subscribed and never warmed up, and an out-of-order tick fails the whole
request (`strict`), while a late tick from the feed is dropped.

1. `strict`: every tick is checked against the last tick of its symbol first; an error changes nothing.
2. Each tick finds its symbol in the index (a map lookup, never a scan), builds `prev` (the symbol before
   the tick) and `cur`, and evaluates only the rules of that symbol. Candles and indicators (level 4)
   update here, before the rules.

**Candles and indicators (level 4).** A series exists per (symbol, interval) only while a rule needs it
(`service/series.go`). A tick falls into the candle `time.Truncate(interval)`; the first tick of a later
interval closes the candle with its last price, and the close advances the indicators of the series
(`app/market/indicator`: `sma`, `ema`, `rsi`, `macd`, `bbands`, `roc`, incremental, the API's formulas and
defaults). A rule reads the indicator after the closes of this tick as `cur` and the value before them as
`prev`, so a crossing is seen on the tick that closes the candle. Closed candles are part of the `Commit`.
A live series starts `warming`: the loop fetches its history from `/time_series` (at most 8 fetches in
flight, 5 attempts 30 s apart), `Engine.Warm` replays it, and until then the rules that read the series
are not evaluated, so a restart cannot turn "no value yet" into "false" and fire again. `EVAL:` series are
never warmed: their history is their ticks, restored from the stored candles after a restart.

`worker.Loop` is the event loop around it. Its inbox takes tick batches from the feed (up to 2 048 ticks
that are already waiting become one batch), `/eval/ticks` requests, rule events and a flush timer. For each
event it calls the engine, stores the `Commit` in one transaction and only then answers the sender, so
`/eval/ticks` returns `200` after its alerts are readable. If storing fails, the loop reloads the engine
from PostgreSQL instead of keeping memory ahead of the database.

No clock is read for a rule decision: `triggered_at` is the moment of the tick, `detected_at` the wall
clock. The moment of an eval tick is its timestamp. The feed stamps a price only with the minute it belongs
to, so the feed reader records when the event arrived (`Tick.Arrived`): that is its `triggered_at`, while
the feed's timestamp keeps finding its candle.
A tick without a state change costs no SQL and no log line.

## State and exactly once (PostgreSQL)

- `rules`: the rule and its condition as JSON.
- `rule_states (rule_id, symbol)`: `active` (the condition held at the last step) and `firing` (how many
  times it fired). Written only when it changes.
- `alerts`: unique on `(rule_id, symbol, firing)`. Two ticks may share a timestamp, so the ordinal of the
  firing, not `triggered_at`, identifies it.
- `symbol_states`: the last tick of a symbol, the `prev` of the next tick; after a restart it reopens the
  current candle of the symbol's series.
- `candles (symbol, interval, time)`: the closes of closed candles, the latest 500 per series; the
  indicators are rebuilt from them after a restart. Pruned every 10 minutes.
- `news_states (symbol)`: the newest news item already seen, so an item alerts once, also across restarts.

A batch commits its alerts, rule states, symbol states, candles and news marks in one transaction: either the alert exists and
the rule is `active`, or neither. After `kill -9` the engine reloads this state, so a rule that had fired
does not fire again, a crossing still has its previous tick, and a retry cannot insert a firing twice.
Symbol states changed by feed ticks that changed no rule are flushed once a second.

Stored state lives as long as a rule reads it. When a rule is deleted, `Engine.RemoveRule` returns what
only that rule kept alive (`stream.Forgotten`): the candles of a series without a reader, the news mark
of a symbol without a news rule, the last tick of a live symbol without a stream rule (the feed stops
sending it, so that price is no longer "the previous tick"). The loop deletes those rows in the commit of
the deletion, and `Engine.Restore` names the rows it did not apply, so a deletion whose event was lost in
a crash is cleaned at the next start. A later rule on the same symbol therefore starts as on a new one,
with or without a restart in between. An `EVAL:` symbol keeps its last tick: its ticks arrive whether or
not a rule watches it, and the order check needs it.

## Daily rules and backtest (`app/daily`)

- A rule is daily when it reads a `1day` indicator, a `field` or `news`; other rules run on the stream. A
  rule can be backtested unless it reads an indicator on a stream interval (`400`). A rule that reads both
  a stream indicator and daily data is refused with a `400`:
  on a daily candle its stream indicator would have no value and the rule would silently never fire.
- Backtest replays the same `condition.Holds` and `Fires` over closed daily candles: `price` is the close,
  `prev` is the previous candle, the days before the window set the starting state, alerts are reported
  for the last `days` candles. Today's open candle is dropped.
- Live evaluation (`worker`): rule events and a rescan every minute mark symbols as due; 8 evaluators fetch
  the candles, indicators, fields and news of a due symbol through the market client and hand one
  `stream.DailyStep` to the stream loop (`Loop.SubmitDaily`). The stream loop stays the single owner of
  rule state, so the step is evaluated with the same `Holds` and `Fires` and committed in the same kind
  of transaction as a tick. `triggered_at` is the candle's date (the publication time for news). A rescan
  costs credits only where a cached response has expired.
- News (level 8): `/press_releases` of the symbol. The first read is the baseline, also when it is empty;
  every item that appears later is one step with `news = 1`, so a rule fires once per item, and the mark of
  the newest item seen is committed with the alerts. Earnings are `field` paths (`earnings.earnings.0...`).

## Twelve Data (`app/market`)

- REST: one client. Every call takes a credit before it is sent from a sliding minute: never more than
  the limit (610) in any 60 s, wherever the API starts its minutes; when it is spent, callers wait; after
  a `429` nothing is sent until the next calendar minute. The background view of the client
  (`Client.Background()`, used by the daily worker and the warm-ups) leaves a fifth of the budget to
  interactive requests (backtests). Responses are cached by request (daily data until the exchange's next
  midnight, fundamentals 12 h, news 5 min, "no such symbol" 1 h) in a bounded, compact cache, and
  identical concurrent requests share one call. The exception keeps the reserve meaningful: an
  interactive request does not join a background one that is still waiting for a credit (a backtest
  right after its rule was created would otherwise wait for the background share); it sends its own.
- WebSocket: one connection. It subscribes to the non-`EVAL:` symbols that have stream rules, reacts to
  the "live symbols changed" event, sends heartbeats, reconnects with backoff and resubscribes.

## HTTP API (`internal/platform/httpx`, controllers)

Shapes are exactly those of TASK.md. Every error is `{"error": "<what to fix>"}`. Ids are opaque strings.
`POST /eval/ticks` is public, as the task says, and therefore takes only `EVAL:` symbols.
Times are RFC 3339 in UTC with millisecond (or microsecond) fractions. `GET /openapi.json` describes the
endpoints and the rule schema.

## Bounds

| What | Bound | At the bound |
| --- | --- | --- |
| request body | 1 MiB (rules), 16 MiB (`/eval/ticks`) | `400` |
| ticks in one `/eval/ticks` request | 100 000 | `400` |
| condition | depth 32, 256 nodes | `400` |
| symbols in a rule | 500 | `400` |
| rules of a user | 10 000 | `400` |
| alerts in one response | 100 000 | the oldest are returned; `limit` lowers it |
| ticks queued from the feed | 16 384 | the feed reader blocks |
| ticks in one feed batch | 2 048 | the rest waits for the next batch |
| requests waiting in the event loop inbox | 1 024 | the sender waits |
| symbols with state | 100 000 | `400` for a tick of a new symbol |
| candles kept per series | 500, in memory and stored | the oldest is dropped |
| period of a stream indicator | 400 candles, the history a series is warmed up with | `400` |
| history fetches in flight | 8, 5 attempts each | the rest wait in a queue; after the last attempt the series warms up from ticks |
| daily evaluations in flight | 8 | the other due symbols wait |
| news items read per symbol | 10 | older items are not fetched |
| REST cache | 20 000 entries | the least recently used entry is dropped |

## Skeleton conversion

zap → `log/slog`; the `net/http` mux → `gin.New()` with recovery, request log and security headers in an
explicit chain; `-healthcheck` → cobra commands `serve` and `healthcheck`. The SSE helper, the stream test
and the loadgen stubs are deleted: nothing uses them.
