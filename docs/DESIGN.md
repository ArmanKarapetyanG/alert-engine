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
| `app/market/service` | the only Twelve Data REST client: credits, cache, `429` |
| `app/daily/{controller,service,worker}` | backtest and the daily evaluation |

Dependencies point one way: `condition` ← `rule` ← the other domains. SQL lives in `repository` packages only.

## Events

The engine is event-driven: a domain announces what happened and does not call the domains that react.

| Event | Published by | Consumed by |
| --- | --- | --- |
| `market.Tick` | the WebSocket feed (a channel), `POST /eval/ticks` (a request that waits for its result) | the stream event loop |
| `rule.Created`, `rule.Deleted` | the rules service, after the store changed | the stream event loop (later the daily one) |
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
- An operand reads its value from `Values`: `Price()`, `Indicator(spec)`, `Field(path)`. The stream and the
  daily path each implement `Values`; a new data source is one method there and one operand file.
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

`worker.Loop` is the event loop around it. Its inbox takes tick batches from the feed (up to 2 048 ticks
that are already waiting become one batch), `/eval/ticks` requests, rule events and a flush timer. For each
event it calls the engine, stores the `Commit` in one transaction and only then answers the sender, so
`/eval/ticks` returns `200` after its alerts are readable. If storing fails, the loop reloads the engine
from PostgreSQL instead of keeping memory ahead of the database.

No clock is read for a rule decision: `triggered_at` is the tick time, `detected_at` the wall clock.
A tick without a state change costs no SQL and no log line.

## State and exactly once (PostgreSQL)

- `rules`: the rule and its condition as JSON.
- `rule_states (rule_id, symbol)`: `active` (the condition held at the last step) and `firing` (how many
  times it fired). Written only when it changes.
- `alerts`: unique on `(rule_id, symbol, firing)`. Two ticks may share a timestamp, so the ordinal of the
  firing, not `triggered_at`, identifies it.
- `symbol_states`: the last tick of a symbol (later its open candles and indicator state), the `prev` of the
  next tick.

A batch commits its alerts, rule states and symbol states in one transaction: either the alert exists and
the rule is `active`, or neither. After `kill -9` the engine reloads this state, so a rule that had fired
does not fire again, a crossing still has its previous tick, and a retry cannot insert a firing twice.
Symbol states changed by feed ticks that changed no rule are flushed once a second.

## Daily rules and backtest (`app/daily`)

- A rule is daily when it reads a `1day` indicator or a `field`; other rules run on the stream. Any rule
  can be backtested.
- Backtest replays the same `condition.Holds` and `Fires` over closed daily candles: `price` is the close,
  `prev` is the previous candle, the days before the window set the starting state, alerts are reported
  for the last `days` candles. Today's open candle is dropped.
- The daily evaluation is the same event loop shape: a closed daily candle is the event, the step is
  evaluated with the same `Holds` and `Fires`, and the commit is one transaction like the tick path.

## Twelve Data (`app/market`)

- REST: one client. Every call takes a credit from a per-minute budget (610) before it is sent; when the
  minute is spent, callers wait for the next minute; a `429` empties the budget for the current minute.
  Responses are cached by request (daily data until the next day, fundamentals for a day) with a bounded
  size, and identical concurrent requests share one call.
- WebSocket: one connection. It subscribes to the non-`EVAL:` symbols that have stream rules, reacts to
  the "live symbols changed" event, sends heartbeats, reconnects with backoff and resubscribes.

## HTTP API (`internal/platform/httpx`, controllers)

Shapes are exactly those of TASK.md. Every error is `{"error": "<what to fix>"}`. Ids are opaque strings.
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
| REST cache | fixed number of entries | the least recently used entry is dropped |

## Skeleton conversion

zap → `log/slog`; the `net/http` mux → `gin.New()` with recovery, request log and security headers in an
explicit chain; `-healthcheck` → cobra commands `serve` and `healthcheck`. The SSE helper, the stream test
and the loadgen stubs are deleted: nothing uses them.
