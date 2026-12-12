# Alert Engine

A rule-based alert engine in Go for the Twelve Data backend hackathon (12 Dec 2026). Traders describe
events as rules; the engine watches the market through Twelve Data (WebSocket ticks, daily candles,
indicators, fundamentals, news) and records each firing exactly once as an alert.

- Live: https://89.110.116.33.sslip.io (UI at `/`, API description at `/openapi.json`)
- The task: [docs/TASK.md](docs/TASK.md). The design: [docs/DESIGN.md](docs/DESIGN.md).

## Levels

| Level | State | How it was checked |
| --- | --- | --- |
| 1 Daily rules and backtest | done | public evals against production: `daily` 13/13, `validation` 8/8, `crud` 5/5; backtests of rules on an indicator only the API computes (`adx`) match the alerts worked out from the API's own values |
| 2 Stream | done | public evals `stream` against production: 9/9; the same against the mock feed (a recording of the live feed with `ETH/USD` added) |
| 3 Restart | done | the public restart check against production after `kill -9` (`task prod:kill9`) and after deploys: 3/3; locally `kill -9` under 5 000 ticks a second: no alert lost or repeated |
| 4 Indicators on the stream | done | an independent reference fed through `/eval/ticks`, locally and against production (18 rules, 6 indicators, 3 intervals, crossings, `all`/`any`): every alert matches, also with `kill -9` in the middle (locally) and a deploy in the middle (production); values against real API responses in unit tests |
| 5 Stream at scale | done | 10 000 rules of 300 users on 2 000 symbols at 5 000 ticks a second: 6 000 of 6 000 alerts, tick to stored alert p99 10 ms, 49 MB |
| 6 Fundamentals | done | public evals `fundamentals` against production: 3/3; the same against a replay of real API responses (daily candles, `sma`, `rsi`, AAPL `/earnings`), with the ETF answered both as an API error and as an empty list |
| 7 Credits under load | done | 2 429 daily rules of 300 users on 1 205 symbols against a fake API: 488 calls a minute of 610, no `429`; with the API's limit lowered below the engine's, nothing is sent after a `429` until the next minute; no alert repeated after a restart |
| 8 News and earnings | done | a fresh press release alerts once per item (24 of 24 against a fake API; the parser against a real `/press_releases` response); earnings are `field` paths |
| 9 UI | done | condition builder with templates, rules with backtest, live alerts, feed status |

## Run it

Needs Docker and [Task](https://taskfile.dev).

```sh
task up                  # PostgreSQL + alertd on http://127.0.0.1:8080 (UI at /, API description at /openapi.json)
task test                # unit tests with the race detector
task test:integration    # tests against a local PostgreSQL
task lint                # golangci-lint with the project config; `bin/golangci-lint run --no-config ./...` is clean too
task down
```

Without an image: `docker compose -f deployments/compose.yaml up -d --wait postgres`, then
`go run ./cmd/alertd serve`. Configuration is `config/local.yaml` plus the environment:

| Variable | Meaning |
| --- | --- |
| `TD_API_KEY` or `TD_API_KEY_FILE` | the Twelve Data key (REST and WebSocket); it is sent in a header, never in a URL or a log |
| `TD_WS_URL` | the WebSocket feed; empty turns the feed off (`wss://ws.twelvedata.com/v1/quotes/price` in production) |
| `TD_CREDITS_PER_MINUTE` | the credit limit of the key, 610 by default |

`alertd` has three commands: `serve`, `healthcheck` (the container probe) and
`probe <path> [key=value ...]`, which sends one Twelve Data request through the engine's own client and
prints the answer.

The public evals are the organizers' (`evals/` of https://github.com/twelvedata/hackathon-backend). With
that repository cloned into `.task/`:
`python3 .task/evals/run_evals.py --url http://127.0.0.1:8080 --cases .task/evals/public_cases.json`.

## A rule in one minute

```sh
curl -X POST localhost:8080/users/alice/rules -d '{
  "name": "EUR/USD above 1.085 with low RSI",
  "symbols": ["EUR/USD"],
  "condition": {"all": [
    {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}},
    {"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 40}}
  ]}}'
curl 'localhost:8080/users/alice/alerts?since=2026-12-12T15:00:00Z'

curl -X POST localhost:8080/users/alice/rules -d '{
  "name": "AAPL back above its 20-day average",
  "symbols": ["AAPL"],
  "condition": {"left": {"price": {}}, "op": "crosses_above",
                "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 20}}}}'
curl 'localhost:8080/users/alice/rules/2/backtest?days=90'
```

The first rule runs on the stream, the second on daily candles; the backtest lists the days on which the
second one would have fired.

Operands: `{"value": 1.085}`, `{"price": {}}`, `{"indicator": {"name", "interval", ...parameters}}`,
`{"field": "earnings.earnings.0.surprise_prc"}`, `{"news": {}}`. Operators: `gt`, `gte`, `lt`, `lte`,
`crosses_above`, `crosses_below`. Every error is `{"error": "<what to fix>"}`; a validation error starts
with the JSON path, for example `condition.all[1].op: ...`.

- A rule with a `1day` indicator, a `field` or `news` is a **daily rule**: it is evaluated on the latest
  closed daily candle (and on every fresh news item) and can be backtested. Any Twelve Data indicator works:
  a name its `/technical_indicators` list does not have is a `400`.
- Every other rule is a **stream rule**: it is evaluated on every tick of its symbols. One that reads only
  `price` can also be backtested, on daily closes; one with an indicator on a stream interval cannot (`400`):
  daily candles give that indicator no value. Indicators on the
  stream (`1min` ... `4h`) are computed by the engine on candles it builds from the ticks: `sma`, `ema`,
  `rsi`, `macd`, `bbands`, `roc`, with the API's parameter names and defaults. A period is 1 to 400
  candles, the history a series is warmed up with; a longer one is a `400`.
- An indicator with several lines picks one with `"output"`, at any interval: `macd` | `macd_signal` |
  `macd_hist`, `upper_band` | `middle_band` | `lower_band`. Without it the rule reads the first line
  (`macd`, `upper_band`); an unknown `output` is a `400` that lists the lines.
- A rule runs on ticks or on daily data, not both: an indicator on a stream interval next to a `1day`
  indicator, a `field` or `news` is a `400` that says so (make two rules). `price` next to daily data is
  fine: there it is the close of the daily candle.
- A news rule is `{"left": {"news": {}}, "op": "gt", "right": {"value": 0}}`: it fires once for every fresh
  press release of the symbol (`/press_releases`), and combines with other conditions in `all` / `any`.

## How rules are found for a tick

The engine keeps an index `symbol -> rules of that symbol`. A tick is one map lookup and then only the
rules of its own symbol are evaluated; nothing scans the rule set (`app/stream/service`). The index is
kept current by events: the rules service publishes `rule.Created` and `rule.Deleted`, the engine's event
loop applies them between ticks, and the WebSocket feed follows the set of symbols that have stream rules.

Ticks from the WebSocket and from `POST /eval/ticks` enter the same function, `Engine.Ticks`: the same
candles, indicators, rule checks and alerts. `EVAL:` symbols differ only as the task says: they are never
subscribed or warmed up, and an out-of-order tick rejects the whole request. The endpoint is public, so it
accepts only `EVAL:` symbols: nobody can forge the price of a live symbol.

**Indicators on the stream.** A candle series exists per (symbol, interval) only while a rule needs it. A
candle closes when the first tick of the next interval arrives, and the indicators of the series advance
on that close, incrementally (`app/market/indicator`); a tick between closes costs a comparison. The
formulas are the API's own, checked against real responses in the unit tests to 1e-4 (the task asks for
0.5%), including where a series starts: for example the API's MACD signal line is an EMA that starts from
zero `slow + signal - 2` candles in, not TA-Lib's. A live series is warmed up from `/time_series` (one
credit) when a rule first needs it and after a restart, and its rules wait for that history instead of
reading "no value" as false; an `EVAL:` series has only its ticks. Closed candles are stored in the same
transaction as the alerts they caused, 500 per series.

Measured on a laptop with the mock feed: 10 000 rules of 300 users on 2 000 symbols at 5 000 ticks a
second: every expected alert (6 000 of 6 000), no extra and no repeated one, also after `kill -9` under
load; time from the tick to the stored alert p50 under 1 ms, p99 10 ms; 49 MB of memory.

## How duplicate alerts are prevented

- A rule fires when its condition becomes true and again only after it has been false: the engine keeps
  `active` per rule and symbol.
- One event loop owns all rule state and handles one event at a time. What an event changed (alerts, rule
  states, closed candles, the last tick of a symbol) is stored in **one PostgreSQL transaction** before the
  event is answered: an alert exists exactly when the state that produced it does.
- An alert has a unique key `(rule, symbol, ordinal of the firing)`; inserting it twice is a no-op.
- After `kill -9` the engine loads the stored state: a rule that had fired stays fired, a crossing still
  has its previous tick, `EVAL:` symbols continue with their candles and indicators. If a commit fails, the
  loop reloads the engine from the database instead of keeping memory ahead of it.
- `POST /eval/ticks` answers `200` only after that transaction; on `400` nothing of the request is applied.

## How credits are spent

Every Twelve Data REST call goes through one client (`app/market/service`):

- **Budget.** One credit per call, taken before the call is sent, from a sliding minute: never more than
  the limit (610) in any 60 seconds. When it is spent, callers wait. After a `429` nothing is sent until
  the next calendar minute. Background evaluation leaves a fifth of the budget to interactive requests
  (backtests).
- **Cache.** A response is fetched once and shared by every rule and user that needs it: daily candles and
  `1day` indicators until the next midnight of the exchange (a new closed candle cannot appear earlier),
  fundamentals for 12 hours, news for 5 minutes, "no such symbol" for an hour. Identical requests in
  flight share one call; a backtest shares a background request that is on the wire, but does not queue
  behind one that still waits for a credit. The cache is bounded (20 000 entries, least recently used
  out) and compact: a series is flat arrays of times and values, fundamentals stay raw JSON.
- **What costs what.** A daily rule costs one `/time_series` call per symbol a day, plus one call per
  distinct `1day` indicator and per fundamentals endpoint it reads; a thousand rules on the same symbol
  cost the same as one. A stream rule with an indicator costs one `/time_series` call per (symbol,
  interval) when the series is first needed and after a restart (the warm-up); after that the engine
  builds the candles from ticks itself. Price-only stream rules cost nothing.

## Mock feed

`loadgen feed` is a WebSocket server that speaks the Twelve Data price stream
(`subscribe`, `unsubscribe`, `reset`, `heartbeat` in; `subscribe-status`,
`heartbeat`, `price` out, with the field shapes of a recording of the live
feed). It is the feed for local development, which must never use the live
key, and the flood source for load tests.

```sh
task feed                              # ws://127.0.0.1:9900, SIM/0001..SIM/1000, 5000 ticks/s
task feed -- --rate 200000 --firehose  # flood: every connection gets every symbol
task feed -- --profile "30s@1x,10s@50x,20s@1x,5s@200x" --dup 0.01 --late 0.005 \
             --drop-conn 45s --stall 5s --seed 42 --summary feed-summary.json
task feed -- --replay .recordings/td-fri-1800s.jsonl --speed 20
curl -s http://127.0.0.1:9900/status   # live counters
```

Prices are a random walk per symbol that is a pure function of
`(seed, symbol, tick index)`, and every price of a symbol is unique, so an
alert maps to exactly one tick. The summary's `sent` says how many ticks each
symbol sent, which is all a verifier needs to rebuild them
(`internal/loadgen/series`). Duplicate and late frames, connection drops and
silences are opt-in; they never advance the walk. A drop delivers what was
queued for the connection, then cuts it without a close frame, so `sent` is
exactly what a reading client received. During a stall commands still take
effect; their answers arrive, in order, when it ends.

One goroutine paces the ticks and queues each connection's batch; a writer
per connection sends it with one system call, so the feed outruns the
engine: it sustains about 8 million messages a second to one client over
loopback on the development laptop (300 000 is the requirement). A client
that reads too slowly does not hold up the others: it misses ticks while its
queue (256 KiB) is full, counted as `skipped` (as `behind` when no other
client subscribes to the symbol, whose share of the rate is not handed to
other symbols), and is dropped when a write cannot finish within 10 s.

Client messages are limited to 64 KiB; the live feed takes up to 1 MB, and a
subscribe naming 10 000 symbols is about 100 KB, so such a run needs
`--max-message 1048576` (the feed says so at start). `--record`'s `send_ns`
is when a tick was queued for the writers. `loadgen feed -h` lists every
flag.

## Deploy

One VPS with Docker Compose and Caddy (automatic TLS). The image is built for
linux/amd64 on the laptop and shipped over SSH; there is no registry.

```sh
task prod:init SITE=<domain or ip.sslip.io>   # once
task deploy                                   # build, ship, restart, wait for the new version
task rollback TAG=<tag>                       # previous image, already on the server
task prod:logs | prod:ps | prod:restart | prod:psql | prod:stats
task prod:kill9                               # kill -9 the engine, then start it: the restart check
```

A fresh Ubuntu server is prepared in about two minutes with
`ssh root@<ip> 'bash -s' < scripts/server-bootstrap.sh` (Docker, log rotation,
firewall, time sync); the steps after it are in the script's header.

## Layout

```
cmd/alertd           main without logic; the commands are in internal/command
cmd/loadgen          mock Twelve Data WebSocket feed
app/rule             rules: the rule language (condition), API, validation, SQL
app/alert            alerts: API, SQL
app/stream           the rule engine: state machine (service), event loop (worker), SQL, POST /eval/ticks
app/market           Twelve Data: WebSocket feed (worker), the one REST client (service), indicators
app/daily            daily rules: backtest (service), the daily and news evaluation loop (worker)
internal/command     cobra commands: serve, healthcheck, probe
internal/app         component wiring and start/stop order
internal/platform    config, HTTP engine (gin), events, lifecycle, diagnostics
internal/adapters    PostgreSQL migrator
internal/loadgen     mock feed: price walk, profile, WebSocket framing, server
migrations           embedded SQL, applied at start-up
web                  static UI (no build step)
deployments          Compose files and Caddyfile
scripts              deploy, server bootstrap, feed recording and analysis
```

Extending: a new operand is one file in `app/rule/condition` and one line in its registry (see `news.go`);
a new operator is one line in `operator.go`; a new stream indicator is one file in `app/market/indicator`
and one line in its registry; a new API indicator for daily rules is one name in `api.go` there; a new
fundamentals endpoint needs no code (`field` takes any endpoint).

## Prepared before the event

The organizers confirmed that prepared code is allowed. The `pre-event` tag marks the last commit made
before the task was released: a service skeleton without task logic (process lifecycle, configuration,
diagnostics, the PostgreSQL pool and migration runner), build and delivery (Dockerfile, Compose, Caddy,
deploy and rollback), the mock feed `loadgen feed` with the feed recorder, and the pre-event design in
[docs/pre-event/](docs/pre-event/), which the published task replaced. Everything under `app/`, the HTTP
API, the UI and today's design were written on the day, with Claude Code.

## Decision log

One line per decision on the day, written when it is made: time (laptop, GMT+3),
decision, reason. The design itself is [docs/DESIGN.md](docs/DESIGN.md).

- 12:40 Order of levels: foundation, 2, 3, 1, 6, 5, 4, 7, 9, 8: the public evals cover 1, 2, 3 and 6.
- 12:42 Event-driven architecture: domains talk through in-process events, each engine is an event loop that owns its state. The human's decision.
- 12:44 An alert is identified by (rule, symbol, ordinal of the firing), not by `triggered_at`: WebSocket ticks share a timestamp and a rule can fire twice within it.
- 12:44 A crossing compares with the previous tick of the symbol, not of the rule: a rule created between two ticks still sees the crossing.
- 12:44 A rule is daily when it reads a `1day` indicator or a `field`; every other rule runs on the stream. Any rule can be backtested.
- 12:44 Unknown top-level keys of a rule are ignored, unknown keys inside a condition are a `400`: a typo in a condition must not pass silently.
- 12:46 The SSE helper, the stream test and the loadgen stubs are deleted: nothing uses them.
- 12:58 `rules.condition` is `json`, not `jsonb`: `GET /rules` returns a condition as it was written.
- 13:10 The credit budget is a sliding minute (never more than the limit in any 60 s), not a calendar-minute counter: it holds wherever Twelve Data starts its minutes. After a `429` nothing is sent until the next calendar minute.
- 13:12 An indicator with several outputs (`macd`, `bbands`) is one number through `"output"` in the operand; without it the value under the indicator's own name is used, else the first one the API returns (`upper_band`).
- 13:15 `GET /api/feed` reports the WebSocket feed (connected, subscribed, rejected symbols): a rejected symbol explains a stream rule that never fires.
- 13:18 A daily candle is closed when its date is before today in the exchange's time zone (UTC for forex and crypto): the API returns today's open candle too.
- 13:35 Stream indicators follow the API's own arithmetic, probed on a series from its first candle, not TA-Lib's: MACD's first value comes `slow + signal - 2` candles in, its signal line is an EMA that starts from zero there, the histogram is 0 on that candle.
- 13:45 After a restart a live rule with an indicator is not evaluated until the history of its series arrives (or fails for good): otherwise "no value yet" would read as false and the rule would fire a second time.
- 13:50 A rule that mixes a stream interval with `1day` data is accepted and is a daily rule: rejecting it could turn away rules the checks consider valid.
- 13:55 The first read of a symbol's news is the baseline, also when it is empty: only items that appear later alert.
- 14:00 Daily rules are rescanned every minute and news is cached for 5 minutes: a rescan is free while the cache is fresh, and a fresh item alerts within about 6 minutes.
- 14:05 Cached series are flat arrays and fundamentals stay raw JSON: 93 MB instead of 254 MB for 2 400 cached responses.
- 14:20 The task changed (Slack 12:57, task repository 12:59 and 14:12). `/eval/ticks` is public: the bearer check and `EVAL_TOKEN` are removed, and the endpoint takes only `EVAL:` symbols, so nobody can forge the price of a live symbol. `output` picks a line of `macd` and `bbands` at any interval; an unknown one is a `400`, also for a `1day` indicator; the lines of an indicator the engine does not compute are left to the API.
- 14:40 The organizers answered in Slack (14:28). For a WebSocket tick `triggered_at` is the moment the event arrived, because the feed's timestamp is only the minute of the price, and latency is measured from it; the timestamp still finds the candle, and an eval tick is triggered at its own timestamp. A rule that mixes stream indicators with daily data is now a `400` with a reason (the 13:50 decision is reversed): the organizers left it to us and count a silently wrong result against us, and such a rule could never fire. An event stamped with an older minute than the symbol's latest is ignored: the organizers call it a correction of a closed candle, and the engine does not rewrite closed candles.
- 15:05 A review of the engine before the feature stop found no failing check and three reliability gaps, all closed. A `DELETE` whose client hung up could leave the engines watching the rule: the deletion is now announced with a context the client cannot cancel. The warm-up of live series spent interactive credits: it uses the background share, as the design says. A deleted rule left its stored state behind (the last tick of a live symbol, candles, the news mark), and a restart could hand it to a later rule on the same symbol: that state is now deleted in the commit of the deletion and at start-up.
- 15:15 The public evals create a rule and backtest it at once, so the backtest asks for what the daily worker has just started to fetch. It shares that request when it is on the wire, but no longer waits with it when it is held back for the reserve: it sends its own, for one credit more.
- 15:35 `detected_at` keeps the clock's full precision. It was cut to the millisecond while a WebSocket tick's arrival time was not, so on production an alert could show `detected_at` up to 1 ms before `triggered_at`.
- 15:45 A `1day` indicator must be a name of the API's `/technical_indicators` list (112 names, taken from a real response): a typo used to be accepted and the rule then never fired. A request body of another JSON type is described without the decoder's Go type names.
- 15:58 The period of a stream indicator is at most 400 candles, the history a series is warmed up with. It had no upper bound and its window was allocated at once: one rule on the public API could ask for gigabytes.
- 16:30 Levels 2, 3 and 6 were also checked without the organizers' key: the public `stream` cases and the restart check on the mock feed, the public `fundamentals` cases on a replay of real responses with the two `/earnings` answers the installed key's plan refuses made up. All pass, so the two failures on production are the key's plan, not the engine.
- 17:05 Production was started from an empty database (a new volume, every migration applied from zero) and the organizers' key was installed. With it the public evals pass in full: `validation` 8/8, `crud` 5/5, `daily` 13/13, `fundamentals` 3/3, `stream` 9/9, and the restart check after `kill -9` 3/3. The failures recorded earlier (S04, F01, F03) were the plan of the key used until then.
- 17:15 Documentation corrected against the code: a rule with an indicator on a stream interval is not backtested (`400` with the reason), so "any rule can be backtested" was wrong in the README example, DESIGN.md and the OpenAPI description. `ADMIN_TOKEN`, a leftover of the pre-event plan that nothing reads, is no longer generated by the server setup script.
- 17:40 The UI was cleaned with the rules of the unslop-ui skill (https://github.com/felipebasurto/unslop-ui): the decorative logo, the glow on the status dot and the explanatory paragraph of the empty alerts panel are gone, the feed status keeps the two facts a trader acts on, and paddings sit on one 4/8/12/16 scale. Behaviour, palette and layout are unchanged; checked in headless Chrome at 1280, 768 and 320 px.
