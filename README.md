# Alert Engine

Real-time price alerts on a live market feed, in Go. Built for the Twelve Data
backend hackathon (12 Dec 2026): alerts must fire fast, once, and correctly,
and keep doing so under a flood.

Design: [docs/pre-event/SPEC.md](docs/pre-event/SPEC.md). Day plan: [docs/pre-event/PLAN.md](docs/pre-event/PLAN.md).

## Status

Skeleton. Process lifecycle, configuration, PostgreSQL with migrations, the
HTTP server with a test event stream, the UI shell, Docker images and a
one-command deploy work end to end, and so does the mock feed below. The feed
adapter, the rule engine and the other load tools are written on the day.

## Prepared before the event

The organizers confirmed that prepared code is allowed. Everything listed here
was written before the task was released; the `pre-event` tag marks the last
such commit, and history after it is not rewritten.

- Service skeleton without task logic: process lifecycle, configuration,
  logging and diagnostics (`internal/platform`, from my public
  [error-inspector](https://github.com/ArmanKarapetyanG/error-inspector)), the
  PostgreSQL pool and migration runner with an empty first migration, the HTTP
  server with `/api/health` and the test event stream `/api/stream-test`, the
  UI shell.
- Build and delivery: Dockerfile, Compose files, Caddyfile, Taskfile, deploy
  and rollback over SSH, the server bootstrap script, CI. Checked end to end
  on the production server: deploy from a clean clone, rollback, restart with
  open event streams, server reboot.
- Test tooling: `loadgen feed` (mock Twelve Data feed), the feed recorder and
  its analyzer (`scripts/record-feed.sh`, `scripts/feedstats.py`), the event
  stream restart check (`scripts/ssecheck`).
- Documents: the design ([docs/pre-event/SPEC.md](docs/pre-event/SPEC.md)), written from the public
  announcement and a recording of the live feed; the day plan
  ([docs/pre-event/PLAN.md](docs/pre-event/PLAN.md)); a review of both
  ([docs/pre-event/REVIEW.md](docs/pre-event/REVIEW.md)); instructions and prompt templates for
  the AI assistant ([CLAUDE.md](CLAUDE.md), [docs/pre-event/PROMPTS.md](docs/pre-event/PROMPTS.md)).

Written on the day: the feed adapter, the rule engine, rules and their API,
alert storage and delivery, the product UI, the rule seeder and the verifier.
AI tools (Claude Code) were used for the preparation and are used on the day.

## Run locally

Needs Docker and [Task](https://taskfile.dev).

```sh
task up        # PostgreSQL + alertd on http://127.0.0.1:8080
task test      # unit tests with the race detector
task lint      # golangci-lint, the version and config CI uses
task test:integration
task down
```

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
```

A fresh Ubuntu server is prepared in about two minutes with
`ssh root@<ip> 'bash -s' < scripts/server-bootstrap.sh` (Docker, log rotation,
firewall, time sync); the steps after it are in the script's header.

## Layout

```
cmd/alertd           main without logic; the commands are in internal/command
cmd/loadgen          mock Twelve Data feed
app/rule             rules: the rule language (condition), API, validation, SQL
app/alert            alerts: API, SQL
app/stream           the tick path: state machine, event loop, POST /eval/ticks
app/market           Twelve Data: the WebSocket feed, the one REST client (credits, cache)
app/daily            daily rules: backtest on daily candles and fundamentals
internal/command     cobra commands: serve, healthcheck
internal/app         component wiring and start/stop order
internal/platform    config, HTTP engine (gin), events, lifecycle, diagnostics
internal/adapters    PostgreSQL migrator
internal/loadgen     mock feed: price walk, profile, WebSocket framing, server
migrations           embedded SQL, applied at start-up
web                  static UI (no build step)
deployments          Compose files and Caddyfile
scripts              deploy, server bootstrap, feed recording and analysis
```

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
