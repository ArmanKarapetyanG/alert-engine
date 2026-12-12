# alert-engine

Real-time price-alert backend in Go 1.27 (module github.com/ArmanKarapetyanG/alert-engine), built solo in 7 hours at the Twelve Data hackathon, Sat 12 Dec 2026.
One process `alertd`: feed adapter → sharded in-memory engine → alert writer (PostgreSQL) → SSE hub → static UI. `loadgen` is the mock feed, rule seeder and verifier.
Judged on alerts that fire fast, once and correctly while the feed floods. Only what runs in production is shown.

## Sources of truth

- The task text beats the SPEC (PLAN §2.1 rule 1). Block A saves it to docs/TASK.md verbatim except secrets (keys, tokens, URLs with keys become `<REDACTED>`; the repository will be public): read it first.
- docs/SPEC.md (Russian) is the design; "§7.3" means a SPEC section. docs/PLAN.md is the schedule: blocks A–F in PLAN §2.2 supersede the M0–M7 timings, M0–M7 stay as work lists. PLAN writes its own sections as "п. 2.3".
- Any deviation from SPEC (task text, feed recording, measurement) goes first into the discrepancy table PLAN §2.3, then into the SPEC section, then into code. If your step rests on a refuted row, stop and say so.
- Prompts for the day: docs/PROMPTS.md. Pitfalls: PLAN §2.4 — read it before touching the feed adapter, SSE, writer SQL or bulk inserts. docs/REVIEW.md is history.
- PLAN times are Limassol; the laptop clock shows Moscow = Limassol + 1 h. Organizers' times (task text, chat, SPEC §1.1) are Dubai = Limassol + 2 h = laptop + 1 h (12:12 Dubai = 10:12 Limassol = 11:12 laptop): convert every time taken from them to Limassol before writing it into PLAN §2.3 or the README. Feature stop 16:12 (laptop 17:12), last deploy 16:42 (17:42), freeze 17:12 (18:12). A cutoff is a decision, not a failure (PLAN §2.1 rule 4).
- When the task text, SPEC and code disagree, or an API is unclear: stop and ask one question with options.

## Layout (SPEC §4.2)

- Exists: cmd/alertd; cmd/loadgen (only `feed`; `rules`, `verify`, `run` exit 3); internal/{app,config,api/rest,buildinfo}; internal/adapters/postgres (migrator only); internal/loadgen/{mockfeed,profile,series,ws}; internal/platform/{conf,diag,lifecycle,logx,pgpool}; web/ (UI shell); migrations/001_init.sql (`SELECT 1`, already applied in production). internal/api/rest already has the /api/health checks (health.go), openStream/eventStream with a deadline per write and resumePoint (sse.go), CloseStreams on shutdown and the MaxStreams → 503 limit as the limitStreams wrapper (server.go): reuse them. Register a stream route as `s.limitStreams(s.handler)`; the handler itself never counts s.streams.
- Written on the day: internal/{domain,feed,engine,alert,hub,stats}, internal/adapters/{twelvedata,synth,memstore}, test/testdata. internal/adapters/replay (§5.5) only if T7 is taken up; manual replays go through `loadgen feed --replay`.
- Dependencies point inward: engine knows only domain; adapters know domain and feed; app wires everything.
- build/Dockerfile bakes config/local.yaml into the image; production differs only by environment (deployments/compose.prod.yaml and the server's .env.prod).

## Commands

`go` is a shell function here that forces another proxy: always run `command go …`. Task targets call the real binary.

- Build: `task build` (bin/alertd, bin/loadgen) or `command go build ./...`.
- Unit tests: `task test` = `command go test -race -count=1 ./...`; inner loop: `command go test -race -count=1 ./internal/<pkg>/...`; one test: `command go test -race -count=1 -run TestName ./internal/engine/`. The pre-event tests were deleted on 12.12 on purpose: tests are written anew on the day; never restore the old ones from git history.
- Integration: `task test:integration` starts local PostgreSQL in Docker (127.0.0.1:55435) and runs tests whose names contain `Integration`. Name database tests `Test…Integration` and skip them with `t.Skip` when TEST_POSTGRES_URL is unset (CI sets it).
- Vet: `task vet`. Format: `gofmt -l .` prints nothing. Lint: `task lint` runs golangci-lint with .golangci.yml at the version CI pins; the first run builds it into bin/.
- Local stack: `task up` (PostgreSQL + alertd image from the working tree; http://127.0.0.1:8080, diag http://127.0.0.1:9203/ready, /metrics, /debug/pprof/), `task logs` (follows), `task down`, `task clean` (deletes local data). This alertd runs in Docker, where 127.0.0.1 is the container itself: it reaches the mock feed only at ws://host.docker.internal:9900 (B6). Test feeds with the dev loop below.
- Dev loop without an image: `docker compose -f deployments/compose.yaml up -d --wait postgres`, then `command go run ./cmd/alertd` (config/local.yaml: PostgreSQL 127.0.0.1:55435, HTTP :8080, diag :9203).
- Mock feed in the Twelve Data protocol on :9900: `task feed -- <flags>`. Flags: `command go run ./cmd/loadgen feed -h`. Counters: `curl -s http://127.0.0.1:9900/status`. It answers only names in its universe: `SIM/0001…` by default, which the ordinary rules API rejects (SPEC §14.2); `T/0001…` with `--prefix T/`; the recorded names with `--replay test/testdata/<file>.jsonl` (it loops). `--firehose` sends every symbol without a subscription.
- Feed recording: `task feed:record SYMBOLS=<list> SECONDS=<n>` → .recordings/*.jsonl (gitignored). Another feed: env TD_WS_URL, SUBSCRIBE, HEARTBEAT, KEY_HEADER, TD_KEY_FILE (empty or `none`: no key; unset: ~/.td_key, sent only to a twelvedata.com host); exact meanings in the header of scripts/record-feed.sh. It uses a live key: only the human runs it, and never while production is connected with the same key (a second connection kicks production off, §5.4).
- Feed report: `python3 -I scripts/feedstats.py FILE.jsonl` (`--json`; field options in `-h`, a dotted name reads a nested field: `--price-field data.p`; a raw `websocat | tee` dump is read too, without rates, gaps and lags).
- Production, only when the human asks: `task deploy`, `task rollback TAG=<tag>`, `task prod:tags`, `task prod:ps`, `task prod:logs` (follows), `task prod:restart`, `task prod:stats`, `task prod:flood RATE=<n> DURATION=<n>s`, `task prod:psql` (interactive). `command go run ./scripts/ssecheck <site>` restarts production alertd.
- `task feed`, `command go run ./cmd/alertd`, `task logs` and `task prod:logs` never exit: run them in the background, read the output after 10–15 s, stop them at the end of the step. Before a new start check that nothing listens: `lsof -nP -iTCP -sTCP:LISTEN | grep -E ':(8080|9203|9900)'`.

## Environment

- Module downloads only for an approved dependency: `GOPROXY=https://proxy.golang.org,direct command go get <module>@<version>`.
- HTTP_PROXY and HTTPS_PROXY are set for this shell; localhost and 127.0.0.1 bypass them (NO_PROXY).
- Port checks from this laptop are meaningless: a VPN TUN accepts every TCP connection. Check listeners on the server (`ssh alert-engine ss -ltnp`, only when asked).
- python3 is 3.9 with LibreSSL: standard library only, 3.9 syntax (no `match`, no `X | Y` annotations), run as `python3 -I`.
- Production: SSH alias `alert-engine`, stack in /opt/alert-engine, https://89.110.116.33.sslip.io. Diagnostics port 9203 listens on the server's 127.0.0.1 only: tunnel with `ssh -fN -L 19203:127.0.0.1:9203 alert-engine` (19203 because a local alertd uses 9203).

## Hard rules (PLAN §1.6, adapted to the current SPEC)

1. Go 1.27, standard library first. Allowed modules are the direct ones in go.mod: gorilla/websocket, jackc/pgx/v5, prometheus/client_golang, go.uber.org/zap, gopkg.in/yaml.v3, caarlos0/env/v11. stretchr/testify is on PLAN's list but not in go.mod and no test uses it: write tests with `testing`. Anything else: ask first. Never run `go get` or `go mod tidy` unasked; go.mod is shared by every session.
2. Tick path (adapter read loop, inbox, shard, signals, index, step): no logs at any level, no I/O besides the socket read, no new goroutines, no shared locks except the short inbox mutex and the Symbols RWMutex (§4.1, §5.3), no Prometheus call per tick: atomic counters read by the 1 s sampler (§13.1). The engine (inbox, shard, signals, index, step) does not allocate per tick in steady state (T13). Read loop: `NextReader` into a reused buffer, never `ReadMessage` (§5.4); the P0 decoder is encoding/json into a small struct and its allocation per frame is accepted: a zero-alloc decoder is P1, only after a profile shows the reader. No log per bar or alert at info; repeated warnings at most once a second per cause (§13.3).
3. Rule time comes from the tick, never from `time.Now()` (§5.2 "Решение 11.12"). The reader reads the clock once per frame: `Tick.Recv` = wall clock, Unix ms (not monotonic: it is stored as alerts.recv_at, so cooldown survives a restart, §8.6), `Tick.Mono` = monotonic ns since the process-wide start (§5.4). A source with `timeSource: event` (FEEDS, §19.1; A2 decides) puts `Tick.TS` into Recv instead; synth takes Recv from its own or a fake clock (§5.5); `loadgen feed --replay` goes through the reader, which stamps Recv (only an in-process replay adapter would take t_ms). `Tick.TS` (Unix ms = TD seconds × 1000, minute-rounded on the live feed) serves only late-tick filtering and display: lateness is `lastTS − TS` against the symbol watermark, never `Recv − TS` (§5.2, §8.4). Cooldown and windows use `Bar.LastRecv`; a negative `LastRecv − lastFireRecv` means the cooldown has expired (§7.3). Latency uses `Bar.FirstMono`; the only other clock reads are one monotonic read per bar in the shard (detect_us) and one in the writer (persist_us), and neither reaches step() or a rule decision. Tests set Recv explicitly.
4. Every channel, slice, map and buffer has a named bound (§4.4 table); an unbounded structure is a bug. Hitting the bound triggers a defined action: conflate, wait, close the connection, reconnect (feed frame over 1 MiB), drop and count (a new symbol beyond 1 M), 413/422/503. `hub.Publish` never blocks: a full 256-event buffer closes that connection (§9.3).
5. All rule semantics live in `step()`: one pure function in one file (§7.3). To change semantics, change the §7.3 table first, then code, then the test.
6. Tests are table-driven, one row per SPEC table row; random tests print their seed. Before any commit `command go build ./...` passes and `command go test -race` passes for every package the step touched (PLAN §1.6 item 5; for internal/engine also PLAN §2.1 rule 5); a failure in another session's package is named in the report, not fixed. Expected values come from SPEC tables, never from the code's output. Never edit an existing test or a SPEC table to make something pass: ask.
7. A shard goroutine owns its symbols and rules. API handlers reach shard state only through its control queue (bound 1024); the last price is published through an atomic field (§4.3, §7.4).
8. SQL only in internal/adapters/postgres, schema only in migrations/*.sql. The engine and the tick path never touch the database; the alert writer is the only writer of alerts (§10.1, §10.3). Migrations are forward-only: add migrations/00N_name.sql, never edit an applied file (§15.3). Applied means applied anywhere, the local dev-loop database included; to redo a local migration, `task clean` (deletes local data).
9. Files up to ~300 lines; one package, one responsibility; comments explain why. Add files instead of growing internal/api/rest/server.go. A function reads top to bottom as a pipeline: its stages are separated by one blank line, not extracted into single-use helpers. Extract a function only when it is reused or is a concept worth a name; name a constant only for a tuning value, a unit or a value used in several places, never for an exit code or a string used once.
10. No refactoring outside the step. Changing exported identifiers the step wires (rest.New, app.New, the Store interface, new domain types) is fine when every caller is updated in the same step and the report says so; changing internal/platform/* or internal/loadgen/* APIs, or renaming or removing anything another session uses, needs a question first.
11. web/: server data enters the DOM only through `textContent`, never `innerHTML` (public service without auth, §12). The CSP is `default-src 'self'` (securityHeaders in server.go): no inline `<script>` or `<style>`, no `on…=` or `style=` attributes; JS only in web/app.js, CSS only in web/style.css; a new file needs an edit of web/embed.go. One static page, no framework, no build step, no CDN.
12. A test must be able to fail: before the commit, break one line on purpose, show the test red, restore it.
13. Do not invent library APIs: read the source in `$(command go env GOMODCACHE)/<module>@<version from go.mod>`. Do not invent feed fields or messages: only SPEC §5.1, a recording, or the task text.
14. API: a symbol never goes into a URL path (`BTC/USD` has a slash), only body or query (§11). An SSE write sets its own deadline through `http.ResponseController`; the server's WriteTimeout would cut the stream (§9.2).

## Production and secrets

- Production is the only consumer of the live feed: a key allows one connection, and a second one kicks production off (§5.4, PLAN §2.1 rule 6). Locally use the mock feed or a replay. config/local.yaml has no feed yet; from B2 its feeds[0] is the mock feed (ws://127.0.0.1:9900, for `command go run ./cmd/alertd`), and production replaces it through FEEDS_0_* in deployments/compose.prod.yaml. Never put the live feed in local.yaml or point a local alertd, test or script at it.
- Never read, print or grep ~/.td_key, a local .env or .env.*, or /opt/alert-engine/.env.prod on the server. Fine to read: /opt/alert-engine/.env (only TAG and SITE_ADDRESS; task deploy and task prod:tags read it) and deployments/.env.prod.example (a template without secrets). Never put a secret on a command line, in a URL, a log line or /api/health: TD_API_KEY and ADMIN_TOKEN come from the environment.
- TD_API_KEY is already in the server's .env.prod (added 11.12); only the human changes it. If production shows auth_error or no key, say so and stop: `task prod:restart` does not re-read .env.prod, the next `task deploy` does.
- `task deploy`, `task rollback`, `task prod:*` and any ssh: only when the human asks in this session. No deploy during any flood (the organizers' or our own `task prod:flood`) or after 16:42 Limassol = 17:42 laptop (PLAN §2.1 rule 10, PLAN §0); after that only `task rollback`.
- `task deploy` builds the working tree including uncommitted files (tag `<sha>-dirty…`): before it, `command go build ./... && command go vet ./...` must pass with every session's files.

## Git

- Commit only when the human asks; expect one commit per finished step, every 20–30 minutes (PLAN §2.1 rule 7). Stage only this step's files (`git add <paths>`, never `-A` or `.`): other sessions share the tree.
- The tree holds other sessions' uncommitted work: never run `git stash`, `git checkout -- <path>`, `git restore`, `git reset`, `git clean` or `git commit -a`. For the red proof (rule 12) break the line with an edit and undo it with an edit.
- Never edit files a running background session owns (web/; cmd/loadgen/ and internal/loadgen/; README.md outside `## Decision log`). If they break the build or tests, name the file and the error and leave it to the human; keep testing your own packages.
- The author comes from the repository config; never pass `--author` or change git config.
- Subject: one line, English, imperative, e.g. `Add per-symbol conflation to the shard inbox`. No body unless asked. No Co-Authored-By, no "Generated with" line, no other trailers.
- Never amend, rebase or force-push pushed history. Push and tag only when asked. No commits to main after 17:12 Limassol = 18:12 laptop (PLAN §2.5).

## Definition of done

- `task vet`, `task lint` and `task test` green (a failing package of a running background session is named, not fixed); `task test:integration` too when SQL changed.
- An engine change has a table-test row for every SPEC row it implements (§7.3, §8.4; test IDs T1–T14 in §17), and the test was shown red once.
- A decision (cutoff applied, discrepancy resolved, trade-off chosen) is one line in the README decision log when it is made (PLAN §2.1 rule 8): time, decision, reason. Create a `## Decision log` section if it is missing. Only append to it, with Edit; never rewrite README.md with Write: a background session edits the rest of it.
- End the step with: files changed, commands run and their results, the red-then-green proof, what is left, a proposed commit subject.

## Sessions

- Start of every session: read docs/TASK.md, the "12.12" column of PLAN §2.3 and README `## Decision log`, then run `git log --oneline -15` and `git status --short`: uncommitted files you did not write belong to other sessions.
- Main session: engine, alert writer, SQL, plus domain, feed adapter, hub, API and app wiring. The human reads every line.
- Background sessions, at most two at once (PLAN §1.6): UI edits only web/; loadgen rules/verify/run edits only cmd/loadgen/ and internal/loadgen/; README edits only README.md and never its `## Decision log`, which the main session appends to. They read anything, run tests only for their own packages, never commit.
- Background sessions keep the tree compiling whenever they pause (`command go build ./...` after each edit; an unfinished loadgen subcommand keeps exiting 3): build/Dockerfile compiles cmd/loadgen, so a broken file breaks `task deploy`.
- One prompt = one step: stop when its acceptance is met; do not start the next step on your own.
