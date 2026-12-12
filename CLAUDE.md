# alert-engine

Rule-based alert engine in Go 1.27 (module github.com/ArmanKarapetyanG/alert-engine), built solo at the Twelve Data hackathon on Sat 12 Dec 2026.
Traders describe events as rules; the engine watches the market through Twelve Data (WebSocket ticks, REST daily candles, indicators, fundamentals) and notifies each trader exactly once.
The task was published at 11:30 and is not the flood test the pre-event design assumed. The code in the tree is the pre-event skeleton: its infrastructure stays, its structure is converted, the engine is written today.

All times here are laptop time (Europe/Moscow, GMT+3). The organizers write Dubai time (GMT+4) = laptop + 1 h.

## Sources of truth

- docs/TASK.md is the task, verbatim: read it first; it beats everything else.
- docs/EVALS.md describes what the organizers' public evals send and assert; docs/TD_API.md describes the Twelve Data endpoints we use. Both were researched from public sources on 12.12: a line marked UNVERIFIED must be confirmed with a real response before code relies on it.
- The task repository (README, evals/run_evals.py, public cases) is cloned into .task/ (gitignored) when the human asks; run the evals from there, never edit them.
- docs/DESIGN.md is today's design, written in the first step. Later decisions (cutoff applied, trade-off chosen) are one line each in README `## Decision log`: time, decision, reason.
- docs/pre-event/ (SPEC, PLAN, PROMPTS, REVIEW) is the design made before the task was known. History: do not follow it, do not cite it in code. Only SPEC §5.1 and §5.4 stay useful: facts about the Twelve Data WebSocket recorded on 11.12.
- When the task text, the evals and the code disagree, or an API is unclear: stop and ask one question with options. Questions to the organizers go through the human (Slack channel; no questions in private messages).

## Scoring and time

- Nine levels (TASK.md "Levels"), each all-or-nothing against hidden checks of the same kinds as the public evals; level 1 or 2 is required. On equal points code quality decides, then latency. A half-finished level scores 0: finish and verify one level before starting the next.
- Order (the human left it to the main session, 12.12): foundation (rules API with validation, condition tree, alerts, persistence) → 2 stream → 3 restart → 1 daily rules and backtest → 6 fundamentals → 5 scale → 4 indicators on the stream → 7 credits under load → 9 UI → 8 news and earnings. Levels 1, 2, 3 and 6 come first because the public evals cover them. The rule index by symbol (level 5) and the credit budget (level 7) are designed in from the start. The UI (level 9) can run as a background session once the API shapes are fixed.
- Finish line: 17:00, the human's decision. Feature stop 16:15, last deploy 16:40; from 16:40 only the README, the final eval run and the transcripts.
- Organizers' deadline: public repository and URL by 19:30 Dubai = 18:30 (Slack agenda, restated after the task dropped; TASK.md still says 19:12 = 18:12), then a 2-minute demo video. Their checks run during the day and for a week after: production must stay up.

## What the organizers look for in the code (TASK.md "Code")

- Layout `app/<domain>/{controller,service,repository,worker}`; `main.go` without logic; run modes are cobra commands; `gin.New()` with an explicit middleware chain; `log/slog`; standard library before dependencies; tests with `testing`, no testify or mock generators; `go test -race`, `gofmt` and `golangci-lint` with default settings pass.
- Extensible where the task grows: a new operand, operator or data source is added in one place without touching the rest. No abstractions "for the future" that do nothing today.
- Reliability and correctness under load are read in review.
- AI agents use the API: consistent JSON, `400` reasons that say exactly what to fix, a machine-readable description of the endpoints and the rule schema (OpenAPI).
- README at submission: how to run it, which levels are complete, how rules are found for a tick, how duplicate alerts are prevented, how credits are spent.

## The skeleton (state at commit dde3f81)

- Keep: the PostgreSQL pool and the forward-only migrator (internal/platform/pgpool, internal/adapters/postgres; migrations/001_init.sql is `SELECT 1`, already applied in production); the config loader (internal/config, internal/platform/conf); the component lifecycle (internal/platform/lifecycle); the diagnostics server with /ready, /metrics and pprof (internal/platform/diag); internal/buildinfo; build/Dockerfile, the compose files, Caddy with HTTPS, deploy and rollback; the embedded UI shell (web/); the mock Twelve Data feed `loadgen feed` (internal/loadgen) for local WebSocket tests.
- Convert in the first implementation step: logging from zap (internal/platform/logx) to `log/slog`; HTTP from the net/http mux (internal/api/rest) to `gin.New()`; cmd/alertd/main.go to cobra commands (serve, healthcheck; the Dockerfile healthcheck calls `alertd -healthcheck` today); new code goes under `app/<domain>/…`.
- internal/api/rest has /api/health and an SSE helper with resume (sse.go): reuse it if the UI shows alerts live; delete what nothing uses. cmd/loadgen keeps only `feed`; its `rules`, `verify` and `run` stubs (exit 3) belong to the old plan: delete them when touching the tool.
- Defects found in review on 12.12 and not fixed: lifecycle does not notice a Run hook that returns nil early and never reads a Run error during stop; conf ignores unknown YAML keys; `eventStream.event` writes name and data verbatim, so pass single-line JSON; scripts/deploy.sh interpolates the rollback tag into the remote command.
- Production runs the skeleton until the first deploy of today's code.

## Commands

`go` is a shell function here that forces another proxy: always run `command go …`. Task targets call the real binary.

- Build: `task build` (bin/alertd, bin/loadgen) or `command go build ./...`.
- Unit tests: `task test` = `command go test -race -count=1 ./...`; inner loop: `command go test -race -count=1 ./app/<domain>/...`; one test: `command go test -race -count=1 -run TestName ./app/<domain>/<pkg>/`.
- Integration: `task test:integration` starts local PostgreSQL in Docker (127.0.0.1:55435) and runs tests whose names contain `Integration`. Name database tests `Test…Integration` and skip them with `t.Skip` when TEST_POSTGRES_URL is unset (CI sets it).
- Vet: `task vet`. Format: `gofmt -l .` prints nothing. Lint: `task lint` runs golangci-lint with .golangci.yml at the version CI pins; the organizers lint with default settings, so `bin/golangci-lint run --no-config ./...` must be clean too.
- Public evals: `/opt/homebrew/bin/python3 -I .task/evals/run_evals.py --url <engine>` with `--only validation|crud|daily|fundamentals|stream`; restart check: `--only stream --save-state state.json`, `kill -9` the engine, start it, then `--after-restart state.json` (docs/EVALS.md has the details). The system python3 cannot reach production: see Environment.
- Local stack: `task up` (PostgreSQL + alertd image from the working tree; http://127.0.0.1:8080, diag http://127.0.0.1:9203/ready, /metrics, /debug/pprof/), `task logs` (follows), `task down`, `task clean` (deletes local data). This alertd runs in Docker, where 127.0.0.1 is the container itself: it reaches the mock feed only at ws://host.docker.internal:9900.
- Dev loop without an image: `docker compose -f deployments/compose.yaml up -d --wait postgres`, then `command go run ./cmd/alertd serve` (config/local.yaml: PostgreSQL 127.0.0.1:55435, HTTP :8080, diag :9203; the feed is off unless `TD_WS_URL` is set).
- Mock feed in the Twelve Data WebSocket protocol on :9900: `task feed -- <flags>`. Flags: `command go run ./cmd/loadgen feed -h`. Counters: `curl -s http://127.0.0.1:9900/status`. It answers only names in its universe: `SIM/0001…` by default, `T/0001…` with `--prefix T/`, the recorded names with `--replay <file>.jsonl` (it loops).
- Feed recording and report: `task feed:record SYMBOLS=<list> SECONDS=<n>` → .recordings/*.jsonl (gitignored; it uses a live key: only the human runs it); `python3 -I scripts/feedstats.py FILE.jsonl`.
- Production, only when the human asks: `task deploy`, `task rollback TAG=<tag>`, `task prod:tags`, `task prod:ps`, `task prod:logs` (follows), `task prod:restart`, `task prod:stats`, `task prod:psql` (interactive).
- `task feed`, `command go run ./cmd/alertd serve`, `task logs` and `task prod:logs` never exit: run them in the background, read the output after 10–15 s, stop them at the end of the step. Before a new start check that nothing listens: `lsof -nP -iTCP -sTCP:LISTEN | grep -E ':(8080|9203|9900)'`.

## Environment

- Module downloads only for an approved dependency: `GOPROXY=https://proxy.golang.org,direct command go get <module>@<version>`.
- HTTP_PROXY and HTTPS_PROXY are set for this shell; localhost and 127.0.0.1 bypass them (NO_PROXY).
- Port checks from this laptop are meaningless: a VPN TUN accepts every TCP connection. Check listeners on the server (`ssh alert-engine ss -ltnp`, only when asked).
- /usr/bin/python3 is 3.9 with LibreSSL: it fails the TLS handshake with production. Our own scripts stay standard library only, 3.9 syntax, run as `python3 -I`; anything that talks HTTPS to production (the public evals) runs with /opt/homebrew/bin/python3 (3.15, OpenSSL), or use curl.
- Production: SSH alias `alert-engine`, stack in /opt/alert-engine, https://89.110.116.33.sslip.io. Diagnostics port 9203 listens on the server's 127.0.0.1 only: tunnel with `ssh -fN -L 19203:127.0.0.1:9203 alert-engine` (19203 because a local alertd uses 9203).

## Hard rules

1. Go 1.27, standard library first. Direct modules: gin-gonic/gin and spf13/cobra (approved by the human on 12.12 because the organizers name them), gorilla/websocket, jackc/pgx/v5, prometheus/client_golang, gopkg.in/yaml.v3, caarlos0/env/v11. go.uber.org/zap leaves with the slog conversion. Anything else: ask first. `go get` and `go mod tidy` run only in the step that adds or removes an approved module; go.mod is shared by every session.
2. One tick path: ticks from the WebSocket and from `POST /eval/ticks` enter the same function and take the same candles, indicators, rule checks and alerts. The only differences are the ones TASK.md states for `EVAL:` symbols: no subscription, no warm-up, time driven by tick timestamps.
3. Exactly once: an alert and the rule state that produced it are committed in one transaction, and the alert carries a unique key derived from the firing (rule, symbol, triggered_at), so a retry or a restart cannot duplicate it. `POST /eval/ticks` answers `200` only after every tick is evaluated and its alerts are committed; on `400` no tick of the request is applied. State, `EVAL:` symbols included, survives `kill -9`.
4. Rule semantics live in one package without I/O: the condition tree, operands, operators, firing (true after having been false) and crossings (previous `left ≤ right`, current `left > right`, and the reverse). A new operand or operator is one new file plus one registration; nothing else changes. Indicators are computed on closed candles, `price` on the tick; a `field` path that does not exist makes every comparison with it false.
5. `triggered_at` is the time of the tick or candle, never the moment of detection; `detected_at` is the wall clock. No rule decision reads `time.Now()`.
6. API shapes are exactly those in TASK.md "Response formats". Every error is `{"error": "<what to fix>"}`: validation → `400`, an unsupported interval or an unknown indicator `output` → `400` with a reason. `POST /eval/ticks` is public (the organizers dropped the bearer token on 12.12 at 12:59): no `401` anywhere, and it accepts only `EVAL:` symbols. A symbol has a slash (`EUR/USD`): it travels in JSON bodies and query strings, never in a URL path.
7. Every Twelve Data REST call goes through one client that owns the credit budget (610 a minute for the whole engine, 1 credit a call), the cache and the `429` rule: wait for the next minute, never retry at once. Nothing else talks HTTP to Twelve Data. One WebSocket connection per key: a second one kicks the first off.
8. A tick touches only the rules of its own symbol (an index by symbol, not a scan). No log line and no SQL per tick unless a rule fires. Every map, slice, channel and cache has a named bound and a defined action at the bound.
9. SQL only in repository packages; schema only in migrations/*.sql, forward-only: add migrations/00N_name.sql, never edit an applied file. Applied means applied anywhere, the local dev database included; to redo a local migration, `task clean` (deletes local data).
10. Files up to ~300 lines; one package, one responsibility; comments explain why, and there are few of them: a package comment, one sentence on an exported name, a line for an invariant the code cannot say. A function reads top to bottom as a pipeline: its stages are separated by one blank line, not extracted into single-use helpers. Extract a function only when it is reused or is a concept worth a name; name a constant only for a tuning value, a unit or a value used in several places, never for an exit code or a string used once.
11. Tests use `testing` only and are few and deliberate (the human deleted the bulk-generated pre-event tests on purpose): one table-driven test per semantic table (condition evaluation, firing and crossing, candle building, each indicator against known values, validation messages, the credit budget). Expected values come from TASK.md, the fixtures in docs/EVALS.md or the API, never from the code's output. A test must be able to fail: before the commit break one line on purpose, see it red, restore it with an edit. Ask before adding a large suite; never restore the old tests from git history.
12. web/: server data enters the DOM only through `textContent`, never `innerHTML` (public service without auth). The CSP is `default-src 'self'`: no inline `<script>` or `<style>`, no `on…=` or `style=` attributes; a new file needs an edit of web/embed.go. One static page, no framework, no build step, no CDN.
13. Do not invent library APIs: read the source in `$(command go env GOMODCACHE)/<module>@<version from go.mod>`. Do not invent Twelve Data fields, parameters or behavior: only docs/TD_API.md, a recording, or a real response.
14. No refactoring outside the step. Changing exported identifiers is fine when every caller is updated in the same step and the report says so.

## Production and secrets

- The organizers' Twelve Data key (TD_API_KEY: REST and WebSocket, 610 credits a minute) lives only in /opt/alert-engine/.env.prod on the server (there is no eval token any more: `/eval/ticks` is public); compose passes the whole file to alertd. Only the human edits it. If production shows an auth error or a missing key, say so and stop: `task prod:restart` does not re-read .env.prod, the next `task deploy` does.
- Never read, print or grep ~/.td_key, a local .env or .env.*, or /opt/alert-engine/.env.prod. Fine to read: /opt/alert-engine/.env (only TAG and SITE_ADDRESS) and deployments/.env.prod.example (a template without secrets). Never put a secret on a command line, in a URL you log, a log line, a commit or the chat.
- A local engine gets a key only as a file path in its environment (the process reads the file; you never do). Whether a local key exists is the human's call: ask at the first step that needs real API data. Never open a WebSocket with the key production uses.
- `task deploy`, `task rollback`, `task prod:*` and any ssh: only when the human asks in this session (a standing permission given in the session counts until it is withdrawn). No deploy after 16:40; after that only `task rollback`.
- `task deploy` builds the working tree including uncommitted files (tag `<sha>-dirty…`): before it, `command go build ./... && command go vet ./...` must pass with every session's files.
- Never stop, wipe or rebuild the production server: the organizers test it for a week after the event.

## Git

- Commit only when the human asks; expect one commit per finished step. Stage only this step's files (`git add <paths>`, never `-A` or `.`): other sessions share the tree.
- The tree holds other sessions' uncommitted work: never run `git stash`, `git checkout -- <path>`, `git restore`, `git reset`, `git clean` or `git commit -a`. For the red proof (rule 11) break the line with an edit and undo it with an edit.
- The author comes from the repository config; never pass `--author` or change git config.
- Subject: one line, English, imperative, e.g. `Add crossing operators to the condition tree`. No body unless asked. No Co-Authored-By, no "Generated with" line, no other trailers.
- Never amend, rebase or force-push pushed history; the `pre-event` tag (105bd3a) stays where it is. Push and tag only when asked.
- The repository is private until the human makes it public for submission. The AI transcripts the organizers ask for are uploaded separately: never commit them.

## Definition of done

- `task vet`, `task lint`, `bin/golangci-lint run --no-config ./...` and `task test` are green; `task test:integration` too when SQL changed.
- The level's public evals pass against the local engine and, after the deploy, against production.
- A semantics change has its table-test row, and the test was shown red once.
- End the step with: files changed, commands run and their results, the red-then-green proof, what is left, a proposed commit subject.

## Sessions

- The main session orchestrates on Fable: design, integration, review of every diff. Subagents and workflow agents run on Opus (the human's instruction, 12.12): pass `model: 'opus'`.
- Start of every session: read docs/TASK.md, docs/DESIGN.md and README `## Decision log`, then run `git log --oneline -15` and `git status --short`: uncommitted files you did not write belong to other sessions.
- Parallel agents get disjoint packages and keep the tree compiling whenever they pause (`command go build ./...` after each edit): build/Dockerfile compiles everything, so a broken file breaks `task deploy`.
- The organizers ask for the transcripts of every AI session about the task: keep personal topics out of sessions started in this folder, and never paste a secret into the chat.
- One prompt = one step: stop when its acceptance is met; do not start the next step on your own unless the human said to keep going.
