# Public evals: what is checked

Source: `twelvedata/hackathon-backend/evals/` (README.md, run_evals.py, public_cases.json, public_candles.json), read 2026-12-12.
The script was read as text, never run. Expected dates were reproduced offline from public_candles.json (see section 5).

## 1. How to run

`python3 run_evals.py --url https://engine.example.com` (Python 3.8+, stdlib only).

| Flag | Default | Meaning |
| --- | --- | --- |
| `--url` | required | Base URL. Trailing `/` is stripped. |
| `--cases` | `public_cases.json` | Path relative to the current directory. |
| `--only` | `validation,crud,daily,fundamentals,stream` | Comma-separated set. `restart` is not a valid value. |
| `--stream-wait` | `60` | Seconds to wait for stream alerts. |
| `--user` | `eval-<8 hex>` | Fixed user id. A second user `<user>-other` is used for isolation checks. |
| `--save-state FILE` | none | After the run, writes the stream state (only if the stream section created at least one rule). |
| `--after-restart FILE` | none | Runs only reachability + restart checks with that state file. All other flags except `--url` are ignored. |

- Environment variables: none are read.
- Bearer token: the public script sends NO `Authorization` header anywhere and never calls `POST /eval/ticks`. There is no token flag. The hidden grader calls `/eval/ticks` with no token: the organizers made the endpoint public on 12.12 at 12:59 (task README, commit a2362a2).
- User endpoints get no auth header. They must work without auth.
- If now >= `valid_until` (`2026-12-13T00:00:00Z`) it prints `NOTE: daily expectations may be stale: ...`.
- Output: a section title, then `[PASS]`/`[FAIL] <id> <detail>` per case, `[INFO]` notes (stream latency median/max), then `Summary` with `passed/total` per section, `Level N (name): pass|fail, x/y` and `Score: s/max for the levels this run covers`.
- Exit code: `0` only if every result passed and there was at least one result. Otherwise `1`. Argparse errors exit `2` (Python default).
- HTTP: `urllib`, default timeout 30 s per request, 120 s for backtest. No retries. A connection error counts as status `0`.

## 2. Sections

Every run starts with **Reachability**: `GET /users/eval-probe-<8hex>/rules` must return `200` for a brand-new user (not 404). If it fails, the run stops.

Headers: `Content-Type: application/json` only when a body is sent. Nothing else. Ids are URL-quoted.

### validation (V01-V08)
- `POST /users/{u}/rules` with `body` (JSON) or `raw_body` (sent as is, V06).
- Pass: status equals `expect_status`. For `400`, the body must be non-empty (not `null`, not `""`, not `{}`). For `201`, the body must be a JSON object with a truthy `rule_id`.

### crud (C01-C05)
1. C01 `POST /users/{u}/rules` with `{"name":"crud","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1e9}}}` (serialized as `1000000000.0`). Needs `201` and `rule_id`. If no id, C02-C05 are skipped.
2. C02 `GET /users/{u}/rules`: the id is in the list (`rule_id`, or `id` as fallback, compared as strings).
3. C03 `DELETE /users/{u}/rules/{id}`: any 2xx (200 or 204 both fine).
4. C04 list again: id is gone.
5. C05 `GET /users/{u}-other/rules` yields no items.

### daily (D01-D13) and fundamentals (F01-F03)
Same function for both. Per case, sequentially:
1. `POST /users/{u}/rules` with `rule`. Needs `201` + `rule_id`, else FAIL "create failed".
2. `GET /users/{u}/rules/{id}/backtest?days=30`, timeout 120 s. Needs `200`.
3. Alerts from `{"alerts":[...]}` or a bare list. Each counted as `(symbol, date of triggered_at)`.
4. Multiset compare with `expected`. Any missing, extra or repeated `(symbol,date)` fails. An alert without `symbol`/`triggered_at` or with an unparseable time counts as an extra.

Fundamentals is in the default run but is not part of any level in the script.

### stream (S01-S05 + S-FIELDS, S-ORDER, S-UNIQUE, S-ISOLATION)
- Ticks come ONLY from the live WebSocket. The public script sends no ticks. Symbols: `BTC/USD` (S01-S03), `ETH/USD` (S04), `EUR/USD` (S05).
1. `since = now` (UTC, Python `isoformat`, microseconds, e.g. `2026-12-12T10:00:00.123456Z`), taken before creating rules.
2. Creates the 5 rules. Create failures are reported at once.
3. Polls `GET /users/{u}/alerts?since=<since>` every 3 s, up to `--stream-wait` (60 s), until each rule has at least its `expected_count` alerts (0-count rules are satisfied at once).
4. Sleeps 30 s more. "Anything that fires again in this window is a repeat."
5. Final read. Per rule: count of alerts whose `str(rule_id)` matches must EQUAL `expected_count`.
6. Over this run's alerts (only if there are any):
   - S-FIELDS: each has keys `alert_id, rule_id, symbol, triggered_at, detected_at, values` and both times parse.
   - S-ORDER: `detected_at - triggered_at >= -0.5 s` for every alert.
   - S-UNIQUE: `alert_id` values unique.
7. INFO: detection latency median/max ("level 5 asks for under 1 s"). Not graded here.
8. S-ISOLATION: `GET /users/{u}-other/alerts?since=<since>` yields no items.

Total time: up to about 90 s.

### restart
See section 6.

## 3. Rule shapes

- Top level: `name` (string), `symbols` (array of strings), `condition`.
- Condition: `{"all":[...]}`, `{"any":[...]}`, or comparison `{"left":<operand>,"op":<op>,"right":<operand>}`.
- Operands seen: `{"value": n}`, `{"price": {}}`, `{"indicator": {"name": "rsi"|"sma", "interval": "1day", "time_period": 14|20}}`, `{"field": "earnings.earnings.0.surprise_prc"}`. `field` may be on both sides (F02).
- Operators seen: `gt`, `lt`, `crosses_above`, `crosses_below`. `gte`/`lte` are not in public cases (the hidden set has "other operators").
- Nesting seen: depth 2 (`all` of comparisons), depth 3 (`any` inside `all`, D08). Hidden set has "deeper nesting".
- Invalid forms: interval `13min`, op `between`, operand `vibes`, missing `right`, `symbols: []`, broken JSON.

**Daily vs stream: there is NO distinguishing field.** No `type`, no `kind`, no rule-level `interval`. The same shape is used for both:
- D10 (daily backtest): `{"symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"crosses_below","right":{"value":50000}}}`
- S01 (stream): `{"symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`
- V07 is called "Valid daily rule" only because its indicator has `"interval": "1day"`.

So a "daily" rule is any rule run through `backtest` (daily candles; `price` = daily close). A "stream" rule is any rule checked on ticks. Every public stream rule is price-only. Every public daily indicator uses `1day`. The engine must accept any valid rule for both paths.

Real bodies:
```json
{"name":"D08 Nested any inside all","symbols":["AAPL"],"condition":{"all":[{"any":[{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"gt","right":{"value":58}},{"left":{"price":{}},"op":"gt","right":{"value":356}}]},{"left":{"price":{}},"op":"gt","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}]}}
{"name":"F02 field compared with field: EPS beat and RSI below 45","symbols":["AAPL"],"condition":{"all":[{"left":{"field":"earnings.earnings.0.eps_actual"},"op":"gt","right":{"field":"earnings.earnings.0.eps_estimate"}},{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":45}}]}}
{"name":"S04 any","symbols":["ETH/USD"],"condition":{"any":[{"left":{"price":{}},"op":"gt","right":{"value":0}},{"left":{"price":{}},"op":"lt","right":{"value":0}}]}}
```

## 4. All cases

Notation: `rsi` = rsi 1day/14, `sma` = sma 1day/20, `x↑y` crosses_above, `x↓y` crosses_below.

| id | symbols | condition | expected | probes |
| --- | --- | --- | --- | --- |
| V01 | EUR/USD | rsi interval `13min` < 30 | 400 + reason | unsupported interval |
| V02 | EUR/USD | price `between` 1 | 400 | unknown op |
| V03 | EUR/USD | `{"vibes":{}}` > 1 | 400 | unknown operand |
| V04 | EUR/USD | price gt, no `right` | 400 | missing side |
| V05 | `[]` | price > 1 | 400 | empty symbols |
| V06 | - | raw `{"name": ` | 400 | malformed JSON |
| V07 | AAPL | rsi < 30 | 201 + rule_id | valid daily rule |
| V08 | EUR/USD | price ↑ 1.085 | 201 + rule_id | valid stream rule |
| D01 | AAPL | price ↑ 355 | 11-11, 11-13, 11-25 | crossing a constant |
| D02 | MSFT | price ↓ 460 | 12-04, 12-09 | crossing below |
| D03 | SPY | rsi < 35 | 11-05, 11-19 | re-arm after false |
| D04 | AAPL | price ↑ sma | 11-04, 11-09, 11-23, 12-08 | cross an indicator |
| D05 | MSFT | all(rsi < 35, price < 480) | 12-01, 12-10 | all |
| D06 | SPY | any(price < 700, rsi < 30) | 11-20 | any |
| D07 | AAPL, MSFT, SPY | price ↓ sma | AAPL 11-02, 11-06, 11-20, 12-02, 12-10; MSFT 11-06, 11-11; SPY 12-04 | per-symbol state |
| D08 | AAPL | all(any(rsi > 58, price > 356), price > sma) | 11-11, 11-27 | nested any in all |
| D09 | AAPL | price > 1000 | none | never fires |
| D10 | BTC/USD | price ↓ 50000 | 12-04, 12-10 | crypto calendar days |
| D11 | ETH/USD | rsi < 20 | 11-14, 11-20, 12-04 | crypto re-arm |
| D12 | EUR/USD | price ↓ 1.0925 | 11-23, 11-30 | forex |
| D13 | GBP/USD | all(rsi < 28, price < sma) | 11-23, 12-03 | forex all + sma |
| F01 | AAPL, MSFT | all(earnings.0.surprise_prc < 5, price ↓ sma) | MSFT 11-06, 11-11 | field gates per symbol (AAPL 6.06 blocks) |
| F02 | AAPL | all(eps_actual > eps_estimate, rsi < 45) | 11-03, 12-10 | field vs field |
| F03 | SPY | earnings.0.surprise_prc > 0 | none | missing path = false |
| S01 | BTC/USD | price > 0 | exactly 1 | fire once, no repeat |
| S02 | BTC/USD | price < 0 | 0 | never |
| S03 | BTC/USD | price ↑ 0 | 0 | no previous tick is not a crossing |
| S04 | ETH/USD | any(price > 0, price < 0) | exactly 1 | any on stream |
| S05 | EUR/USD | price > 0 | exactly 1 | forex on stream |

All daily dates are 2026. `days` is 30 in every case.

## 5. public_candles.json

Top keys: `source`, `windows`, `note`, `candles`, `earnings`.
- `source`: Twelve Data `/time_series` (1day), `/rsi` (time_period 14), `/sma` (time_period 20), fetched 2026-12-12, closed candles only.
- `windows[sym] = {"from","to"}`: stocks AAPL, MSFT, SPY `2026-10-30..2026-12-11`; BTC/USD, ETH/USD, EUR/USD, GBP/USD `2026-11-12..2026-12-11`. Each window has exactly 30 rows.
- `candles[sym]`: ascending list of `{"date","close","rsi_14","sma_20"}`. No open/high/low/volume. No nulls. Stocks start 2026-10-16 (10 context rows), crypto/forex 2026-10-29 (14 context rows).
- `note`: "Rows before each window's start are context: the day before the window sets the starting state for crossings."
- `earnings`: `/earnings` responses for AAPL and MSFT: `{"earnings":[{"date","time","eps_estimate","eps_actual","difference","surprise_prc"}, ...]}`, 5 items, newest first. AAPL `[0]`: 2026-11-02, est 1.98, act 2.1, surprise 6.06. MSFT `[0]`: 2026-10-28, est 4.72, act 4.89, surprise 3.6. No SPY entry.

Offline fixture use: feed these rows to the backtest through a fake data source (close as `price`, `rsi_14`/`sma_20` as the indicators, `earnings` as the field source), fix "today" at 2026-12-12, and compare to `expected` in public_cases.json.

Verified offline: this semantic reproduces all 16 daily/fundamentals expectations exactly:
- evaluate per symbol, per day, over the window, with the day before the window as `prev`;
- `crosses_above`: `prev.left <= prev.right && left > right` (mirror for below);
- the rule fires on a false-to-true change of the whole condition, and fires again only after being false;
- a missing `field` path makes the comparison false; `field` is the same value every day.
Firing on the first window day when it is true, or not, gives the same result in every case (as the README promises).

## 6. Restart protocol

1. `python3 run_evals.py --url ... --only stream --save-state state.json`. The stream section runs as above. The file gets `{"user": "<user>", "since": "<since>", "rules": {"<rule_id>": <alert count>, ...}}` for the 5 stream rules.
2. `kill -9` the engine, start it, then "right away": `python3 run_evals.py --url ... --after-restart state.json`.
3. Reachability must pass at once (no retry). If the engine is not serving HTTP yet, the run stops and fails.
4. R01: `GET /users/<user>/rules` contains every saved rule id.
5. Sleeps 30 s.
6. R02: `GET /users/<user>/alerts?since=<saved since>`: the count per saved rule must equal the saved count exactly. A repeat (S01 firing again) or a lost alert both fail.
7. R03: `since = now`, then creates `{"name":"post-restart","symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`. Polls alerts 10 times, 3 s apart (about 30 s). Needs `201` and an alert with that `rule_id`.

So the live stream must deliver BTC/USD ticks within about 60 s of start (about 30 s after the rule is created). Per-rule "currently true" state and previous values must survive `kill -9`.

## 7. Score estimate

| Level | Points | Needs every case in these sections to pass |
| --- | --- | --- |
| 1 Daily data | 10 | reachability, validation, crud, daily |
| 2 Stream | 15 | reachability, validation, crud, stream |
| 3 Restart | 15 | reachability, restart |

A level is shown only if the run covered all its sections. Any validation or crud failure kills both levels 1 and 2. Fundamentals is not scored. S-FIELDS/S-ORDER/S-UNIQUE/S-ISOLATION are in `stream`, so they gate level 2.

## 8. Format tolerances

- Lists: `{"rules":[...]}`/`{"alerts":[...]}` or a bare list. Any other shape reads as empty (silently).
- Rule id in lists: `rule_id`, fallback `id`. Create must return `rule_id`. Ids are compared as strings (`5` equals `"5"`).
- Times: RFC 3339 string, a 10-char date `YYYY-MM-DD`, or a number (unix seconds; milliseconds if > 1e11). `Z` is turned into `+00:00` before Python `fromisoformat`. A string without an offset is taken as UTC.
- Backtest date: taken from `triggered_at` in its own offset (not converted to UTC). Unix numbers become UTC dates.
- Extra fields anywhere are ignored. `values` must exist but any shape is fine.
- `400` body: anything non-empty. Task README asks for `{"error": "..."}`.
- `DELETE`: any 2xx, empty body fine.

## 9. Pitfalls, ambiguities, questions

Pitfalls:
- Python 3.8-3.10 `fromisoformat` accepts only 3 or 6 fractional digits. Go `time.RFC3339Nano` trims zeros (`.48Z`, 9 digits) and can fail S-FIELDS. Use `2006-01-02T15:04:05.000Z07:00` in UTC. This laptop's python3 is 3.9, so local runs hit it. (Grader Python version UNVERIFIED.)
- The script's `since` has microseconds and is URL-encoded. Go `time.Parse(time.RFC3339, ...)` accepts the fraction.
- A fresh user must get `200` and an empty list, not 404.
- Backtest has 120 s per case, sequential, no retry. 16 cases on 7 symbols. Cache candles/indicators per symbol to save credits (610/min).
- Drop today's open candle for crypto/forex (README: "Today's candle is still open and doesn't count").
- Expected values come from the API's `/rsi` and `/sma`. A local RSI with short warm-up may differ near thresholds. Fetching from the API, or computing with long warm-up, is safer.
- `values` key is mandatory on stream alerts even if empty.
- `rule_id` on alerts must match the create response as a string.
- S03: a missing previous tick (new rule, or after restart) must never count as a crossing.
- Daily-section rules stay alive under the same user (e.g. D10 BTC/USD, D12 EUR/USD) and the stream engine will see them. The script ignores their alerts. The hidden grader's view is UNVERIFIED.
- Startup must be fast: HTTP must answer as soon as the process starts after `kill -9`.

Contradictions or sharpenings of the task text:
- Task: `/eval/ticks` is used to check stream rules exactly. The public script never uses it. Public level 2 depends on live WebSocket ticks for BTC/USD, ETH/USD, EUR/USD only.
- Task: "Our checks parse exactly these shapes". The script also accepts bare lists and unix times. The hidden grader may be stricter: emit the documented shapes.
- evals README calls the `field`/`/earnings` cases level 6. The task lists earnings via `field` under level 8 and fundamentals under level 6.
- Task does not say a crossing needs a previous value. S03 states it: "no previous tick is not a crossing".
- S-ORDER allows 0.5 s slack: `triggered_at` may be at most 0.5 s after `detected_at`.

Questions for the organizers:
1. Is every rule both a stream rule and a backtest rule? Should a price-only rule like D10 also produce live `/alerts`, and does the hidden grader count them?
2. What should the stream do with a `1day` indicator, and the backtest with a `5min` indicator: evaluate, or `400`?
3. Which Python version runs the grader (timestamp parsing)?
4. Are F01/F02 (earnings via `field`) scored as level 6 or level 8?
5. Does the hidden stream check send `/eval/ticks` and live ticks to the same user in one run, and with which `since`?
6. For `gte`/`lte` and crossings, is equality at the threshold handled as in the task (`prev left <= right`)? Any hidden case at exact equality?
