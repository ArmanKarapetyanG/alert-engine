# Twelve Data API reference for alert-engine

Researched 12.12.2026 without an API key from: the markdown docs (index https://twelvedata.com/docs/llms.txt),
the OpenAPI spec https://api.twelvedata.com/doc/swagger/openapi.json (187 paths), the official clients
twelvedata-go and twelvedata-python, SPEC §5.1/§5.4 ("recording 11.12" = seen on the live feed).
UNVERIFIED = docs silent or contradictory: confirm with one real call before code relies on it.

## 1. Basics

- REST base `https://api.twelvedata.com`; WebSocket base `wss://ws.twelvedata.com`. Key: query `?apikey=<key>`, or header `Authorization: apikey <key>` (docs: "recommended").
- Parameter names are case-insensitive; multiple values comma-separated "where supported"; JSON by default.
- Any field may be `null` when data is unavailable: "expected behavior, not an error".
  Source for the above: https://twelvedata.com/docs/llms/introduction.md

Error body, same for every endpoint and declared in OpenAPI for 400, 401, 403, 404, 414, 429, 500:

```json
{"code": 400, "message": "Invalid **interval** provided: 0.99min. Supported intervals: 1min, 5min, ...", "status": "error"}
```

Codes (docs table): 400 bad parameter (`message` says which); 401 invalid key; 403 plan lacks access to
the resource; 404 data not found; 414 parameter array too long; 429 credits used up; 500 server issue, retry.
429, verbatim example from the OpenAPI schema `ApiTooManyRequestsErrorResponseBody`:

```json
{"code": 429, "message": "You have run out of API credits for the current minute. 1000 API credits were used, with the current limit being 987. Wait for the next minute or consider upgrading your plan at https://twelvedata.com/pricing", "status": "error"}
```

HTTP status of an error: the docs pair each code with the same HTTP status, and the official Go client
(`twelvedata/errors.go`) builds errors only from HTTP >= 400. The official Python client (`http_client.py`) also
checks a 2xx body for `"status": "error"` and takes `code` from it. SPEC §5.1: the WebSocket upgrade with a bad
key got HTTP 200 with `{"code":401,…,"status":"error"}`. Rule for our client: a body with `"status":"error"` is an
error whatever the HTTP status; the reason is `code`. Which HTTP status REST errors carry: UNVERIFIED.
No `Retry-After` or rate-limit header is documented; calendar-minute window: UNVERIFIED.

### /api_usage — 1 credit per request

`GET /api_usage` → `{"timestamp": "2025-05-07 11:10:12", "current_usage": 3, "plan_limit": 8, "daily_usage": 120,
"plan_daily_limit": 800, "plan_category": "basic"}`. `current_usage` = credits used this minute, `plan_limit` =
per-minute limit; the daily pair appears only on Basic. Source: https://twelvedata.com/docs/llms/advanced/api-usage.md

## 2. /time_series — daily and intraday candles

`GET /time_series` — docs cost "1 per symbol". Source: https://twelvedata.com/docs/llms/market-data/time-series.md

| Parameter | Req. | Default | Notes |
| --- | --- | --- | --- |
| `symbol` | yes* | — | `AAPL`, `EUR/USD`, `ETH/BTC`. *One of symbol, isin, figi, cusip is required |
| `interval` | yes | — | `1min 5min 15min 30min 45min 1h 2h 4h 8h 1day 1week 1month` |
| `outputsize` | no | 30 | 1..5000. Default 30 without dates; "otherwise set to maximum" |
| `start_date`, `end_date` | no | — | `2006-01-02` or `2006-01-02T15:04:05`; read in UTC for forex and crypto, in exchange time for stocks (AAPL: America/New_York), or in `timezone` if given |
| `date` | no | — | exact date, or `today` / `yesterday` |
| `order` | no | `desc` | `asc` or `desc`; desc = newest first (also seen live, SPEC §5.1) |
| `timezone` | no | `Exchange` | `Exchange`, `UTC` or IANA name (case-sensitive). Intraday only; ignored for `1day`, `1week`, `1month`, which are in exchange local time |
| `previous_close` | no | false | "adds previous bar close price value to the current object"; key name UNVERIFIED |
| `dp` | no | -1 | decimal places 0..11; -1 = automatic |
| other | no | — | `exchange`, `mic_code`, `country`, `type` (§7); `adjust` (`splits`); `prepost` (Pro+) |

```json
{"meta": {"symbol": "AAPL", "interval": "1min", "currency": "USD", "exchange_timezone": "America/New_York",
          "exchange": "NASDAQ", "mic_code": "XNAS", "type": "Common Stock"},
 "values": [{"datetime": "2021-09-16 15:59:00", "open": "148.73500", "high": "148.86000",
             "low": "148.73000", "close": "148.85001", "volume": "624277"}],
 "status": "ok"}
```

- OHLCV are JSON strings, not numbers (docs, SPEC §5.1). `datetime` = bar open time in exchange local time.
  Intraday format `YYYY-MM-DD HH:MM:SS`; daily format (expected `YYYY-MM-DD`): UNVERIFIED.
- Forex `volume` (absent, `"0"`?): UNVERIFIED. `meta.exchange_timezone` for forex and crypto: UNVERIFIED.
- Still-open current bar included? Docs silent: UNVERIFIED. Task: "Only closed candles count". Until checked,
  drop a bar whose open time + interval is after now (`1day`: today's date in `meta.exchange_timezone`).
- Trading day: not defined in the docs. Task: a day with a daily candle from the API; US trading days for
  stocks, every calendar day for crypto and forex. Weekend daily bars for forex: UNVERIFIED.

## 3. Technical indicators

`GET /<name>` takes the /time_series base parameters (symbol, interval required; outputsize 1..5000 default 30;
dates, order, timezone, dp, adjust, exchange, mic_code, type) plus its own. Cost "1 per symbol".
`include_ohlc=true` adds `open, high, low, close, volume` to each value: bars and indicator in one call.
`GET /technical_indicators` lists all indicators with parameter defaults and ranges and output names.
Checked with a real response on 12.12 at 15:39: `data` is an object keyed by name, 112 names, 10 of them
with `enable: false` (`acos`, `asin`, `atan`, `cos`, `cosh`, `mavp`, `sin`, `sinh`, `tan`, `tanh`). The keys of
`output_values` are in alphabetical order, not in the order of `values`: they do not say which line is first.
Source: https://twelvedata.com/docs/llms/technical-indicators.md and the per-indicator pages.

| Path | Parameters (default) | Value keys in `values[]` |
| --- | --- | --- |
| `/sma`, `/ema`, `/roc` | `time_period` (9), `series_type` (close) | `sma`, `ema`, `roc` |
| `/rsi` | `time_period` (14), `series_type` (close) | `rsi` |
| `/macd` | `fast_period` (12), `slow_period` (26), `signal_period` (9), `series_type` (close) | `macd`, `macd_signal`, `macd_hist` |
| `/bbands` | `time_period` (20), `sd` (2, at least 1), `ma_type` (SMA), `series_type` (close) | `upper_band`, `middle_band`, `lower_band` |

`series_type`: `close open high low volume`. Periods: 1..800. `ma_type`: `SMA EMA WMA DEMA TEMA TRIMA KAMA MAMA
T3MA`. Pages: `https://twelvedata.com/docs/llms/` + overlap-studies/{sma,ema,bbands}.md, momentum-indicators/{rsi,roc,macd}.md.

```json
{"meta": {"symbol": "AAPL", "interval": "1min", "currency": "USD", "exchange_timezone": "America/New_York", "exchange": "NASDAQ",
          "mic_code": "XNAS", "type": "Common Stock", "indicator": {"name": "RSI - Relative Strength Index", "series_type": "close", "time_period": 14}},
 "values": [{"datetime": "2019-08-09 15:59:00", "rsi": "16.57887"}], "status": "ok"}
```

- Values are strings. `datetime` = bar open, "local market time for equities and in UTC for forex and
  cryptocurrencies" (rsi.md). `meta.indicator` echoes the parameters (MACD: fast/slow/signal_period).
- Formulas: no page documents RSI smoothing, EMA seeding, the BBANDS deviation (population or sample) or
  ROC scaling: all UNVERIFIED. ROC page: "percentage change … over a defined period"; `/rocp`, `/rocr`,
  `/rocr100` also exist. The set (ht_*, sarext, t3ma, mama) resembles TA-Lib: an inference, not a fact.
- To check the 0.5% match: `/<indicator>?…&include_ohlc=true&outputsize=300&order=asc`, feed the bars to our
  incremental code, compare the tail.
- Operand `{"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}` →
  `GET /rsi?symbol=…&interval=5min&time_period=14`: name = path, other keys = query parameters.

## 4. Fundamentals for the `field` operand

Docs costs below (task: 1 credit per call, §6). Pages: `https://twelvedata.com/docs/llms/fundamentals/<name>.md`.

| Endpoint | Docs cost | Top-level keys | Data nested under a key named after the endpoint? |
| --- | --- | --- | --- |
| `/statistics` | 50 | `meta`, `statistics` (no `status` key documented) | yes: object `statistics` |
| `/earnings` | 20 | `meta`, `earnings`, `status` | yes: array `earnings` |
| `/income_statement` | 100 | `meta`, `income_statement` | yes: array `income_statement` |
| `/balance_sheet` | 100 | `meta`, `balance_sheet` | yes: array `balance_sheet` |
| `/cash_flow` | 100 | `meta`, `cash_flow` | yes: array `cash_flow` |
| `/dividends` | 20 | `meta`, `dividends` | yes: array `dividends` |
| `/profile` | 10 | flat object: `symbol, name, exchange, mic_code, sector, industry, employees, website, description, type, CEO, address, address2, city, zip, state, country, phone` | no, flat, no `meta` |

`meta` (all except profile): `symbol, name, currency, exchange, mic_code, exchange_timezone`; the three
statements add `period`. Fundamentals values are JSON numbers (docs types), unlike prices.

Field path, a discrepancy in the task text: `earnings.earnings.0.surprise_prc` and
`income_statement.income_statement.1.sales` are "endpoint, then path inside the whole response", which matches
the docs. `statistics.valuations_metrics.trailing_pe` is not: the response is
`{"meta":…, "statistics": {"valuations_metrics": {"trailing_pe": …}}}`. A resolver that satisfies all three: first
segment = endpoint; resolve the rest on the response; if that segment is not a top-level key but the response
has an object under the endpoint's name, resolve under it. Ask the organizers which form the hidden evals use.

```text
statistics.valuations_metrics: market_capitalization, enterprise_value, trailing_pe, forward_pe, peg_ratio,
  price_to_sales_ttm, price_to_book_mrq, enterprise_to_revenue, enterprise_to_ebitda
statistics.financials: fiscal_year_ends, most_recent_quarter, gross_margin, profit_margin, operating_margin,
  return_on_assets_ttm, return_on_equity_ttm, income_statement{}, balance_sheet{}, cash_flow{}
statistics.stock_statistics: shares_outstanding, float_shares, avg_10_volume, avg_90_volume, shares_short,
  short_ratio, short_percent_of_shares_outstanding, percent_held_by_insiders, percent_held_by_institutions
statistics.stock_price_summary: fifty_two_week_low, fifty_two_week_high, fifty_two_week_change, beta, day_50_ma, day_200_ma
statistics.dividends_and_splits: forward_annual_dividend_rate, forward_annual_dividend_yield,
  trailing_annual_dividend_rate, trailing_annual_dividend_yield, 5_year_average_dividend_yield, payout_ratio,
  dividend_frequency, dividend_date, ex_dividend_date, last_split_factor, last_split_date
earnings[]: date, time ("After Hours"), eps_estimate, eps_actual, difference, surprise_prc
income_statement[]: fiscal_date, quarter, year, sales, cost_of_goods, gross_profit, operating_expense{…},
  operating_income, non_operating_interest{income, expense}, other_income_expense, pretax_income,
  income_tax, net_income, eps_basic, eps_diluted, basic_shares_outstanding, diluted_shares_outstanding,
  ebit, ebitda, net_income_continuous_operations, minority_interests, preferred_stock_dividends
balance_sheet[]: fiscal_date, year, assets{current_assets{…}, non_current_assets{…}, total_assets}, liabilities{…,
  total_liabilities}, shareholders_equity{common_stock, retained_earnings, total_shareholders_equity, …}
cash_flow[]: fiscal_date, quarter, year, operating_activities{…, operating_cash_flow}, investing_activities{…,
  investing_cash_flow}, financing_activities{…, financing_cash_flow}, end_cash_position, free_cash_flow, …
dividends[]: ex_date, amount
```

Parameters: `/earnings` `outputsize` 1..1000 (default 10), `period` = `latest`|`next` (one record, ignores dates
and outputsize), `start_date`/`end_date` `YYYY-MM-DD`. Statements: `period` = `annual`|`quarterly` (default
`annual` for balance_sheet and cash_flow; none stated for income_statement), `outputsize` default 6, `start_date`.
`/dividends`: `range` = `last next 1m 3m 6m ytd 1y 2y 5y full`, default `last`.

UNVERIFIED: array order (task: index 0 = latest; docs show one-element examples); whether `earnings` has upcoming
rows with `eps_actual`/`surprise_prc` = `null` first; the response for an ETF or a symbol without data (error
400/404, empty array, nulls). Task: such a path "doesn't exist", every comparison is false, so treat an error
body, a missing key, an out-of-range index and `null` the same way.

## 5. News and analyst data

- No news endpoint exists: no OpenAPI path or description contains "news".
- Closest: `GET /press_releases` ("New", docs cost 1 per request). Parameters: `symbol` (or figi, isin, cusip),
  `exchange`, `mic_code`, `start_date` (`2025-12-01T00:00:00`), `end_date`, `language` (comma list), `timezone`,
  `outputsize` (default 2, max 10), `page`. Source: https://twelvedata.com/docs/llms/fundamentals/press-releases.md

```json
{"press_releases": [{"id": "20251201SF35699", "datetime": "2021-11-12T11:21:00+01:00", "title": "…",
                     "body": "&lt;b&gt;…html…", "style": "/* … */", "language": ["en", "en-US"]}],
 "status": "ok", "pagination": {"current_page": 1, "per_page": 10}}
```

  `id` is the natural key for "once per news item". Checked with a real response on 12.12 at 15:19
  (`symbol=AAPL`, basic plan: `200`): the shape above, `datetime` in RFC 3339 (`2026-12-03T14:57:00Z`), plus
  `source` and `subjects`. The engine sorts the items itself, so it does not rely on their order. Whether the
  organizers accept press releases as "fresh news from the API": UNVERIFIED (the task leaves the news rule to us).
- Analyst: `/recommendations` (100): `meta`, `trends.{current_month, previous_month, 2_months_ago,
  3_months_ago}.{strong_buy, buy, hold, sell, strong_sell}`, `rating`, `status`. `/analyst_ratings/light` (75):
  `meta`, `ratings[].{date, firm, rating_change, rating_current, rating_prior}`, `status`. Also `/price_target`,
  `/earnings_estimate`, `/eps_trend`. Source: https://twelvedata.com/docs/llms/analysis.md

## 6. Batch requests and credits

- Comma list: the official Python README: "up to 120 symbols might be returned per single API call", e.g.
  `/time_series?symbol=AAPL,MSFT&interval=1day`; the client returns a map keyed by symbol. Raw JSON shape and the
  120 limit: UNVERIFIED. Source: https://github.com/twelvedata/twelvedata-python (README "Batch requests").
- `POST /batch`, JSON only. Source: https://twelvedata.com/docs/llms/advanced/batch-requests.md

```json
{"req_1": {"url": "/time_series?symbol=AAPL&interval=1min&outputsize=2"}, "req_2": {"url": "/exchange_rate?symbol=USD/JPY"}}
→ {"code": 200, "status": "success", "data": {
     "req_1": {"response": {"meta": {…}, "values": […], "status": "ok"}, "status": "success"},
     "req_2": {"response": {"rate": 149.25999, "symbol": "USD/JPY", "timestamp": 1740160260}, "status": "success"}}}
```

  Credits = sum of the inner requests; an inner error does not affect the others (its entry shape: UNVERIFIED);
  if credits run out, "only partial data will be returned".
- Docs pricing: 1 per symbol for time_series and indicators, 1 per request for lists and press_releases, 10–100
  for fundamentals and analysis. The task overrides it: "Every call to any endpoint costs 1 credit", 610 per
  minute. Whether a comma batch or `/batch` of N costs 1 or N on that key: UNVERIFIED; measure with `/api_usage`.

## 7. Reference data

All cost 1 per request; response `{"count": N, "data": [ … ], "status": "ok"}`. Pages under `https://twelvedata.com/docs/llms/asset-catalogs/`.

| Path | Filters | `data[]` keys |
| --- | --- | --- |
| `/stocks` | symbol, exchange, mic_code, country, type, include_delisted, page, outputsize | symbol, name, currency, exchange, mic_code, country, type, figi_code, cfi_code, isin, cusip, access |
| `/etfs` (not `/etf`) | symbol, exchange, mic_code, country, include_delisted, page, outputsize | same as stocks without type |
| `/forex_pairs` | symbol, currency_base, currency_quote, page, outputsize | symbol, currency_group, currency_base, currency_quote |
| `/cryptocurrencies` | symbol, exchange, currency_base, currency_quote, page, outputsize | symbol, available_exchanges[], currency_base, currency_quote |

- Symbol formats: stocks `AAPL`; forex `EUR/USD`; crypto `BTC/USD`, `ETH/BTC` (docs examples).
- Disambiguation on REST: `exchange` (NASDAQ), `mic_code` (XNAS), `country`, `type` (`Common Stock`, `ETF`, …).
  On WebSocket: `RY:TSX` or the extended object form (§8).
## 8. WebSocket

Sources: `https://twelvedata.com/docs/llms/websocket/` {websocket-getting-started,ws-real-time-price}.md, FAQ
https://support.twelvedata.com/en/articles/5194610-websocket-faq, SPEC §5.1 and §5.4.

| Item | Fact | Source |
| --- | --- | --- |
| URL | `wss://ws.twelvedata.com/v1/quotes/price` | docs |
| Auth | `?apikey=<key>` or header `X-TD-APIKEY: <key>` | docs |
| Bad key | upgrade answers HTTP 200 with `{"code":401,"message":"…","status":"error"}` | SPEC §5.1 (demo key) |
| Subscribe | `{"action":"subscribe","params":{"symbols":"AAPL,RY:TSX,EUR/USD,BTC/USD"}}` or `symbols` as an array of `{symbol, exchange \| mic_code \| type}` | docs |
| Unsubscribe, reset | same format with `"action":"unsubscribe"`; `{"action":"reset"}` drops all subscriptions | docs |
| Status answer | `{"event":"subscribe-status","status":"ok","success":[{"symbol","exchange","country","type"}],"fails":[]}` | docs |
| Status, live | no failures: `"status":"ok"`, `"fails":null` (not `[]`); failures: `"status":"warning"`, `"fails":[{"symbol":…}]` | recording 11.12 |
| Price event | `{"event":"price","symbol":"AAPL","currency":"USD","exchange":"NASDAQ","type":"Common Stock","timestamp":1592249566,"price":342.0157,"day_volume":27631112}`; extra fields depend on the class | docs |
| Price, live | `price` is a JSON number; `timestamp` Unix seconds, always a multiple of 60 (minute start), all ticks of a minute share it, never decreased; no `bid`/`ask` on any tick; `day_volume` only on the stock; EUR/USD has neither `exchange` nor `currency`; frame ≤ 342 bytes, one JSON object per frame; no id or sequence number | recording 11.12 |
| Rate, live | BTC/USD ~0.92 ticks/s, EUR/USD and XAU/USD ~0.5/s; 23–34% repeat the previous price | recording 11.12 |
| Heartbeat | send `{"action":"heartbeat"}` "every 10 seconds or so"; the server answers `{"event":"heartbeat","status":"ok"}` | docs; answer: recording 11.12 |
| Connections | up to 3 per key; opening more closes the previous ones; Basic and Grow: 1 connection, ≤ 8 trial symbols | docs |
| Client events | ≤ 100 events per minute client→server (subscribe, unsubscribe, reset); message ≤ 1 MB; no limit on server→client messages | docs, FAQ |
| Symbols | by plan, 1 WebSocket credit per symbol, separate from API credits; FAQ: Pro 610 up to 1,500 symbols | docs, FAQ |
| bid/ask | docs example shows them; FAQ says bid/ask are currently not sent; treat as optional | docs vs FAQ |
| Stability | closed market: subscribe succeeds, no ticks (AAPL off-hours); 30 minutes without a disconnect; first price 1 s after subscribe-status; no replay of the last price on subscribe | recording 11.12 |

- Reconnect: the docs say nothing about server disconnects, resume or replay; after reconnect send one `subscribe`
  with the full set. Official Go client: 10 attempts, then stops (SPEC §5.1); ours retries forever (SPEC §5.4).
  One connection per key: a second process with the same key kicks the first off (SPEC §5.4).

## 9. Not verified from documentation

1. HTTP status of REST errors including 429; calendar-minute credit window; any `Retry-After` header.
2. Credits of a comma batch or `/batch` on the hackathon key (1 or N); the 120-symbol limit; raw batch shapes.
3. `1day` datetime format; whether the open bar is returned; forex `volume`; forex/crypto `exchange_timezone`;
   forex weekend daily bars; the key name added by `previous_close=true`.
4. Indicator formulas: RSI smoothing, EMA and MACD seeding, BBANDS deviation, ROC scaling.
5. Fundamentals: array order (0 = latest), upcoming earnings rows with `null`, the response for ETFs or symbols
   without data, whether `/statistics` carries `status`.
6. Statistics path form: `statistics.valuations_metrics.trailing_pe` (task) vs `statistics.statistics.…` (response).
7. News: no news endpoint; whether `/press_releases` is what the organizers mean, its order and plan access.
8. Symbols and WebSocket limits of the hackathon key (the Basic key on 11.12 accepted BTC/USD, EUR/USD, XAU/USD,
   AAPL and rejected ETH/USD, USD/JPY, MSFT, ETH/BTC: recording 11.12).
