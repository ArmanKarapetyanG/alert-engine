# Alert Engine

Real-time price alerts on a live market feed, in Go. Built for the Twelve Data
backend hackathon (12 Dec 2026): alerts must fire fast, once, and correctly,
and keep doing so under a flood.

Design: [docs/SPEC.md](docs/SPEC.md). Day plan: [docs/PLAN.md](docs/PLAN.md).

## Status

Skeleton. Process lifecycle, configuration, PostgreSQL with migrations, the
HTTP server with a test event stream, the UI shell, Docker images and a
one-command deploy work end to end. The feed adapter, the rule engine and the
load tools are written on the day.

## Run locally

Needs Docker and [Task](https://taskfile.dev).

```sh
task up        # PostgreSQL + alertd on http://127.0.0.1:8080
task test      # unit tests with the race detector
task test:integration
task down
```

## Deploy

One VPS with Docker Compose and Caddy (automatic TLS). The image is built for
linux/amd64 on the laptop and shipped over SSH; there is no registry.

```sh
task prod:init SITE=<domain or ip.sslip.io>   # once
task deploy                                   # build, ship, restart, wait for the new version
task rollback TAG=<tag>                       # previous image, already on the server
task prod:logs | prod:ps | prod:restart | prod:psql | prod:stats
```

## Layout

```
cmd/alertd           the service
cmd/loadgen          mock feed, rule seeder, verifier (on the day)
internal/api/rest    HTTP API, event streams, embedded UI
internal/app         component wiring and start/stop order
internal/adapters    PostgreSQL
internal/platform    config, logging, lifecycle, diagnostics
migrations           embedded SQL, applied at start-up
web                  static UI (no build step)
deployments          Compose files and Caddyfile
scripts              deploy and feed recording
```
