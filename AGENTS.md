# Repository Guidelines

## Project Overview

`vectum` v0.1.0 is a lightweight, self-hosted event router built with Gleam on the BEAM. HTTP webhooks are normalized into a common envelope, routed by TOML rules, and delivered to HTTP destinations. SQLite provides local persistence, at-least-once delivery, retries, and dead-letter operations without an external database.

The supported deployment is single-node and offline-capable except for destination network access. There is no broker/cluster or web UI; configuration hot reload is supported via SIGHUP (#40). Retention of completed data is automatic: when any `[retention]` value is above 0 the dispatcher prunes on the first tick after startup and at most once an hour thereafter using bounded batch transactions, and `vectum prune [--dry-run]` triggers a single-transaction prune manually (#30, #80).

## Architecture & Data Flow

- Boot: `src/vectum.gleam:main` passes argv to `src/vectum/app.gleam`. `run_server` loads and validates TOML, publishes the live config snapshot through `config_store`, initializes shutdown state, starts the SIGHUP reloader, installs the signal handler, performs one-time SQLite recovery, starts the OTP tree, then binds Mist.
- Ingress: `src/vectum/ingress.gleam` serves `GET /health`, `/ready`, `/metrics`, and `POST` on each source's configured `path` (default `/events/<name>`). It reads the live config snapshot once per request through `config_store`, resolves live actor references through `registry`, enforces shutdown admission and body limits, and maps typed rejection errors to HTTP status codes.
- Admission: `src/vectum/accept.gleam` validates source/content type/HMAC & Bearer auth/JSON/event type, normalizes metadata, and calls `route.plan_deliveries`, which evaluates filters on the original event and applies any per-route `[routes.transform]` in the pure `transform` module (#35). Transform failures/destination conflicts return `422` before persistence. `storage.call_accept_with_payloads` atomically persists the original event and one pending delivery per unique destination (with its nullable transformed outbound Envelope snapshot in `deliveries.payload`) before returning `202`. With both HMAC and Bearer configured on a source, both must pass (AND).
- Core: `event`, `transform`, `filter`, `route`, `config`, `hmac`, `bearer`, and `retry` are transport-independent value/validation modules. `config_store` owns the live Config snapshot (persistent_term) and serialized SIGHUP reload (#40). Keep HTTP, OTP, and FFI concerns at the edges.
- Replay: `src/vectum/replay.gleam` loads a stored event, clones it with a new UUID v7 ID/time and `metadata.replayed_from`, re-evaluates current `route.plan_deliveries` (including transforms), and persists the new Event + pending Deliveries (with transformed payload snapshots) through the same atomic `storage.accept_with_payloads` transaction without changing the original rows (#32, #35). Transform failure/conflict exits with error before writes. `config.load_replay` reads only storage path, source/destination names, and routes (no secret env resolution).
- Egress: `src/vectum/dispatcher.gleam` ticks every 200 ms, reads the live config snapshot once per tick, computes available concurrency, claims due rows, and runs guarded workers with that snapshot. `delivery.build_outgoing_payload` uses the persisted `deliveries.payload` snapshot when present (otherwise builds the Event envelope) and creates outbound headers (including `User-Agent`, `X-Event-Id`, and `Idempotency-Key`); Destination HMAC signs the actual body. Results become success, retry (capped exponential backoff/jitter, or the server-specified time when a valid `Retry-After` is present), or dead letter. The same tick loop schedules the retention prune on the first tick after startup and at most once per hour when any `[retention]` value is above 0; actual deletion runs asynchronously in bounded batches so ticks and intake are not blocked (#80). Reloaded delivery policy / concurrency apply on subsequent ticks; a removed destination for an existing pending delivery uses the existing `unknown destination` retry/dead-letter path.
- Runtime: `supervisor.gleam` owns Metrics, Storage, and Dispatcher under a `OneForOne` tree. `storage.gleam` serializes SQLite access. `registry.gleam` stores live actor subjects and must be consulted after restarts; do not cache subjects across actor death. `config_store.gleam` stores the immutable Config snapshot in persistent_term and serializes reloads from the startup config path; only `server.host`, `server.port`, and `storage.path` are immutable and rejected on reload.
- Shutdown: `shutdown.gleam` plus the Erlang signal handler stop new intake/claims on SIGTERM/SIGINT, drain accepted requests and workers (including spawn reservations tracked by `pending_spawns`) until `VECTUM_SHUTDOWN_GRACE_MS` (default 10 seconds), then halt. SIGHUP triggers config reload before shutdown starts and is ignored once shutdown has begun.

## Key Directories

- `src/vectum/`: flat snake_case Gleam modules; pure domain modules and OTP/HTTP edge modules live side by side.
- `src/`: executable entrypoint plus `vectum_ffi.erl`, `vectum_httpc_ffi.erl` (direct inets httpc for delivery POSTs), and `vectum_signal_handler.erl`.
- `test/`: gleeunit tests and local Erlang fixtures (`*_ffi.erl`) for raw TCP ingress, HTTP/TLS servers, fs permission checks, SIGHUP test signalling, and `log_capture_ffi.erl` for stdout capture in secret-leak tests.
- `examples/`: `minimal.toml` for secret-free validation, `router.toml` for HMAC / source `path`s / filters / fan-out / transform, `transform.toml` for secret-free per-route Event Transformation, and `docker.toml` for container defaults.
- `docs/`: specification and operational decisions; read `docs/README.md` for the intended order.
- `.github/workflows/`: the CI workflow (`test` + `e2e-smoke` jobs). `tmp/` and `/data` are runtime/test storage locations and are ignored.

## Development Commands

```sh
direnv allow                         # or: nix develop
gleam deps download
gleam test
gleam test -- --target-logs         # gleeunit output
gleam format --check src test       # CI gate
gleam format src test               # apply formatting
gleam build
gleam run -- validate --config examples/minimal.toml
scripts/e2e_smoke.sh               # end-to-end smoke (builds erlang-shipment)
cp examples/minimal.toml router.toml
gleam run -- run --config router.toml
```

The config precedence is `--config <path>` > `$VECTUM_CONFIG` > `./router.toml`. Environment variables named by `hmac_secret_env` / `auth_bearer_env` must be present when validating or running a config.

For a local smoke request, run the server and post JSON to `http://127.0.0.1:8080/events/internal`. The compiled CLI supports `vectum run`, `validate`, the read-only `status` / `events list|show` / `deliveries list|show`, `dead list|retry|delete`, `events replay <event-id>` (write; clones the stored event with a new ID and current routes, #32), and `prune [--dry-run]`; during development use `gleam run --` with the same arguments.

Container commands:

```sh
docker build -t vectum:0.1.0 .
docker run --rm -p 8080:8080 -v ./data:/data vectum:0.1.0
```

## Code Conventions & Common Patterns

- Keep modules flat; use snake_case module/function names and PascalCase tagged unions/constructors.
- Prefer pure functions over actor coupling. Return `Result` with typed errors; ingress translates errors to HTTP responses instead of raising.
- Inject boundaries used by tests, such as environment lookup and outbound send functions. Stateful tests use real SQLite actors with `:memory:` databases and local stub closures.
- Treat the Storage actor as the SQLite serialization boundary. Preserve transaction atomicity, the unique `(event_id, destination)` invariant, the `status = 'delivering'` guard, and the claim-token check on mark operations (a late completion from a reaped worker must not overwrite a newer claim). Manual retention prune deletes terminal rows in one transaction (deliveries first, then orphaned events); automatic dispatcher prune uses bounded batch transactions with the same ordering (#80).
- Routing uses exact or `*` event types, dotted paths, and stable destination deduplication. `[[routes.filters]]` combine with AND; `[routes.condition]` groups (`op` = `all` / `any`) express OR / nested conditions (max 4 levels) and cannot coexist with `filters` on the same route. Metadata keys are normalized case-insensitively.
- `[routes.transform]` is declarative (no arbitrary code): fixed pipeline `select` → `drop` → `rename` (move) → `map` (copy) → `set` (static overwrite) → `type` (outgoing event type), applied to Event `data` (Object required for field ops) and Envelope `type` only; `id`/`source`/`time`/`metadata` stay unchanged. Missing rename/map sources are skipped, `Null` values move, rename/map target collisions fail, all paths are object dotted paths (no array indexing). Unknown keys, invalid paths, prefix/duplicate target conflicts, bad types are config errors (not warnings). Same destination across matching routes dedups only when resulting outbound Envelope JSON is identical; otherwise accept rejects `422`. Original Event remains in `events`; transformed body stored per delivery in `deliveries.payload` (nullable, migrated with `ALTER TABLE` on startup) and reused for retries/`dead retry` (#35).
- Outbound requests always include `Content-Type: application/json`, `User-Agent: vectum/0.1.0`, `X-Event-Id`, and `Idempotency-Key` (both IDs match); destination HMAC and Bearer (`Authorization`, via `auth_bearer`/`auth_bearer_env`) headers are optional per-destination settings. Bearer token values must match RFC 6750 `b64token` (config rejects whitespace/control characters without echoing the value); a destination cannot combine Bearer with `hmac_header = "Authorization"` (#79).
- Use `registry` lookups for actor references on every request/tick, and `config_store.current()` for the live config snapshot at request/tick start. FFI belongs in the Erlang `*_ffi.erl` files with a thin Gleam wrapper.
- Read-only ops commands (`status` / `events` / `deliveries`) open SQLite via URI `mode=ro` without running migrate; write commands use the normal migrating store.
- Logs are single-line JSON on stdout. `[log]` TOML configuration is not implemented. A source's configured `path` is its matched receive path; the default is `/events/<name>` when unset. Config changes are applied via SIGHUP hot reload (`config_store.reload`); only `server.host`, `server.port`, and `storage.path` require a restart. Reload failures keep the previous config and log `config_reload_failed`. Never log secret values (`config_reloaded` / `config_reload_failed` include path, counts, and error text only).

## Important Files

- Boot and commands: `src/vectum.gleam`, `src/vectum/app.gleam`, `src/vectum/cli.gleam`.
- HTTP/admission: `src/vectum/ingress.gleam`, `src/vectum/accept.gleam`.
- Domain: `event.gleam`, `transform.gleam`, `filter.gleam`, `route.gleam`, `config.gleam`, `config_store.gleam`, `hmac.gleam`, `bearer.gleam`, `retry.gleam`.
- Persistence/delivery: `storage.gleam`, `replay.gleam`, `dispatcher.gleam`, `delivery.gleam`.
- OTP/runtime: `supervisor.gleam`, `registry.gleam`, `shutdown.gleam`, `metrics.gleam`, `env.gleam`, `clock.gleam`, and the Erlang FFI files.
- Tooling and contracts: `gleam.toml`, `manifest.toml`, `flake.nix`, `Dockerfile`, `.env.example`, `examples/*.toml`, and `.github/workflows/test.yml`.
- Product contract: `README.md` for quickstart/API; `docs/architecture.md`, `docs/decisions.md`, and `docs/spec-compliance.md` for design constraints and intentional gaps.

## Runtime/Tooling Preferences

- Use the Erlang target only. `gleam.toml` requires Gleam `>= 1.18.0`; CI and Docker use Gleam `1.18.1`.
- README/Docker require Erlang/OTP 27+; the Docker runtime is OTP 27, CI uses OTP 29, and Nix derives Erlang from its locked `nixos-unstable` package set.
- Dependencies are Hex packages managed by Gleam; `manifest.toml` is the generated lockfile and should not be hand-edited. `sqlight` brings the `esqlite` NIF and rebar3 build path.
- SQLite development headers/libraries are required (`libsqlite3-dev` in CI); Nix supplies SQLite/OpenSSL, compiler tools, rebar3, and Gleam tooling through `direnv`/`nix develop`.
- There is no npm/pnpm/yarn/cargo workflow, Makefile, or project `justfile`. The Nix shell installs `just`, but no repository commands use it.
- Docker runs as non-root user `vectum`; keep persistent SQLite under writable `/data`. Override `/config/router.toml` with `VECTUM_CONFIG` when deploying a real destination.

## Testing & QA

- Framework: gleeunit, entered through `test/vectum_test.gleam` calling `gleeunit.main()`. There are 22 `*_test.gleam` files (21 test modules plus the runner) with 307 exported `pub fn *_test` tests.
- Run `gleam test` for the full suite; no per-file command, coverage configuration, upload, or minimum coverage gate is documented.
- Pure tests construct `Event`, filters, routes, retry policies, config TOML, HMAC inputs, and CLI values inline. Stateful tests use real `sqlight` `:memory:` connections/actors, injected send closures, process kills, panic closures, and bounded polling helpers.
- Test isolation is explicit because gleeunit has no shared setup/teardown. File-backed cases clean their `tmp/vectum-*` fixtures and SQLite sidecars; read-only tests temporarily chmod a `tmp/vectum-readonly-dir-test` directory/DB to 555/444 and restore permissions. Hot reload tests (`test/reload_test.gleam`) save/restore the live config snapshot and installed signal handler, and clean temp configs/DBs.
- Ingress tests start real Mist listeners on OS-assigned ephemeral localhost ports (port 0) and send raw TCP requests. One delivery test intentionally attempts `127.0.0.1:9`; the suite is mostly local but is not purely in-memory.
- CI (`.github/workflows/test.yml`) provisions OTP 29, Gleam 1.18.1, rebar3, and SQLite headers. The `test` job runs `gleam deps download`, `gleam test`, `gleam build`, example-config `validate` (including `examples/transform.toml`), and `gleam format --check src test`; a separate `e2e-smoke` job runs `scripts/e2e_smoke.sh`.
