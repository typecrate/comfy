# typecrate-comfy

Rust-native ComfyUI workflow/generation control plane — the `/v1/comfy` server
ported from `packages/underload/comfy/src/server`, with no TypeScript runtime in
the served path.

The crate now ships the real executable: one process serves the gateway (9000),
the cloud worker (9300) and the workflows collection worker (9350) over one
shared store, pod registry and run service. Those defaults are the TypeScript
origin's ports (5000/5300/5350) offset by +4000 so both servers can run
concurrently; the 9xxx series also avoids 6000, which browsers refuse as an X11
port. The canonical API artifact `comfy-server.swagger.yaml` tracks the one in
`packages/underload/comfy/src/server/comfy-server.swagger.yaml`; every
operation, route, payload and schema matches except the listener-port prose
(9000/9300/9350) and the Rust-only extensions that the legacy TypeScript origin
neither serves nor documents: the workflow chat route
(`/v1/comfy/workflows/{id}/chat/{chatboxKey}`), per-image result tags
(`PUT .../result/{index}/tags`) with the global tag search
(`GET /v1/comfy/results/search?tags=a,b`) and the global paginated result list
(`GET /v1/comfy/results`), the generation `title` field, the
`/run` request `namePrefix` field, and the short LOCAL `DDHHMMSS` generation
fallback stamp (workflow folder ids keep `YYYYMMDD-HHMMSS`). See
`knowledge.md`, "Deliberate deviations". The dashboard targets this gateway on
9000.

`packages/typecrate/comfy/endpoint/comfy/comfy-route.rs` is the same server's
discovered bridge into `typecrate-services`: the services process mounts the three
routers on the same 9000/9300/9350 listeners and shares one runtime per
`AppState.database_root`, so `yarn start-rust` serves Comfy without a second
executable.

## Run

```sh
# from the repo root
yarn workspace @typecrate/comfy start

# or with explicit flags
cargo run --bin typecrate-comfy-server -- \
    --host 0.0.0.0 --gateway-port 9000 --cloud-port 9300 --workflows-port 9350
```

Defaults:

| Listener  | Port | Serves                                                       |
|-----------|------|--------------------------------------------------------------|
| gateway   | 9000 | workflow items, generations/results/logs, media, preferences, `POST .../run` and the exact 307 tier for the two collection groups |
| cloud     | 9300 | `GET`/`POST /v1/comfy/cloud`, `POST /v1/comfy/cloud/prompt`   |
| workflows | 9350 | `GET`/`POST /v1/comfy/workflows`                              |

* Bind host: `0.0.0.0` (`--host` / `COMFY_HOST` / `HOST`).
* Ports: `--port` or `--gateway-port` (`COMFY_GATEWAY_PORT` / `PORT`),
  `--cloud-port` (`COMFY_CLOUD_PORT`), `--workflows-port`
  (`COMFY_WORKFLOWS_PORT`). Port `0` lets the OS assign one; the startup banner
  prints the actual addresses and the gateway redirects use those resolved ports.
* Database root: `<repo-parent>/temporary/dump` (`--database-root` /
  `COMFY_DATABASE_ROOT`), the same boundary the TypeScript service used. The
  layout below it is unchanged (`comfy-workflows/**`, `preferences/variables/*`).
* Spawner registry: loaded at startup from
  `config/vault/generated/comfy-dashboard.json`, the artifact written by
  `yarn workspace @config/vault export -- --consumer comfy-dashboard`
  (`yarn workspace @typecrate/comfy start` runs that export first). Nothing is
  compiled in: `COMFY_CLOUD_SERVICE_ENDPOINTS` changes with the deployment.
  Override with `--vault-path <file>` / `COMFY_VAULT_PATH` or
  `--vault-json '<json>'` / `COMFY_VAULT_JSON` (the exported snapshot shape and
  the legacy `{ "<GPU>": { "<server>": "<url>" } }` shape are both accepted);
  malformed registries fail loudly without echoing URLs.
* HTTPS: this standalone binary is HTTP-only. The same routes are served over
  HTTPS by the `typecrate-services` host (`--tls-cert` / `--tls-key`), and the
  dashboard can pin that endpoint with `?baseUrl=https://<host>:9000/v1/comfy`
  (see `knowledge.md`, "Browser access: HTTPS and mixed content").
* Operator spawner override: `--spawner-url <http(s) url>` / `COMFY_SPAWNER_URL`
  (the origin's `variables.spawnerUrl`).
* `--help` / `-h`, `--version` / `-V`.
* Ctrl-C / SIGTERM stop all three listeners gracefully (exit code 0). Usage
  errors exit 2; configuration/bind/serve errors exit 1 with one stderr line.

## Layout

```
Cargo.toml                    standalone Cargo workspace (no root-workspace member)
comfy-server.swagger.yaml     canonical artifact minus port prose (9000/9300/9350) and the Rust-only chat/tags/title/namePrefix/short-stamp additions
src/lib.rs                    crate root: modules + version handshake
src/config.rs                 data root, gateway/worker ports, spawner vault slice
src/model.rs                  JSON contract (workflow meta/document, generation records)
src/time.rs                   UTC ISO-millis timestamps + LOCAL workflow YYYYMMDD-HHMMSS / generation DDHHMMSS ids
src/tags.rs                   per-result tag normalization/validation (Rust-only capture/search rules)
src/store/mod.rs              ComfyStore, path safety, per-file locks, atomic writes
src/store/workflow.rs         workflow CRUD, search, metadata extraction
src/store/generation.rs       generation CRUD, tags, tag search, global result list, assets, migration, logs, reconciliation
src/preferences.rs            {{preference}} profile reads + resolver
src/active_runs.rs            process-local active-run registry
src/prompt/**                 workflow -> ComfyUI API-prompt assembly
src/media.rs                  static media mount with byte ranges
src/workflow_http.rs          workflow/generation/result/media/preference routes + tag routes
src/cloud/**                  pod registry, websocket demux, spawner, submission
src/cloud_http.rs             cloud worker routes
src/run.rs                    run orchestrator (validation, placement, tracking)
src/run_http.rs               POST /v1/comfy/workflows/{id}/run
src/tracking.rs               generation event tracking + terminal persistence
src/native_tracker.rs         production RunTracker adapter
src/transport.rs              three-listener bind/serve, CORS/PNA + expose wildcard, 307 tier
src/server.rs                 one runtime + production router composition
src/bin/server.rs             CLI: flags/env -> config -> bind -> banner -> serve
tests/**                      integration suites over real ephemeral listeners
```

Storage layout (unchanged, and load-bearing for the dashboard + media mount):

```
<database-root>/comfy-workflows/<workflowId>/
  workflow.json                     ComfyUI document (lossless)
  meta.json                         dashboard metadata
  generation/<generateId>.json      generation record (per-result `tags` ride inline)
  generation/<generateId>.log       timestamped event trail
  generation/<generateId>/<i>.<ext> result media payloads (`file:` urls)
<database-root>/preferences/variables/<profile>.json
```

## Commands

```sh
# regenerate the spawner registry the server loads
yarn workspace @config/vault export -- --consumer comfy-dashboard

# full gate: fmt check + strict clippy + locked tests + release build
yarn workspace @typecrate/comfy verify

# the individual steps
cargo fmt -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
cargo check --all-targets --locked
cargo build --release --locked --bin typecrate-comfy-server
```

The release executable is `.rust/target/release/typecrate-comfy-server` (the
repo-root `.cargo/config.toml` sets `target-dir`).

`tests/server_composition*.rs` drive the real `server::bind`/serve path on
ephemeral ports, including the full dashboard flow and a compiled-binary
startup/request/SIGTERM smoke. Scratch data stays under the repo-root `Temp/`
directory, never OS temp.

Behavioural parity decisions and deliberate deviations are recorded in
`knowledge.md`; the TypeScript sources of record are cited in each module header.
