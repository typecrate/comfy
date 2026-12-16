# typecrate-comfy — port knowledge

## Source of record

The TypeScript package `packages/underload/comfy/src/server` and the shared
resolver `packages/presource/comfy/src/node/preference-variables.ts`. Every Rust
module header lists the exact origin files; the origin tests under
`src/server/endpoints/workflows/*.test.ts` and `src/server/jobs/*.test.ts` are
the behavioural fixtures this port was written against.

## What is implemented

* **Storage/domain layer** (`src/store/**`): workflow CRUD + search + metadata
  extraction; generation create/list/get/patch/delete; per-file serialization;
  atomic temp-file+rename writes; collision-safe local-timestamp ids (workflow
  folders `YYYYMMDD-HHMMSS`, generation fallbacks `DDHHMMSS`); parent
  `meta.modifiedDate` touches; summary projection; result-asset persistence;
  legacy `data:` migration; `.log` append/read/synthesis; restart
  orphan reconciliation; per-result tags (inline in the generation json, whole-
  set replacement under the record lock), the global tag search and the global
  paginated result list (`src/tags.rs` owns the normalization/validation rules).
* **Preferences** (`src/preferences.rs`): safe profile validation, fail-open
  reads, recursive `{{preference}}` resolution matching the browser resolver.
* **Foundation types** (`src/config.rs`, `src/model.rs`, `src/time.rs`,
  `src/active_runs.rs`): one shared data root + gateway (9000) / cloud (9300) /
  workflows (9350) ports (the TypeScript origin's 5000/5300/5350 +4000 so both
  servers can run concurrently), the GPU-keyed spawner vault slice, the lossless
  JSON models, UTC ISO-millis vs LOCAL id clocks, and the process-local run
  registry.
* **HTTP surface** (`src/workflow_http.rs`, `src/run_http.rs`,
  `src/cloud_http.rs`, `src/media.rs`, `src/prompt/**`): the workflow,
  generation, result, media, preference, cloud and `/run` routes with the
  origin's status/body/header contracts, direct NDJSON streaming and byte ranges.
* **Cloud transport** (`src/cloud/**`, `src/native_tracker.rs`,
  `src/tracking.rs`): the pod registry, one websocket per pod, event demux,
  spawner chains, reliable submission and terminal persistence.
* **Runtime composition** (`src/transport.rs`, `src/server.rs`,
  `src/bin/server.rs`): the three-listener topology, the exact 307 gateway tier,
  CORS/PNA on every listener, one shared runtime, and the runnable CLI.

The crate now serves the complete `/v1/comfy` surface; the original TypeScript
package remains only as the behavioural source of record.

## Running the executable

`src/bin/server.rs` resolves flags + environment with `transport::ListenerConfig`
(default host `0.0.0.0`, ports 9000/9300/9350), builds one `server::Runtime` and
binds all three listeners before composing any router, so ephemeral port `0`
values are real and the gateway's 307 targets always name the bound worker ports.

| Value            | Default                                  | Override                                   |
|------------------|------------------------------------------|--------------------------------------------|
| bind host        | `0.0.0.0`                                | `--host`, `COMFY_HOST`, `HOST`             |
| gateway port     | `9000`                                   | `--port`/`--gateway-port`, `COMFY_GATEWAY_PORT`, `PORT` |
| cloud port       | `9300`                                   | `--cloud-port`, `COMFY_CLOUD_PORT`         |
| workflows port   | `9350`                                   | `--workflows-port`, `COMFY_WORKFLOWS_PORT` |
| database root    | `<repo-parent>/temporary/dump`           | `--database-root`, `COMFY_DATABASE_ROOT`   |
| spawner registry | exported `comfy-dashboard` artifact       | `--vault-path`/`COMFY_VAULT_PATH`, `--vault-json`/`COMFY_VAULT_JSON` |
| spawner override | none                                     | `--spawner-url`, `COMFY_SPAWNER_URL`       |

The default source is the generated `@config/vault` artifact
(`config/vault/generated/comfy-dashboard.json`, written by
`yarn workspace @config/vault export -- --consumer comfy-dashboard`); the
`start` verb runs that export first. The document is the exported snapshot shape
(`{ "vendors": [...] }` with the modal vendor's nested
`comfy_cloud_service_endpoints` slot); the legacy operator
`{ "<GPU>": { "<server>": "<url>" } }` shape is still accepted. It is validated
before any socket binds (schema/package identity, non-empty GPU list, non-empty
chains, absolute http(s) URLs); errors name the GPU/server but never the URL,
and a missing/invalid default artifact is a startup error naming the
regeneration command. No registry is compiled in, because
`COMFY_CLOUD_SERVICE_ENDPOINTS` changes with the deployment. The startup banner
prints the resolved addresses, database root, GPU keys and whether the operator
override is configured. Ctrl-C/SIGTERM shut all listeners down gracefully
(`Shutdown::on_signal`); usage errors exit 2 and configuration/bind/serve errors
exit 1 with one stderr line.

Entry point: `cargo run --bin typecrate-comfy-server -- [OPTIONS]` (or
`yarn workspace @typecrate/comfy start`). The canonical API artifact is copied to
`comfy-server.swagger.yaml` in this package with the listener-port prose changed
to 9000/9300/9350; every other operation, route, payload and schema matches the
TypeScript original EXCEPT the Rust-only extensions that the legacy origin neither
serves nor documents and that were not backported to it:

* the workflow chat route `/v1/comfy/workflows/{id}/chat/{chatboxKey}` and its
  `ChatHistory` / `ChatMessage` / `PutChatRequest` schemas;
* per-image result tags, the global tag search and the global result list:
  `PUT /v1/comfy/workflows/{id}/generate/{generate_id}/result/{index}/tags`
  (whole-set replacement, `[]` clears, terminal generations only),
  `GET /v1/comfy/results/search?tags=a,b` (all workflows, AND on one item,
  case-insensitive, image-only, deterministic order), and
  `GET /v1/comfy/results` (global paginated asset list for the Gallery:
  default all result items including untagged and non-image, optional AND tag
  filter, case-insensitive `q` text filter, exact `type` filter, `limit`
  default 100 max 200, `offset` default 0, `total` before pagination,
  deterministic order matching the tag search; each item carries the shared
  root-relative result-serving `url`), with the
  `UpdateResultTagsRequest` / `UpdateResultTagsResponse` / `TagSearchResponse`
  / `TagSearchResult` / `TagSearchResultItem` / `ResultListResponse` /
  `ResultListItem` / `ResultListItemResult` schemas. Tags are stored inline
  as `result[i].tags` in the generation json (a legacy record without tags
  reads as untagged; nothing is migrated). `src/tags.rs` owns the rules:
  trim, drop empty-after-trim, dedupe case-insensitively keeping the first
  spelling/order, at most 16 tags of at most 64 Unicode scalar characters, no
  control characters, and NO COMMAS - the comma is the search-query/dashboard
  separator, so a stored comma could never be found and is rejected with 400;
* the generation `title` field (`GenerationEntry` create output,
  `UpdateGenerationRequest` patch input, `GenerationSummary` projection);
* the `/run` request `namePrefix` field: the Result Viewer's `Default` label and
  the selected input-workflow label become `<namePrefix>_<DDHHMMSS>`
  server-side, so the request-level prefix exists only in this Rust server. An
  explicit `name` stays the complete id base and a prefix-less request keeps the
  workflow-name/stamp behavior;
* the short generation fallback stamp: generation ids end in the LOCAL
  `DDHHMMSS` (`day hour minute second`, e.g. `Default_06123456`) instead of the
  origin's `YYYYMMDD-HHMMSS`. Workflow folder ids are NOT changed (`timestamp_id`
  still renders `YYYYMMDD-HHMMSS`); `time::generation_timestamp_id` is used only
  by the generation create path. Collision suffixing (`-01`, `-02`, ...) is
  unchanged.

`packages/underload/comfy` remains the behavioural source of record and was not
changed for any of these extensions.

Full package gate, from the repo root:
`yarn workspace @typecrate/comfy verify` (`cargo fmt -- --check`, strict Clippy,
locked tests, release build). The release executable lands at
`.rust/target/release/typecrate-comfy-server` because the repo-root
`.cargo/config.toml` sets `target-dir`.

## Deliberate deviations from the TypeScript runtime

1. **Path traversal is refused at the storage boundary.** The origin passes a
   path parameter straight into `path.join`; ids here must be one safe path
   component (no separators, NUL, control chars, `:` or `.`/`..`). Normal
   timestamp/sanitized ids are unchanged. Transport maps the refusal to 400.
2. **Atomic writes.** Content is written to a hidden same-directory temp file and
   renamed over the destination instead of `fs.writeFile` truncating in place.
   Concurrent readers see a complete old or new document, never a partial one.
   No fsync: the origin never waited for durability.
3. **Collision reservation is lock-scoped + `create_new`.** The origin's
   exists-then-write loop can race two creates onto one name inside a process and
   across processes. Generation file names are reserved with `create_new` under a
   per-directory async lock; workflow folders use `create_dir` (atomic EEXIST).
4. **Per-file locks replace per-path promise chains.** Same FIFO effect, no
   promise-rejection subtleties. Locks are per json/meta/log/asset file, never
   global, never held across network IO. `on_durable` is synchronous so the
   "durable but not yet registered" race window is structural-free.
5. **Bounded concurrent scans.** Workflow meta and generation list sweeps read at
   most 64 files at a time via `buffer_unordered` instead of unbounded
   `Promise.all`, so a large database cannot exhaust file descriptors.
6. **Deterministic list ties.** Sorts remain `modifiedDate`/`createdDate`
   descending; equal stamps break by id descending. The origin's stable sort over
   an unspecified `readdir` order is not reproducible, and a pinned-clock test
   must be.
7. **Invalid stored values are narrowed, not crash.** A generation `status`
   outside the enum reads as `pending`; an invalid `phase` is absent; non-object
   `prompt` is `{}`; malformed result items take contract defaults. All are
   outside the Swagger contract; the read never fails because of them.
8. **Generation id is the reservation base**, not
   `filename.replace('.json','')`. The two agree for every normal name; for a
   name containing `.json` mid-string the origin's id/path pair disagrees with
   itself, which this port does not reproduce.
9. **`status: null` normalizes to `pending`** on a patch (the value the next read
   would produce). Null on non-nullable run fields clears them (the stored `null`
   the origin writes is dropped by its own next read); result/`runRequested`
   nulls are ignored rather than persisted as invalid types.
10. **`WorkflowMeta` responses carry typed members only.** Unknown `meta.json`
    keys are still preserved on disk because the PATCH mutates the parsed object
    in place; the origin's response literals also omit them.
11. **Sanitized-name cap counts code points**, not UTF-16 code units, so a name
    can never be split mid-surrogate and produce an unencodable file name.
12. **JS whitespace fidelity.** `trim`/`\s` use the JavaScript set (U+FEFF is
    whitespace, U+0085 is not); this drives name sanitization, search trimming
    and preference-profile validation.
13. **`generatedTime` is exact ECMAScript `toFixed(1)`.** The origin expression
    is `` `${(elapsedMs / 1000).toFixed(1)}s` ``: `toFixed(1)` rounds the exact
    binary-double value of `ms / 1000` to the nearest tenth, with an exact .05 s
    tie going to the larger tenth. Rust's `{:.1}` rounds ties to even, and an
    integer `(ms + 50) / 100` approximation disagrees for values such as 150 ms
    (the double `0.15` is just below 0.15, and JS prints `0.1s`).
    `time::format_elapsed_millis` (`src/time.rs`) therefore decomposes the
    IEEE-754 double and compares with exact integer arithmetic across the whole
    `u64` millisecond domain. `tests/fixtures/time-to-fixed-1-corpus.tsv` is a
    checked-in oracle generated from the real JS engine (every millisecond
    0..=10 000, the .05 s tie neighbourhood below 50 s, and large values through
    `u64::MAX`), asserted row by row by the `time` unit test.
14. **Base64 decoding is Node-exact and shared.** `src/base64_node.rs`
    (`decode_base64_node`) reproduces `Buffer.from(payload, 'base64')` for every
    legacy `data:` payload path: store migration
    (`store::generation::decode_data_url_payload`), tracker asset capture
    (`tracking.rs`) and the result endpoint's inline fallback (`workflow_http.rs`).
    It accepts both the standard and URL-safe alphabets, ignores every other
    character, treats `=` as an unconditional terminator, emits partial final
    quanta and never fails, so malformed input yields a (possibly empty) byte
    sequence exactly like Node. Only a structurally invalid data URL (no `data:`
    prefix, no comma, no `;base64` marker) or a failed asset write keeps the
    payload inline for the legacy path; the decode itself has no error case.
    `tests/fixtures/base64-node-corpus.tsv`, the checked-in differential corpus
    generated against Node v24, is asserted in full by the module unit test.
15. **Vault data is loaded, never embedded.** The server may not import
    TypeScript, so `config/vault` stays the source of record and the exporter
    writes the runtime document:
    `yarn workspace @config/vault export -- --consumer comfy-dashboard` produces
    `config/vault/generated/comfy-dashboard.json` (git-ignored), and
    `ComfyVault::from_exported_json` reads the modal vendor's nested
    `comfy_cloud_service_endpoints` slot from it. `COMFY_CLOUD_SERVICE_ENDPOINTS`
    changes with the deployment, so no copy is compiled in. The executable loads
    that artifact when no `--vault-path`/`--vault-json`/`COMFY_VAULT_*` is
    supplied, and validates any operator-supplied registry (schema/package
    identity for the exported shape; non-empty GPUs/chains; http(s) URLs) before
    binding. The embedded `typecrate-services` host uses the same artifact and
    warns (empty registry) instead of refusing to start, because it also serves
    unrelated routes.
16. **Structured pod rejections log the response body.** The origin interpolates
    `body.error` into a template string, so ComfyUI's modern validation body
    (`error: { type, message, details, extra_info }`) collapses to
    `[object Object]` in the generation `.log` and `error`. When `error` is not a
    string, the port records `Pod returned HTTP <status>: <compact JSON body>`
    instead; the HTTP relay itself stays verbatim.
17. **Generation logs are served in full.** The origin tail-truncates a `.log`
    larger than 256 KiB with a notice. This is a private/local service and the
    log endpoint is a debugging surface, so the cap is removed: the stored
    trail is returned verbatim at any size.
18. **The 307 redirect tier drains the request body first.** The origin answers
    the collection/cloud redirect from the headers alone. A browser still
    uploading a multi-megabyte body when that 307 arrives can reset the
    connection, which `fetch` reports as `TypeError: Failed to fetch` — the
    large-workflow clone bug. Each redirect handler now reads and discards the
    whole body before responding; the client then replays it to the worker with
    the same method and body, as 307 requires.
19. **Tags live inline in the generation json.** The tagging feature is a
    Rust-only extension, and the tag set is stored as `result[i].tags` so it is
    written atomically with every other generation field and survives restarts
    with no sidecar file. Consequences, all deliberate: the field is omitted
    when empty (historical untagged records keep their exact shape, no
    migration); mutation is TERMINAL-ONLY (`pending`/`processing` -> 409)
    because the tracker's terminal persistence replaces the whole result array
    and would silently erase a mid-run tag write; the write path re-reads under
    the per-record lock and mutates the typed item in place, so a concurrent
    title/result patch can never lose the tags and asset migration (which
    rewrites `url`/`mimeType`/`size` in place) preserves them. The global
    search reads the stored json without reconciliation/migration (a search
    never writes), matches case-insensitively with AND semantics on ONE item,
    skips non-image items, and returns the root-relative result-serving path as
    `result.url` rather than the stored `file:`/`data:`/remote value (never an
    internal filesystem path or a heavy inline payload). Commas are forbidden in
    stored tags because the agreed search-query/UI grammar uses them as the
    separator; the write path answers 400 instead of creating an unsearchable
    tag.
20. **Generation fallback ids use a short `DDHHMMSS` stamp.** The dashboard's
    generation labels were shortened to `<namePrefix>_<DDHHMMSS>` (the local
    day-hour-minute-second stamp); workflow folder ids keep the historical
    `YYYYMMDD-HHMMSS`. `time::timestamp_id` is untouched and still backs the
    workflow timestamps; only `store::generation::create_generation` calls
    `time::generation_timestamp_id`. Collision suffixing still applies, now
    reachable within a day rather than within a second.
21. **Global result list is a read-only projection of generation records.**
    `GET /v1/comfy/results` is the Gallery's global paginated inventory. Items
    are identified by the existing `(workflowId, generationId, resultIndex)`
    tuple; there is no second asset store. The read uses the same tolerant,
    read-only sweep as `GET /v1/comfy/results/search` (missing/corrupt records
    skipped, missing database empty, NO reconciliation, asset migration or any
    write) and the same ordering (`createdDate` descending, then `workflowId`,
    `generationId`, `resultIndex` ascending). Default listing includes every
    result item across every workflow regardless of tags or media kind. Query
    semantics: `tags` is optional (missing/blank/separator-only = no tag
    filter; non-blank = normalized case-insensitive AND on the same item across
    all media kinds); `q` is trimmed and blank = no text filter, matching
    case-insensitive substrings independently against `workflowId`,
    `generationId`, generation `title`, result `nodeId`, each stored result
    tag, and `mimeType`; `type` is optional exact `image`/`video`/`audio`
    (omitted = all; anything else = structured 400); `limit` defaults to 100
    and accepts 1..=200; `offset` defaults to 0 and accepts non-negative
    integers (invalid/zero-limit/over-max = structured 400). `total` counts
    filtered matches before pagination; `limit`/`offset` echo the effective
    page. Each entry reuses the tag-search DTO (`TagSearchResult` /
    `TagSearchResultItem`) and its canonical root-relative result-serving
    `url`; an untagged item emits `"tags": []`. The existing
    `/v1/comfy/results/search` contract is unchanged: required non-blank
    `tags`, image-only results, non-empty tag sets.

## HTTP mapping notes for the transport wave

See `StoreError`'s doc comment: create validation → 400, invalid ids → 400,
missing get/list rows → 404/empty, workflow PATCH failures → 500 (the origin's
catch-all), generation PATCH on a missing/corrupt record → 404, log get on a
missing generation → 404. The Rust-only tag/result routes add: invalid
index/body/tag → 400, unknown generation or out-of-range index → 404,
non-terminal tag mutation → 409, missing/blank/invalid tag-search query → 400,
and invalid result-list `type`/`limit`/`offset` or non-blank invalid `tags` →
structured 400 (blank/missing list query values mean no filter).

## Browser access: HTTPS and mixed content

The TypeScript origin and the standalone `typecrate-comfy-server` are HTTP-only.
The TypeScript origin builds its listeners with `node:http` (`createServer`) and
never calls `https.createServer`; it adds
`Access-Control-Allow-Private-Network: true` on every response for the older
Chrome Private Network Access preflight. The standalone Rust listeners likewise
serve plain HTTP and publish `Access-Control-Expose-Headers: *` on every response,
so a browser can read the media/generation routes' non-CORS-safelisted
`Content-Range` and `Content-Disposition`; their preflight validates and echoes
the requested `Access-Control-Request-Headers` names with `authorization`
explicit (Fetch's `*` wildcard does not cover it) and never emits
`Access-Control-Allow-Credentials` beside the wildcard origin. Only the
`typecrate-services` host has the optional TLS flags below. The dashboard is
published from GitHub Pages, i.e. over HTTPS, while its default API address is
`http://192.168.50.109:9000/v1/comfy`. An HTTPS page fetching that LAN address
is mixed content: Chrome (once Local Network Access is granted) relaxes it for a
private IP literal but still logs the warning, and Firefox/Safari block the
request, which surfaces as `Could not reach server: Failed to fetch`. This is a
browser rule, not a server error, and it is not a Rust regression — the
TypeScript deployment had the same limitation (the dashboard's history contains
one `https://` experiment that was reverted because the service had no TLS
listener).

Supported fixes, in order of preference:

1. **TLS on the host that serves this bridge.** `typecrate-services` supports
   `--tls-cert`/`--tls-key` (also `TYPECRATE_SERVICES_TLS_CERT/KEY`), which
   switch all of its listeners — including the 9000/9300/9350 Comfy ones — to
   HTTPS on the same ports. Point the dashboard at that address with
   `?baseUrl=https://<host>:9000/v1/comfy` (the dashboard build supports the
   override). The certificate must be trusted by the browser; a private address
   needs a locally trusted CA (e.g. `mkcert 192.168.50.109`), and a public HTTPS
   page still needs the browser's local-network permission.
2. **TLS in front of it.** A reverse proxy or tunnel with a trusted certificate
   works too; it must forward `X-Forwarded-Proto: https`. The gateway's 307 tier
   honors it (`transport::forwarded_scheme`), so the workflows/cloud worker hops
   keep `https` instead of downgrading to `http` and tripping mixed content
   again.

The standalone `typecrate-comfy-server` has no TLS flag yet; the services host
is the supported HTTPS deployment. Serving the dashboard itself from an HTTP LAN
origin (for example `vite preview`) is the certificate-free alternative: the
page and the API are then both plain HTTP and the mixed-content rule does not
apply.

## Test fixtures

Integration tests live under `tests/**` and use the repo-root `Temp/` directory
(git-ignored, disposable), per the repository scratch rule; no test uses OS temp.
Each suite owns a subdirectory (`Temp/typecrate-comfy-t5/`, `-t9/`, `-t13/`,
`-t16/`, ...), keyed by pid + a process counter and removed on drop.

`tests/server_composition.rs` and `tests/server_composition_binary.rs` are the
T16 composition suites: the former drives `server::bind_with` on three
ephemeral listeners (redirects, shared state, `/run`, full dashboard flow), the
latter spawns the compiled `typecrate-comfy-server` and checks help/version,
configuration error exit codes, startup banner, real requests and SIGTERM
shutdown.
