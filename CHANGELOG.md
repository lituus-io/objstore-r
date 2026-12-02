# Changelog

## 0.4.3

- Security: every lockfile (crate, Python binding, fuzz) refreshed to url
  2.5.9 (RUSTSEC-2026-0592: `Url::origin()` overflowed the stack on nested
  `blob:` URLs), with form_urlencoded 1.2.3, which url 2.5.9 requires. This
  crate never calls `Url::origin()`; the refresh clears the advisory from the
  lockfiles the PyPI wheels are built from. The crate's own lockfile also
  moves to rustix 1.1.6 (RUSTSEC-2026-0486, unsound; dev-dependencies only), and
  all three replace the yanked pin-project-lite 0.2.17 with 0.2.19.
- `scripts/ci-local.sh` follows CI again: it checks that `Cargo.lock` matches
  the sibling checkout, covers the `mirror` feature combinations and the
  `fuzz_mirror_manifest` target, audits all three lockfiles, and exempts
  `src/join.rs` from the `Arc` rule as the Security workflow does (the gate
  failed locally on every run).
- Workflows use actions/checkout v5 (Node 24).
- Docs: the README's dependency lines name 0.4, not 0.2; `deny.toml` no
  longer describes the crate as proprietary.
- No API or behaviour change.

## 0.4.2

- Security: every lockfile (crate, Python binding, fuzz) refreshed to
  rustls-webpki 0.103.16 and webpki-roots 1.0.11 (RUSTSEC-2026-0382, -0381):
  certificate paths through the distrusted emSign intermediates, whose
  private keys are public, are rejected. This is the TLS stack the `gcs` and
  `http` clients use. The PyPI wheels are built from these lockfiles.
- Builds against uu-graph-r 0.6.1 (the sibling pin moves from v0.6.0).
- The Security workflow fails only on vulnerabilities. Unmaintained and
  unsound advisories and yanked crates are reported as warnings on the run
  instead of failing it.
- No API or behaviour change.

## 0.4.1

- No API or behaviour change from 0.4.0. 0.4.0 reached PyPI but not crates.io:
  CI and the release built against the graph-r sibling pinned at v0.4.1 while
  the lockfile records graph-r 0.6.0, so the release checkout rewrote
  `Cargo.lock` and `cargo publish` refused the dirty tree. The sibling pin is
  now graph-r v0.6.0, so CI tests the graph-r the lockfile names, and CI fails
  when the lockfile does not match the pinned siblings.

## 0.4.0

- **Breaking:** `http::Client<T>` is now `Client<T, P: RequestPolicy =
  Permissive>`. Code that names `Client<T>` or calls `Client::new` compiles
  unchanged and behaves as before, except for the query-body rule below.
  `Error` gains `Policy(PolicyError)` and `NoCredentials`; `PolicyError` is
  new.
- New `policy` module. A `RequestPolicy` sees every request before a token is
  fetched or a byte sent: `check(method, &Url)` on the URL exactly as it will
  be sent, and `check_query(sql)` on the SQL of every BigQuery query job. The
  default `check_query` refuses every query; this crate parses no SQL, so a
  policy that admits queries says which. `Client::with_policy(tokens,
  policy, cfg)` builds a client under a policy; `&P` is a policy whenever `P`
  is.
- `AllowList`: listed method + host + path-template rules (`{name}`
  placeholders match one segment; `{name}:verb` matches a Google custom
  method), over https on the default port, with no
  user-info or fragment. Paths must be normalised: no empty segment or
  trailing slash, no `.`/`..` in any spelling, no encoded `/`, `\`, NUL or
  control bytes; literals match only their exact raw spelling. Redirects stay
  disabled, so a listed endpoint cannot hand a request on.
  `with_loopback_http` (feature `testing`) lets a loopback stub stand in.
- The BigQuery query hook runs under every policy, on `send` and `open`: a
  POST (or any request with a body) to a `jobs.query` (`.../queries`) or
  `jobs.insert` (`.../jobs`, including `/upload/`) endpoint on any host must
  carry exactly one GoogleSQL query, `useLegacySql: false`, with no
  duplicate or aliased keys, no `tableDefinitions` or UDF resources, and no
  load, copy or extract configuration; anything else is
  `PolicyError::UncheckableQuery`, never sent. BigQuery batch requests are
  refused likewise. **This applies under `Permissive` too**: non-query jobs
  and legacy-SQL queries can no longer be sent through `http::Client`.
- Requests carrying a method-override header (`X-HTTP-Method-Override`,
  `X-HTTP-Method`) are refused: the checked method must be the method run.
- `token::MetadataPolicy` (`Allow`, the default, or `Forbid`) and
  `Adc::discover_with(policy)`. Under `Forbid` the metadata server is never
  contacted: without user credentials discovery is `Error::NoCredentials`.
  `Adc::discover()` is unchanged (`Allow`).
- `Adc::from_access_token(secret)`: a caller-supplied token as
  `Adc::Static`; an empty or blank token is `Error::NoCredentials`.
- `token::Metadata::new` honours `GCE_METADATA_HOST` (`host[:port]`), as
  Google's client libraries do.
- New tests: the policy matrix, the query hook and `Forbid` (unit); a stub
  server where only allow-listed requests and accepted queries arrive and a
  decoy metadata server hears nothing under `Forbid` (integration); a
  property test that no method x host x path outside the list passes
  (security); fuzz target `fuzz_policy` (URLs and redirect targets); bench
  `policy_bench` and a release-mode budget test (a check costs under 1 us).

## 0.3.0

- **Breaking, for Rust code that builds `GcsConfig` or `HttpConfig` with a
  struct literal:** `GcsConfig.timeout` is renamed `request_timeout`, and both
  configs gain fields (below). A literal that ends `..Default::default()`
  needs only the rename; code that uses `Default` is unaffected; Python keeps
  accepting `timeout=`.
- Fixed: one total timeout (60 s) covered every GCS request body included, so
  any object larger than 60 s of the link's speed failed on every attempt
  (100 MiB at 1 MiB/s, or 200 MiB over a 20 Mbit/s uplink), and each retry
  restarted from byte 0. Timeouts now bound stalls, not sizes: `GcsConfig`
  gains `connect_timeout` (10 s), `request_timeout` (30 s, small requests and
  the wait for a download's headers; replaces `timeout`), `idle_timeout`
  (60 s without a byte fails a download) and `min_throughput` (64 KiB/s: an
  upload request of `n` bytes may take `request_timeout + n /
  min_throughput`). No timeout covers a whole transfer. Invalid settings are
  refused by `Gcs::new`.
- Fixed: the resumable upload sent the whole body in one `PUT` and resent all
  of it after a failure. Uploads at or above `resumable_threshold` now go in
  `upload_chunk` pieces (8 MiB, a multiple of 256 KiB) with `Content-Range`;
  after a transient failure the session is asked for its committed length
  and only the remainder is sent. An expired session (404/410) restarts once.
  Hostile or broken 308 ranges are `Error::Protocol`, never a loop. The body
  is sliced, never copied.
- Downloads resume: a whole-object read that breaks off asks for the rest
  with `Range` pinned by `ifGenerationMatch`; an object replaced in between is
  the new `Error::Changed` (Python: `ChangedError`), never a splice. The
  object's CRC-32C is now verified for plain reads too, over the assembled
  bytes. Encoded bodies restart from byte 0 instead (bounded).
- The resumable session URL must be on the upload endpoint's own origin
  (previously any `https://` URL was accepted).
- `http::HttpConfig` gains `idle_timeout` (60 s) and `min_throughput`;
  `timeout` and `stream_timeout` now bound the wait for response headers and
  bodies are bounded by the idle timeout between chunks, not by a total.
- Python: `Store.gcs` takes `connect_timeout`, `request_timeout`,
  `idle_timeout`, `min_throughput` and `upload_chunk`; `timeout` is still
  accepted as the old name of `request_timeout`.
- Builds on uu-graph-r 0.4, 0.5 or 0.6 (`>=0.4.0, <0.7`). graph-r 0.6 logs
  a transaction as one checksummed record, so a mirror's committed prefix
  (`committed_len`, `committed_frames_len`) now ends on a transaction
  boundary: a publish that catches another writer mid-append ships whole
  transactions only, never part of one. Nothing in the mirror changed for
  it; tested against 0.4.1, 0.5.1 and 0.6.
- A published base of another format version pulls as graph-r's typed
  refusal instead of the mirror's `Corrupt`: from graph-r 0.4.2 on,
  `Error::Graph(graph_r::Error::Version { found, supported })`. A store
  published by graph-r 0.4 or 0.5 (format 2) and pulled by a build on 0.6
  (format 3) reports `Version { found: 2, supported: 3 }`: rebuild it with
  this release rather than treat it as damage. The reverse (a 0.6
  publication pulled by a build on 0.5) reports `{ found: 3, supported: 2 }`.
- New test: publishing while another handle is mid-append ships whole
  records only, cut at every point of a real append.

## 0.2.4

- Fixed: on Windows, Application Default Credentials were looked for under
  `%HOME%\gcloud` whenever `HOME` was set -- which OpenSSH, Git Bash and MSYS
  all do -- instead of `%APPDATA%\gcloud`, where `gcloud auth
  application-default login` writes them. The lookup missed the file and fell
  through to the metadata server: on a GCE VM it silently authenticated as the
  VM's own service account, and elsewhere it failed. The well-known file is now
  found in `CLOUDSDK_CONFIG` when set, else `%APPDATA%\gcloud` on Windows and
  `$HOME/.config/gcloud` elsewhere; `HOME` is never consulted on Windows, and an
  empty variable counts as unset.
- Builds on uu-graph-r 0.4 or 0.5 (`>=0.4.0, <0.6`). graph-r 0.5 takes a
  store's writer lock per commit instead of for a writable handle's life, so
  `Mirror::pull_into` into a directory a writer has open is no longer refused
  outright: it is serialised against that writer's commits, and the writer's
  next commit builds on the pulled state. A held lock still refuses the pull
  with `graph_r::Error::Locked`. Tested against both minor lines.

## 0.2.3

- Opt-in content encoding (feature `gzip`, flate2 on the pure-Rust
  miniz_oxide backend): `ObjectStore::put_encoded` stores a body
  gzip-compressed and records the encoding — on GCS as the object's
  `contentEncoding`, on `LocalDir` in a sidecar tree no key can name, in `Mem`
  beside the bytes. `get` decodes once into the returned `Bytes`; plain writes
  are byte-for-byte unchanged.
- GCS reads ask for the stored bytes (`Accept-Encoding: gzip`, only in a build
  that can decode them), verify them against the object's CRC-32C from
  `x-goog-hash` before decoding, then inflate them once.
- `get_range` of an encoded object is `Error::EncodedRange`, never compressed
  bytes. An unknown encoding is `Error::UnsupportedEncoding`.
- Decompression bombs: decoding stops at `MAX_INFLATED_BYTES` (1 GiB),
  adjustable per store with `with_max_inflated` (`Error::TooLarge`); a
  truncated or damaged stream is `Error::Corrupt`.
- `ObjectStore::stat` / `list_stat` return `Stat { meta, content_encoding }`;
  defaulted trait methods, so other implementations keep compiling.
- `mirror`: `Mirror::encode_bases` publishes immutable bases compressed; log
  segments and `HEAD` stay plain, and replicas need no setting. A realistic
  5,000-page store published 19.4% of the bytes.
- `fenced::put_immutable_encoded`.
- Python: `put(..., content_encoding="gzip")`, `Meta.content_encoding`,
  `EncodedRangeError`, `UnsupportedEncodingError`, `MAX_INFLATED_BYTES`, and a
  `max_inflated=` keyword on `Store.memory`, `Store.local` and `Store.gcs`.
- New fuzz target `fuzz_encoding`; the GCS wire fuzz target also covers the
  encoding fields and `x-goog-hash`.

## 0.2.2

- Release: the semver check compares against the published crate on
  crates.io; 0.2.1's check could not resolve the graph-r path dependency in
  its git baseline, so 0.2.1 reached crates.io only. 0.2.2 is the same code
  and lockfiles, released to every channel.

## 0.2.1

- Security: every lockfile (crate, Python binding, fuzz) refreshed to
  patched releases, among them rustls 0.23.46 (RUSTSEC-2026-0346, -0347,
  -0348, -0349) and the earlier rustls and quinn-proto fixes
  (RUSTSEC-2026-0285, -0338 to -0342). The PyPI wheels are built from these.
- The Security workflow audits all three lockfiles, not only the crate's.
- Builds against uu-graph-r 0.4.1.

## 0.2.0

- Published as **uu-objstore-r** on crates.io (the library is still
  `objstore_r`).
- Feature `mirror` (`objstore_r::mirror`, formerly the graph-r-mirror crate):
  sync a graph-r store with an object store.
- Builds on graph-r's core (atomic files, locks, clock, xxh3).
- `fenced`: the single-writer publish protocol (`put_immutable`, `cas`,
  `fetch_verified`, sealed records), shared by graph-r-mirror and
  link-r-objstore; `Error::{Fenced, Corrupt}`.
- `transport::ApiError` and `Response::api_error`: Google error envelopes
  (reason, message, code) for every client of the stack.
- `sse::SseDecoder` (from crab-llm), `join::{join_all, spin_on}` (from
  crab-core), and a public `net` policy (`is_retriable_status`, `backoff`,
  `retry_after` in both forms).
- `testing`: `unique`, `clean`, `live_bucket`, `emulator_bucket`, and a 9 MiB
  resumable-upload case in the conformance suite.

- `transport::Transport` / `BodyStream`: a dependency-free GAT seam for
  authorised HTTPS calls to Google REST APIs beyond Cloud Storage (Vertex AI,
  BigQuery). `send` returns the whole bounded body; `open` streams chunks, and
  dropping the stream cancels the request. Per-request `Retry` policy
  (`Transient`, `Throttled` for non-idempotent calls, `Never`);
  `Response::error_for_status` maps statuses to the crate's typed errors.
- `http::Client<T: TokenProvider>` (new feature `http`): the reqwest/rustls
  implementation — HTTPS only (loopback `http` for tests), redirects refused,
  bounded bodies (zero-copy for single-chunk responses), bearer and
  quota-project headers, jittered backoff honouring `Retry-After` (capped at
  30 s). Caller-supplied `authorization` headers are refused.
- Feature `gcs` now implies `http`; the `token` module is available with
  `http` alone. GCS behaviour is unchanged: its retry, backoff and error
  mapping moved to a shared internal module used by both clients.
- `key::encode_component` (also re-exported from `transport`) is public and
  no longer feature-gated.
- `transport::Method::Patch` and `Request::patch_json` (retried only when the
  server provably did not start the work; pair with an `If-Match` header).
- `http::block_on` (new feature `blocking`): drive the transport from a
  synchronous `main` on a single-threaded runtime, so command-line tools need
  no async runtime dependency of their own.

## 0.1.0 — unreleased

First release.

- `ObjectStore` GAT trait with generation preconditions (`Cond::None`,
  `CreateOnly`, `IfGeneration`), zero-copy `Bytes` bodies, ranged reads,
  sorted listing.
- Portable key grammar (`Key::parse`), validated before any I/O.
- Backends: `Mem` (fault injection), `LocalDir` (atomic rename, fsync,
  mtime generations, cross-process CAS, symlink containment), `Gcs` (feature
  `gcs`: JSON API, resumable uploads, retries with jittered backoff, lost-
  response resolution, size caps, no redirects, TLS-only outside loopback).
- Token providers: `Static`, `Metadata`, `GcloudUser`, `Adc::discover`.
- `testing::conformance` suite (feature `testing`).
- `Mem::inject_after` / `Fault::Pass` / `clear_faults` for step-targeted
  crash tests.
- Python bindings: **uu-objstore-r** (`import objstore_r`, abi3 wheel for
  Python ≥ 3.12). One `Store` class over memory, local-directory and GCS
  backends (ADC, token or anonymous), compare-and-swap writes, ranged and
  concurrent reads, zero-copy `Blob` buffers, typed exceptions, GIL
  released on every call; tested on memory, local directory, fake-gcs-server
  and a live bucket. Release workflow builds and publishes the wheels.
