# uc-mcp-proxy

MCP stdio-to-Streamable-HTTP proxy with Databricks OAuth.

## Commands

- `uv sync` — install all dependencies (including dev)
- `make test` / `make test-unit` — run unit tests only (default, what CI runs)
- `make test-cov` — unit tests with coverage
- `make test-integration` — run integration tests only (**fires real Databricks auth, can open a browser**)
- `make test-all` — run unit + integration
- `make check` — ruff lint + ruff format-check + mypy
- `make fmt` — auto-format and fix lint
- `uv build` — build sdist + wheel into `dist/`

## Test policy

Integration tests intentionally exercise the real preflight auth flow,
including `databricks auth login` (which pops a browser). They must never
run in CI and should not be the default target. `make test` runs unit
tests only to match CI.

Two things the suite quietly depends on:

- **Every test file must declare `pytestmark`.** `make test` is `pytest -m unit`,
  and an unmarked test is *silently deselected* — no warning, and
  `--strict-markers` only validates markers that are present. A new file with no
  marker makes "tests green" mean nothing. The deselected count is an assertion:
  it should stay at 8.
- **`--tb=short` in `addopts` is load-bearing, not cosmetic.** A long traceback
  from inside `exchange_pat` would dump its locals, which include a live PAT.

## Architecture

Package in `src/uc_mcp_proxy/`:

- `__main__.py` — CLI entry point, `DatabricksAuth` (httpx auth flow), `bridge()` (bidirectional stdio↔HTTP stream copy), `run()` (async main)
- `auth.py` — credential preflight, auto-login, auth-type-specific remediation
- `errors.py` — HTTP error diagnosis and reporting from the remote server
- `token_exchange.py` — RFC 8693 exchange of a PAT for an app-scoped OAuth token
- `app_discovery.py` — App-host / classic-PAT detection and lookup of an app's `oauth2_app_client_id` + scopes from workspace metadata (drives auto-exchange)
- `_compat.py` — MCP SDK major-version shim (see below)
- `__init__.py` — re-exports `DatabricksAuth`

The proxy bridges an MCP stdio transport to a remote Streamable HTTP MCP server, injecting Databricks OAuth tokens on every request via `DatabricksAuth`.

### SDK compatibility

Both MCP SDK 1.x and 2.x are supported. 2.0 changed three things the proxy
depends on: the HTTP client library (`httpx` → `httpx2`), the
`streamable_http_client` yield (dropped the third `get_session_id` element),
and `SessionMessage.message` (no longer wrapped in a `JSONRPCMessage` root
model).

The supported dependency ranges are deliberately bounded: `mcp>=1.24,<3`
matches the API floor and SDK majors exercised by the compatibility shim, while
`httpx>=0.28,<0.29` and `httpx2>=2.5,<3` prevent untested HTTP-client releases
from silently changing the retry ordering or redirect-extension behavior. The
SDK-major CI matrix runs the same retry-invariant tests against the HTTP module
actually selected by each installed MCP major.

`_compat.py` resolves the HTTP library by reading it back off
`mcp.client.streamable_http` rather than importing a guessed name — both
libraries install side by side, so `try: import httpx2` would hand an SDK 1.x
transport a client built from a library that SDK never imported. Because the
proxy owns the client it passes to the transport, that mismatch would surface
as a type error deep in the SDK's request path rather than at import time.

Import `httpx` from `_compat` (tests: from `tests/support.py`) for anything
that crosses the SDK boundary — the client handed to `streamable_http_client`,
and every request, response and transport object the SDK's hooks will see.

Code that owns a client end-to-end and never passes it to the SDK may import
`httpx` directly; `token_exchange.py` does this deliberately, since its RFC
8693 call to the token endpoint is the proxy's own HTTP request and has
nothing to do with which library the SDK bound.

### Error handling

The proxy owns the `httpx.AsyncClient` it hands to the MCP SDK, so that client's
event hooks are the only place that sees every response on both transport
paths. This matters because the paths fail in opposite ways: the SDK's GET SSE
loop swallows failures into `logger.debug` and reconnects, so no exception ever
escapes it, while the POST path raises from inside a `tg.start_soon` task, which
surfaces as a traceback rather than a diagnosis.

Failures are classified by *session role*, not HTTP verb — `follow_redirects=True`
means httpx rewrites POST to GET on 3xx, so the verb no longer describes what the
request was for. `stamp_role` records the role on the way out.

> The proxy exits when the server refuses a request it actually needed to make.
> It warns and keeps going when the server refuses a background stream.

**Who follows redirects depends on the SDK version.** Up to mcp 1.29 and 2.0.x,
httpx follows them under the client's `follow_redirects=True`, a 3xx is only a
hop, and the POST-to-GET rewrite above is real. From mcp 1.30 on, and in 2.x
after 2.0.0, the SDK sends every request with following off and follows a
redirect only while it stays on the same origin and keeps the method. It hands
any other redirect back as the final answer: 1.30 raises it from a task group
(a traceback), and 2.x turns it into a JSON-RPC error. Neither gives a
diagnosis; both log a WARNING naming the location *unscrubbed*, which reaches
stderr through `logging.lastResort` because the proxy configures no logging.
`unfollowed_redirect` picks out those 3xx responses so `_report` diagnoses them
like a refusal, and `run()` installs a filter that drops the SDK's "not
followed" warning. The filter matches the SDK's wording, so it fails open: if
the SDK rephrases the warning, the unscrubbed line comes back.

Three details in there are easy to get wrong:

- **The printed location is the *decoded* path.** `httpx.URL` percent-encodes,
  and in encoded form an invisible separator is `%E2%80%8B`, which survives the
  `Cc`/`Cf` strip and splits a credential just as the raw character would.
- **The SDK's redirect budget is invisible on a single response.** The hop
  count travels in the request's extensions. The proxy's client pins
  `max_redirects` to the constant that count is checked against.
- **A same-host https→http hop must never be answered with "pass it as
  --url".** That advice puts the credential on the wire in cleartext. Suggest
  the https form instead.

**mcp 2.x on anyio ≥ 4.16 adds a teardown echo.** anyio 4.16 wakes a sender
blocked on a stream that gets closed, raising `ClosedResourceError`. mcp 2.x
answers a failed POST by sending a JSON-RPC error into its read stream, and its
`post_writer` closes that stream on exit. So after a failure the hook has
already diagnosed, the in-flight POST task raises out of the SDK's task group.
`is_only_diagnosed_errors` accepts that leaf, and only behind the `diagnosed`
check. A client hang-up with a request in flight does not reach it, because the
SDK cancels the POST first; a test pins that.

The follow decision itself asks the SDK's own `next_request_within_origin`
(`_compat.sdk_redirect_follower`), so the two rules cannot drift. It has to
rebuild the redirect target itself, because httpx runs response hooks *before*
it sets `response.next_request`. The redirect tests are split by
`SDK_FOLLOWS_REDIRECTS`: each SDK shape skips the other's, and CI runs both.

Neither hook may raise: httpx re-raises whatever a response hook throws into the
SDK task that made the request, which is the exact traceback path this design
removes. Cancellation is the deliberate exception and must propagate.

### The armed/disarmed retry contract

`DatabricksAuth` can re-mint a credential and retry a 401 once. That only works
because of an httpx ordering fact: **response event hooks run strictly before
the auth flow is handed the response.** Left alone, the reporter would reach the
first 401 first and `_abort()` the process before the retry was ever dispatched,
so the retry would be present, correct, and dead.

The auth layer therefore marks the request via `arm_retry(request, armed=...)`,
and `_report` suppresses an armed 401 instead of diagnosing it. The keys are
mechanical — a bool plus a proxy-authored remediation string — so `errors.py`
never learns what a token exchange is and the machinery is reusable.

Two rules that are easy to break and hard to notice:

- **Re-yield the original request, never `response.request`.** httpx copies
  `extensions` per redirect hop rather than sharing them, so disarming the hop's
  snapshot writes into a dict that is then discarded. Both 401s get suppressed
  and the proxy hangs with no output at all — strictly worse than the crash.
- **Suppression returns before `reported.add`.** A suppressed 401 must not
  consume the `(role, status)` dedup slot, or the retry's own 401 is silently
  swallowed.

`HttpErrorReporter` has a second entrance, `report_fatal`, for a proxy-side
failure that has no server response behind it. It obeys the same `shutting_down`
guard as `_report` — the teardown DELETE goes out through the auth flow, so a
session that outlived its token can reach it on the way out, and a clean
multi-hour session must not exit non-zero over a refresh it never needed. The
backstop in `run()` reads `reporter.diagnosed`, not `reporter.reported`, because
only the response hook can populate the latter.

> Failures that reach the user through `report_fatal` are the *only* signal on
> the GET SSE path: the SDK swallows the raised exception and reconnects.

### Printing server-controlled text

`scrub_body` normalizes **before** it redacts, and that order is the opposite of
the intuitive one. Normalizing deletes characters, so redacting first lets a
server hide a credential from `str.replace` by echoing it with one byte inserted
— and then the strip removes that byte and reassembles the secret verbatim on
its way to stderr. Both the haystack and each needle go through `_normalize`, so
they cannot drift.

Inside `_normalize` the order matters again, and the other way round: **strip
invisible characters first, collapse whitespace last.** Collapsing first lets a
later deletion re-join the spaces either side of it and re-create a run the
collapse had already flattened. The redactor's pattern is `\s?` rather than
`\s*` precisely because no run longer than one can exist — and when that
stopped being true, a server-chosen `mcp-session-id` containing spaces drove the
match into catastrophic backtracking: 5.8 seconds at nine spaces, growing ~3.5×
per space, on the thread that also runs the abort path.

**Redaction is bounded defence, not a guarantee — say so before hardening it
further.** It protects against a server that *echoes back* what it was sent,
which is a cooperative mistake. It cannot protect against a hostile server:
anything able to echo a credential already holds that credential. The controls
that actually contain one are the controls that stop it being sent — the `pat`
carve-out on `X-Forwarded-Access-Token`, the cross-origin guard, and the HTTPS
floor on the token endpoint. Four review rounds went into this function and each
fix introduced a new hole; the honest limit is now written into its docstring.

**Redact by span, never by sequential replacement.** `mcp-session-id` is chosen
by the server, bounded by nothing, and used as a redaction needle. Replacing
secrets one at a time lets each rewrite the string the next one searches, so a
server that overlaps the real credential by a single character destroys its
match and leaves the rest in the clear. Spans are located against the original
text and spliced once, which makes the result order-independent. Applying the
longest secret first is *not* a substitute — that was the previous fix, and it
is what made the attack work.

**Truncation is the recurring hazard.** Nothing may cut between the read and
`scrub_body`, because a cut severs a secret and the surviving half matches
nothing. That bug shipped twice — once as an 8 KiB redaction window, once as a
byte slice after the read loop. The read caps themselves still land wherever
they land, so `scrub_body` finishes by sweeping a trailing partial secret off
the end; reading further is not a fix, since the next cap has the same edge.

The stripped character set is derived from Unicode categories (`Cc` + `Cf`), not
enumerated. An enumerated list was wrong twice: stripping the escapes that move
a cursor is not enough, because the *invisible* formatting characters — soft
hyphen, word joiner, the bidi controls, the tag block — let a server sit one
between every character of a credential, defeating an exact-match redactor while
still rendering as the bare secret to whoever reads the log.

Three more things are easy to miss:

- **The reason phrase needs the secret list, not just the escape strip.** It is
  server-authored, it is interpolated into every headline, and a server that
  answers `403 Forbidden token=<what it just received>` needs no padding and no
  positioning to print a credential in full on the line directly above a body
  that was correctly redacted.

- **The body snippet is not the only remote-controlled text.** The status line's
  reason phrase is equally server-authored — h11's grammar rejects only NUL and
  whitespace, so ESC survives — and it is interpolated into every headline.
  `scrub_reason` exists so the escape defense cannot simply be walked around.
- **Credential headers outlive their origin unless something stops them.**
  httpx pops `Authorization` on a cross-origin redirect but knows nothing about
  `X-Forwarded-Access-Token` or `mcp-session-id`, so a single 302 would hand a
  live credential to a foreign host *with the real credential already stripped*.
  `guard_forwarded_token` is a request hook rather than a check in
  `_apply_headers` because the auth flow runs once per attempt while redirects
  are rebuilt beneath it — only a hook sees every hop.
- **That guard fails closed; `stamp_role` fails open.** Both are wrapped in a
  blanket `suppress`, because neither may raise. But the guard pops the headers
  *first* and puts them back only once the origin is confirmed, so a failure
  mid-check leaves them off. Failing open loses a label in one case and leaks a
  credential in the other.

## Testing

Tests live in `tests/` with two marker categories:

- `unit` — pure unit tests, no external dependencies, fast
- `integration` — full proxy flow tests with mocked transports

All new code must have unit tests. Maintain ≥75% coverage (`fail_under = 75` in pyproject.toml).

## Code Style

- Use `from __future__ import annotations` in all modules
- Type hints on all public functions
- Keep imports sorted: stdlib → third-party → local
