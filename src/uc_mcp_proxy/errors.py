"""Diagnosis and reporting of HTTP errors from the remote MCP server.

The proxy owns the ``httpx.AsyncClient`` it hands to the MCP SDK, so that
client's event hooks are the only place that sees every response on both
transport paths. That matters because the two paths fail in opposite ways:
the SDK's GET SSE loop swallows failures into ``logger.debug`` and reconnects,
so no exception ever escapes it, while the POST path raises from inside a
``tg.start_soon`` task, which surfaces as a traceback rather than a diagnosis.

Neither hook may raise. httpx re-raises whatever a response hook throws
directly into the SDK task that made the request -- which is precisely the
traceback path this module exists to remove. Cancellation is the deliberate
exception: it must propagate, so the guards catch ``Exception``, never
``BaseException``.

Failures are classified by *session role*, not by HTTP verb. The proxy sets
``follow_redirects=True``, and httpx rewrites POST to GET on 301/302/303, so
by the time a response hook runs the verb may no longer describe what the
request was for. ``stamp_role`` records the role on the way out instead.

Newer SDKs (mcp 1.30+, and 2.x after 2.0.0) no longer let httpx follow
redirects at all: they follow one themselves only while it stays on the
endpoint's origin and keeps the method, and hand any other redirect back as the
final response. A 3xx is then a failure that never reaches the ``>= 400`` path,
so ``unfollowed_redirect`` picks those out for diagnosis. On older SDKs it
answers None for everything and httpx follows as before.
"""

from __future__ import annotations

import contextlib
import dataclasses
import functools
import logging
import re
import sys
import unicodedata
from collections.abc import Sequence
from types import SimpleNamespace

import anyio

from uc_mcp_proxy import _compat
from uc_mcp_proxy._compat import httpx


class ProxyFatalError(Exception):
    """A proxy-side failure that has already been diagnosed to stderr.

    Raised only after the diagnosis has been emitted, so the backstop in
    ``__main__`` may swallow it: re-raising would print a traceback whose only
    new information is a line number.

    Derives from ``Exception``, never ``BaseException``, and that choice is
    load-bearing in two places inside the MCP SDK. ``_handle_get_stream``
    catches ``except Exception`` and reconnects, so a failure on the background
    stream stays non-fatal; ``terminate_session`` catches ``except Exception``
    so a failure during teardown cannot turn a clean shutdown into a crash. A
    ``BaseException`` here would slip past both and invert the request-vs-stream
    fatality rule this module exists to encode.
    """


_BODY_SNIPPET_LIMIT = 500
#: Reason phrases are a handful of words; h11 would allow 16 KiB of them.
_REASON_LIMIT = 80
#: Cap on a redirect location printed in a headline. Applied after scrubbing,
#: never before, for the reason ``scrub_body`` gives.
_LOCATION_LIMIT = 200
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
#: The proxy's client sets this explicitly, so the budget the SDK enforces
#: (``client.max_redirects``) and the one ``unfollowed_redirect`` counts
#: against cannot differ. httpx's own default.
MAX_REDIRECTS = 20
_HOPS_KEY = "uc_mcp_redirect_hops"
_BODY_READ_TIMEOUT = 5.0
_ROLE_KEY = "uc_mcp_role"
#: The origin of the first hop, so a redirect that leaves it can be detected.
_ORIGIN_KEY = "uc_mcp_origin"

#: Set on a request whose 401 the auth layer will retry. Mechanical on purpose:
#: this module never learns *why* a retry is pending, only that one is, so the
#: same machinery serves any future credential-refresh path.
_RETRY_KEY = "uc_mcp_retry_armed"
#: Proxy-authored remediation text for a 401/403 on this request. Authored here
#: in the proxy, never by the server, so it needs no scrubbing.
_REMEDIATION_KEY = "uc_mcp_remediation"

#: JSON-RPC requests and notifications. The channel the user's tool calls ride
#: on -- a refusal here is fatal.
ROLE_REQUEST = "request"
#: The background server-to-client notification stream. The SDK reconnects a
#: bounded number of times, so a refusal here is reported but not fatal.
ROLE_STREAM = "stream"
#: Session termination on close. Never reported: the user did not ask for it,
#: and a server that refuses it has not harmed a session that already ended.
ROLE_TEARDOWN = "teardown"

_METHOD_ROLES = {
    "POST": ROLE_REQUEST,
    "GET": ROLE_STREAM,
    "DELETE": ROLE_TEARDOWN,
}

# Request headers whose values must never reach stderr, even echoed back
# inside a server error body.
_SECRET_HEADERS = ("X-Forwarded-Access-Token", "mcp-session-id")

#: What a redacted secret is replaced with.
_REDACTED = "<redacted>"

#: Cap on how much of a remote body is buffered before it is scrubbed. The
#: snippet the user sees is only ``_BODY_SNIPPET_LIMIT``; this bounds what the
#: proxy holds in memory to get there, so a server cannot make it buffer
#: gigabytes to produce a few hundred characters.
_MAX_SNIPPET_BYTES = 64 * 1024

#: Above this, a secret is matched literally rather than as an interleaved
#: pattern. A server picks the length of ``mcp-session-id``, so the cost has to
#: be bounded somewhere -- but the bound sits far above any credential this
#: proxy handles. An OIDC JWT runs several hundred characters (an RS256
#: signature alone is 342 base64url characters), and a token that fell through
#: to exact matching would lose separator tolerance entirely.
_MAX_PATTERN_CHARS = 4096

#: Shortest surviving fragment of a severed secret still worth redacting.
#: Below this the fragment carries little and false positives would start
#: mangling ordinary text at the tail of a snippet.
_MIN_PARTIAL_SECRET = 4


@functools.lru_cache(maxsize=1)
def _control_chars() -> dict[int, None]:
    """Every character deleted from remote-controlled text before it is printed.

    Derived from Unicode categories rather than enumerated by hand. An
    enumerated list was wrong twice: it is not enough to strip the escapes that
    move a cursor (``Cc``), because the invisible formatting characters
    (``Cf`` -- soft hyphen, word joiner, the bidi controls, the tag block) let a
    server sit one of them between every character of a credential. That
    defeats an exact-match redactor while still *rendering* as the bare secret
    to anyone reading the log. Categories close the class; a list closes
    whichever members somebody thought of.

    Whitespace-like control characters (tab, newline, the C0 separators) are
    excluded so that the *collapse* handles them. Deleting them here instead
    would run words together, and -- far worse -- it would let a deletion
    re-create a whitespace run after the collapse had already normalized one
    away, which is the property the redactor's regex depends on being
    impossible.

    Built lazily and cached -- the scan is ~100ms, and it is only ever needed
    on a path that is already about to print a diagnosis.
    """
    return dict.fromkeys(
        [
            *(
                cp
                for cp in range(sys.maxunicode + 1)
                if unicodedata.category(chr(cp)) in ("Cc", "Cf") and not chr(cp).isspace()
            ),
            # Blank in every terminal but not ``Cf``, so the category test above
            # misses them: the Hangul fillers are ``Lo`` and the braille blank
            # is ``So``. Categories close most of the class; these are the
            # documented residue. ``scrub_body`` states the honest limit -- this
            # is defence in depth, not a guarantee.
            0x115F,  # HANGUL CHOSEONG FILLER
            0x1160,  # HANGUL JUNGSEONG FILLER
            0x3164,  # HANGUL FILLER
            0xFFA0,  # HALFWIDTH HANGUL FILLER
            0x2800,  # BRAILLE PATTERN BLANK
        ]
    )


async def stamp_role(request: httpx.Request) -> None:
    """Record the session role of ``request``, first-wins.

    Registered as an httpx ``request`` event hook. Hooks fire once per redirect
    hop, and ``_build_redirect_request`` copies ``extensions`` forward, so the
    first stamp survives a POST-to-GET rewrite: the later hop sees the key
    already present and declines to overwrite it.

    Request hooks are invoked outside httpx's own ``try``, so a raise here
    would escape without even closing the response. ``setdefault`` on a dict
    httpx guarantees exists cannot realistically fail, but Principle 3 covers
    both hooks rather than only the response one.
    """
    # Defensive: setdefault on a dict httpx guarantees exists cannot raise.
    with contextlib.suppress(Exception):
        request.extensions.setdefault(
            _ROLE_KEY,
            _METHOD_ROLES.get(request.method.upper(), ROLE_REQUEST),
        )


async def guard_forwarded_token(request: httpx.Request) -> None:
    """Drop credential headers on any hop that leaves the first origin.

    httpx pops ``Authorization`` when a redirect crosses origins but knows
    nothing about this header, so without this a single ``302`` hands a live
    workspace credential to a host the user never named -- and hands it over
    *with the real ``Authorization`` header already stripped*, so the foreign
    origin learns a token it was never sent directly.

    First-wins on the origin, for the same reason ``stamp_role`` is first-wins
    and by the same mechanism: httpx copies ``extensions`` per hop, so the value
    recorded on the first request is carried into every rebuilt one. The first
    hop is by definition the target the user asked for.

    A request hook rather than a check in ``_apply_headers``, because the auth
    flow runs once per attempt while redirects are rebuilt beneath it -- only a
    hook sees every hop.
    """
    # Two properties at once, and the structure is what gets both.
    #
    # Never raises: a request hook is invoked outside httpx's own ``try``, so
    # an exception here escapes without even closing the response.
    #
    # Fails *closed*: the headers come off first and go back on only once the
    # origin has been confirmed to match, so anything unexpected in between
    # leaves them off. A blanket suppress is right for ``stamp_role``, where
    # failing open merely loses a label; here failing open would hand a live
    # credential to a foreign origin.
    with contextlib.suppress(Exception):
        carried = {name: request.headers.pop(name) for name in _SECRET_HEADERS if name in request.headers}
        if not carried:
            return
        origin = (request.url.scheme, request.url.host, request.url.port)
        if request.extensions.setdefault(_ORIGIN_KEY, origin) == origin:
            request.headers.update(carried)


def _redirect_target(response: httpx.Response) -> httpx.Request | None:
    """The request httpx would build to follow ``response``, or None if it is not a redirect.

    Needed because httpx runs response hooks *before* it sets
    ``response.next_request``, so a hook cannot read the target off the
    response. Mirrors httpx's ``_redirect_method`` and ``_redirect_url`` -- the
    method and the URL are what the SDK's follow rule looks at -- and a
    differential test pins it to the real thing.
    """
    if response.status_code not in _REDIRECT_STATUSES or "location" not in response.headers:
        return None
    request = response.request
    method = request.method
    status = response.status_code
    if status == 303 and method != "HEAD":
        method = "GET"
    if status == 302 and method != "HEAD":
        method = "GET"
    if status == 301 and method == "POST":
        method = "GET"
    try:
        url = httpx.URL(response.headers["location"])
        if url.scheme and not url.host:
            url = url.copy_with(host=request.url.host)
        if url.is_relative_url:
            url = request.url.join(url)
        # Not cosmetic: ``copy_with`` re-normalises, which drops an explicit
        # default port and so can change the origin the SDK compares.
        if request.url.fragment and not url.fragment:
            url = url.copy_with(fragment=request.url.fragment)
    except httpx.InvalidURL:
        # httpx refuses the same header when it builds the next request, so the
        # failure surfaces from httpx itself; there is no location to report.
        return None
    return httpx.Request(method, url)


@dataclasses.dataclass(frozen=True)
class UnfollowedRedirect:
    """A redirect the SDK handed back as the answer instead of following it."""

    location: httpx.URL
    #: True when the SDK would have followed this hop but its redirect budget
    #: (the client's ``max_redirects``) had run out.
    exhausted: bool = False


def unfollowed_redirect(response: httpx.Response) -> UnfollowedRedirect | None:
    """The redirect ``response`` makes, if the installed SDK will not follow it.

    None for anything that is not a redirect, for a redirect the SDK will
    follow, and for every response on an SDK that leaves following to httpx --
    there the proxy's ``follow_redirects=True`` still applies, and a 3xx is an
    intermediate hop rather than an answer.

    The follow decision is the SDK's own predicate, handed a stand-in for the
    response that carries the target httpx has not attached yet. The SDK also
    stops following once ``max_redirects`` hops have been taken, which no
    single response shows; the hop count is carried forward in the request's
    extensions, which httpx copies into the next hop only *after* this hook.
    """
    follower = _compat.sdk_redirect_follower
    if follower is None:
        return None
    target = _redirect_target(response)
    if target is None:
        return None
    if follower(SimpleNamespace(request=response.request, next_request=target)) is None:
        return UnfollowedRedirect(target.url)
    hops = response.request.extensions.get(_HOPS_KEY, 0)
    if hops >= MAX_REDIRECTS:
        return UnfollowedRedirect(target.url, exhausted=True)
    response.request.extensions[_HOPS_KEY] = hops + 1
    return None


#: The logger the SDK's streamable-HTTP transport writes to (``__name__`` there).
SDK_TRANSPORT_LOGGER = "mcp.client.streamable_http"


class _UnfollowedRedirectLogFilter(logging.Filter):
    """Drop the SDK's own warning about a redirect it did not follow.

    The proxy configures no logging, so a WARNING reaches stderr through
    ``logging.lastResort`` -- printing the location *unscrubbed*, on the line
    next to the proxy's scrubbed diagnosis of the same redirect, which defeats
    that scrub. Every such warning has a diagnosis behind it: the hook sees the
    same response first, and the cases it skips (teardown, an unparseable
    location) are ones the SDK has no location to log for either.

    Matched on the SDK's wording, so it fails *open*: if a later SDK rephrases
    the warning it prints again, as it did before this filter existed.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            return "not followed" not in record.getMessage()
        except Exception:
            return True


_REDIRECT_LOG_FILTER = _UnfollowedRedirectLogFilter()


def silence_sdk_redirect_warnings() -> None:
    """Install ``_UnfollowedRedirectLogFilter`` on the SDK transport logger. Idempotent."""
    logger = logging.getLogger(SDK_TRANSPORT_LOGGER)
    if _REDIRECT_LOG_FILTER not in logger.filters:
        logger.addFilter(_REDIRECT_LOG_FILTER)


def _shown_location(location: httpx.URL) -> str:
    """``location`` as it may be printed: origin plus *decoded* path, nothing else.

    Userinfo, query and fragment are dropped -- the SDK drops them from its own
    message for the same reason: they carry state that does not belong in a log
    line. The path is the decoded one because ``scrub_body`` has to see the
    characters a server could hide a credential behind: in percent-encoded form
    an invisible separator is just ``%E2%80%8B``, which survives the strip and
    defeats the redactor exactly as the raw character would.
    """
    return f"{location.scheme}://{location.netloc.decode('ascii')}{location.path}"


def arm_retry(request: httpx.Request, *, armed: bool) -> None:
    """Record whether a 401 on ``request`` will be retried by the auth layer.

    Assigns unconditionally, unlike ``stamp_role``'s ``setdefault``. The two
    keys want opposite semantics on the same dict and the difference is easy to
    get backwards, so ``armed`` is keyword-only to make the transition visible
    at every call site: a role is an immutable property of the logical
    operation and must survive a redirect rewrite, while the retry marker is a
    property of the current attempt and must flip ``True`` -> ``False`` when
    the retry itself goes out.

    Callers must pass the *original* request, never ``response.request``. Under
    a redirect the latter is that hop's snapshot -- httpx copies extensions per
    hop rather than sharing them -- so disarming it would write into a dict
    that is then discarded, the rebuilt retry would still read as armed, both
    401s would be suppressed, and the proxy would hang with no diagnosis at all.
    """
    with contextlib.suppress(Exception):
        request.extensions[_RETRY_KEY] = armed


def retry_armed(request: httpx.Request) -> bool:
    """True if a 401 on ``request`` is about to be retried."""
    return bool(request.extensions.get(_RETRY_KEY, False))


def set_remediation(request: httpx.Request, text: str) -> None:
    """Attach proxy-authored remediation text for a 401/403 on ``request``."""
    with contextlib.suppress(Exception):
        request.extensions[_REMEDIATION_KEY] = text


def remediation(request: httpx.Request) -> str | None:
    """Return the proxy-authored remediation for ``request``, if any."""
    text = request.extensions.get(_REMEDIATION_KEY)
    return text if isinstance(text, str) else None


def _normalize(text: str) -> str:
    """Strip invisible characters, then flatten whitespace runs to one space.

    Both halves of every comparison go through this, so a credential echoed
    with something hidden inside it lands in the same shape as the needle.

    The order is the load-bearing part: stripping *after* collapsing would let
    a deletion re-create a whitespace run the collapse had already flattened,
    and the redactor's pattern is only free of ambiguity because no such run
    can exist.
    """
    return " ".join(text.translate(_control_chars()).split())


def scrub_body(text: str, secrets: Sequence[str]) -> str:
    """Return ``text`` safe to print: normalized, then secrets removed, then bounded.

    The step order is load-bearing, and it is not the intuitive one.

    Normalization runs **first**. Collapsing and the control strip both *delete*
    characters, so redacting ahead of them lets a server defeat ``str.replace``
    by echoing the credential with one byte inserted into the middle of it --
    and then this function removes that byte and reassembles the secret
    verbatim on its way to the terminal. Redacting first buys nothing: the
    property that matters, that a secret straddling the truncation boundary is
    never half-printed, only requires redaction to precede *truncation*, which
    it still does.

    Secret-agnostic so the token-exchange path, whose request carries a
    credential in the body as well as the header, shares this one
    implementation of the terminal-escape defense rather than growing a second.

    This is defence in depth against a server that echoes back what it was
    sent, and it is bounded by what a *cooperative* mistake looks like. It is
    not a guarantee against a hostile server: anything able to echo a
    credential already holds that credential, and could simply keep it. The
    controls that actually contain a credential are the ones that stop it being
    sent -- the ``pat`` carve-out on ``X-Forwarded-Access-Token``, the
    cross-origin guard, and the HTTPS floor on the token endpoint.
    """
    return _redact(_normalize(text), secrets)[:_BODY_SNIPPET_LIMIT]


def _redact(text: str, secrets: Sequence[str]) -> str:
    """Replace every occurrence of every secret in ``text``.

    Every span is located against the text as passed in, and the splice happens
    once at the end. Redacting secrets one after another instead -- each one
    searching the string the previous one already rewrote -- is not merely
    untidy: ``mcp-session-id`` is chosen by the server and bounded by nothing,
    so a server can craft one that overlaps the real credential by a single
    character, have it replaced first, and destroy the real credential's own
    match. Order-independence is the property that closes that, and applying
    the longest secret first is not a substitute for it.
    """
    spans: list[tuple[int, int]] = []
    for secret in secrets:
        needle = _normalize(secret)
        if not needle:
            continue
        spans.extend(_spans_for(text, needle))
    if not spans:
        return text

    out: list[str] = []
    last = 0
    for lo, hi in _merged(spans):
        out.append(text[last:lo])
        out.append(_REDACTED)
        last = hi
    out.append(text[last:])
    return "".join(out)


def _spans_for(text: str, needle: str) -> list[tuple[int, int]]:
    """Where ``needle`` occurs in ``text``, tolerating an inserted separator."""
    if " " in needle or len(needle) > _MAX_PATTERN_CHARS:
        # An interleaved pattern built from a needle that itself contains
        # whitespace is ambiguous at every space, and one built from an
        # enormous needle costs time the server would be choosing. Both are
        # only reachable via ``mcp-session-id``, which no real credential
        # resembles, so exact matching is the right trade there -- and the cap
        # sits well above any token this proxy handles, because an OIDC JWT is
        # several hundred characters and must NOT fall through to it.
        found = []
        at = text.find(needle)
        while at != -1:
            found.append((at, at + len(needle)))
            at = text.find(needle, at + 1)
        matches = found
    else:
        # ``\s?``: the collapse in ``_normalize`` ran last, so no whitespace run
        # longer than one survives, and the needle holds none at all.
        pattern = re.compile(r"\s?".join(map(re.escape, needle)))
        matches = [match.span() for match in pattern.finditer(text)]

    # The callers stop reading at a byte cap that can land inside a credential.
    # What survives is a prefix at the very end, matching nothing above. Reading
    # further is not a fix -- the next cap has the same edge.
    for length in range(len(needle) - 1, _MIN_PARTIAL_SECRET - 1, -1):
        if text.endswith(needle[:length]):
            matches.append((len(text) - length, len(text)))
            break
    return matches


def _merged(spans: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Overlapping spans coalesced, so one redaction cannot split another."""
    merged: list[tuple[int, int]] = []
    for lo, hi in sorted(spans):
        if merged and lo <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    return merged


def scrub_reason(reason: str, secrets: Sequence[str] = ()) -> str:
    """Return an HTTP reason phrase safe to interpolate into a diagnosis.

    The reason phrase is as server-authored as the body and reaches us intact:
    h11's grammar rejects only NUL and whitespace, so ESC passes validation and
    httpx's ASCII decode preserves it. Every headline in this module
    interpolates it, so without this the escape defense built for the body
    snippet is simply walked around -- and unlike the body, the status line is
    bounded only by h11's 16 KiB header limit.

    ``secrets`` is not optional in spirit. Stripping escapes without redacting
    leaves a channel that prints a credential *in full*, on the line directly
    above a body the same function successfully protected: a server answering
    ``403 Forbidden token=<the token it just received>`` needs no positioning
    and no padding to do it.
    """
    return scrub_body(reason, secrets)[:_REASON_LIMIT]


class HttpErrorReporter:
    """Reports HTTP failures from the remote MCP server and signals shutdown.

    Reporting and fatality are deliberately separate. ``last_message`` records
    every diagnosis so the backstop in ``__main__`` can attribute an exit that
    the SDK unwound on its own; ``fatal_message`` is set only when the proxy
    itself should stop. A background-stream failure that later recovered must
    never poison an otherwise successful exit.
    """

    def __init__(self, url: str, profile: str, auth_type: str) -> None:
        self.url = url
        self.profile = profile
        self.auth_type = auth_type
        self.fatal = anyio.Event()
        self.fatal_message: str | None = None
        self.last_message: str | None = None
        self.reported: set[tuple[str, int]] = set()
        self.shutting_down = False

    @property
    def diagnosed(self) -> bool:
        """True once any diagnosis has reached stderr, from either entrance.

        ``reported`` is keyed on ``(role, status)`` and only ``_report`` can
        populate it, so a proxy-side failure -- which has no response and
        therefore neither a role nor a status -- would leave it empty. The
        backstop in ``__main__`` reads this instead, so both entrances answer
        the one question it actually asks: has the user already been told?
        """
        return bool(self.reported) or self.fatal_message is not None

    def report_fatal(self, message: str) -> None:
        """Report a proxy-side failure that has no server response behind it.

        The second entrance into this class. ``_report`` is driven by httpx's
        response hook and keys everything off an ``httpx.Response``; this one is
        called by the auth layer when the *proxy* failed instead of the server.
        Both must leave this object in the same state and obey the same guards,
        because ``run()`` reads only that state.

        Returns early while shutting down, symmetric with ``_report``. The SDK's
        teardown DELETE goes out through the same auth flow, so on a session
        that outlived its token this can be reached by an exchange the user
        never asked for; a clean multi-hour session must not exit non-zero
        because a credential refresh failed on the way out the door.

        On the background GET stream the SDK swallows the raised failure into
        ``logger.debug`` and reconnects, so this print is the *only* signal the
        user ever gets. It is not redundant with the raise.
        """
        if self.shutting_down:
            return
        # Idempotent: every in-flight request re-runs the failing refresh, and
        # the user needs the diagnosis once, not once per request.
        if self.fatal_message is not None:
            return
        print(message, file=sys.stderr)
        self.last_message = message
        self.fatal_message = message
        self.fatal.set()

    async def on_response(self, response: httpx.Response) -> None:
        """httpx ``response`` event hook. Never raises except on cancellation."""
        # Last resort -- ``_report`` already guards its own formatting.
        with contextlib.suppress(Exception):
            await self._report(response)

    async def _report(self, response: httpx.Response) -> None:
        if self.shutting_down:
            return
        # Must come before anything that touches the body: reading a 2xx here
        # would consume the SSE stream and silently break the proxy. A redirect
        # the SDK will not follow is the one sub-400 status that is an answer
        # rather than a hop; deciding that reads only the status and headers.
        redirect: UnfollowedRedirect | None = None
        if response.status_code < 400:
            redirect = unfollowed_redirect(response)
            if redirect is None:
                return
        role = response.request.extensions.get(_ROLE_KEY, ROLE_REQUEST)
        # Defense in depth, and unreachable today: the SDK only issues DELETE
        # from ``terminate_session`` during teardown, by which point the
        # ``shutting_down`` check above has already returned. Kept so the rule
        # holds even if a future SDK deletes at some other moment.
        if role == ROLE_TEARDOWN:
            return  # pragma: no cover
        if response.status_code == 401 and retry_armed(response.request):
            # The auth layer re-mints the credential and retries this exactly
            # once. Reporting here would set ``fatal_message`` and fire
            # ``fatal``, and ``_watch_fatal`` would ``_abort()`` the process
            # before the retry was ever dispatched -- httpx runs response event
            # hooks strictly before it hands the response back to the auth flow.
            #
            # Returning here, rather than after the dedup check below, is
            # deliberate on both sides: nothing is added to ``reported``, so a
            # suppressed 401 neither consumes the ``(role, status)`` slot the
            # real report will need nor makes ``diagnosed`` true; and the body
            # is left unread, so httpx can still consume it on the way back up.
            print(
                "uc-mcp-proxy: credential rejected (401); refreshing and retrying once.",
                file=sys.stderr,
            )
            return
        key = (role, response.status_code)
        if key in self.reported:
            return

        try:
            fatal = role == ROLE_REQUEST
            if redirect is not None:
                # No body snippet: a redirect body is a "moved" page at best,
                # and the location in the headline is the useful part.
                message = self._format_redirect(response, redirect, fatal=fatal)
            else:
                snippet = await self._read_snippet(response)
                message = self._format(response, snippet, fatal=fatal)
        except Exception:
            # Fall back to a message built only from values we already hold, so
            # a formatting bug degrades to a terse diagnosis rather than to the
            # traceback this module exists to prevent.
            fatal = role == ROLE_REQUEST
            message = (
                f"uc-mcp-proxy: the remote MCP server returned HTTP "
                f"{response.status_code} for {self.url} "
                f"(profile={self.profile}, auth_type={self.auth_type})."
            )

        print(message, file=sys.stderr)
        # Recorded only after a successful emit, so the backstop can never
        # attribute an exit to a message the user never saw.
        self.reported.add(key)
        self.last_message = message
        if fatal and self.fatal_message is None:
            self.fatal_message = message
            self.fatal.set()

    async def _read_snippet(self, response: httpx.Response) -> str:
        """Return a short, redacted excerpt of the error body, or ``""``.

        The client's read timeout is 300s, so an unguarded read of a stalled
        error body would hang the proxy. After a timeout the response is
        consumed but not closed and ``.text`` raises ``ResponseNotRead``, so
        the flag -- not a try around ``.text`` alone -- is what makes this safe.
        """
        encoding = response.headers.get("content-encoding", "identity").strip().lower()
        if encoding not in ("", "identity"):
            # See ``token_exchange._read_bounded``: httpx decodes on the
            # response's header whatever we asked for, and one compressed chunk
            # can expand three orders of magnitude past the cap.
            return f"(response refused: Content-Encoding {encoding!r})"
        chunks: list[bytes] = []
        read_ok = False
        with anyio.move_on_after(_BODY_READ_TIMEOUT):
            # Bounded, not ``aread()``. The timeout alone caps how *long* a
            # server can talk, which on a fast link is still hundreds of
            # megabytes buffered to produce a few hundred printed characters.
            size = 0
            async for chunk in response.aiter_bytes():
                chunks.append(chunk)
                size += len(chunk)
                # Both the decoded size and the wire size. ``Accept-Encoding:
                # identity`` is a request; a server may compress anyway, and
                # httpx decodes on the *response's* header regardless of what
                # was asked, so one chunk can decode far past the cap.
                if size >= _MAX_SNIPPET_BYTES or response.num_bytes_downloaded >= _MAX_SNIPPET_BYTES:
                    break
            read_ok = True
        if not read_ok:
            return ""
        # No slice. The loop above already stopped one chunk past the cap, and
        # a cut here would sever a straddling secret so the surviving half no
        # longer matches -- the exact hazard that put half a PAT on stderr
        # twice already. Nothing may truncate between the read and ``scrub_body``.
        text = b"".join(chunks).decode("utf-8", errors="replace")
        return scrub_body(text, self._secrets(response.request))

    def _secrets(self, request: httpx.Request) -> list[str]:
        """Credentials carried by ``request`` that a server could echo back."""
        authorization = request.headers.get("Authorization", "")
        return [
            authorization.removeprefix("Bearer ") if authorization.startswith("Bearer ") else "",
            *(request.headers.get(header, "") for header in _SECRET_HEADERS),
        ]

    def _format(self, response: httpx.Response, snippet: str, *, fatal: bool) -> str:
        headline, advice = self._diagnose(response)
        lines = [
            headline,
            f"  url:       {self.url}",
            f"  profile:   {self.profile}",
            f"  auth_type: {self.auth_type}",
        ]
        if snippet:
            lines.append(f"  server:    {snippet}")
        lines.append(advice)
        lines.append(self._disposition(fatal=fatal))
        return "\n".join(lines)

    def _format_redirect(self, response: httpx.Response, redirect: UnfollowedRedirect, *, fatal: bool) -> str:
        """Diagnose a redirect the SDK refused to follow.

        The location is server-authored, exactly like the reason phrase, so it
        goes through the same scrub, on its decoded form (``_shown_location``).
        """
        secrets = self._secrets(response.request)
        reason = scrub_reason(response.reason_phrase or "", secrets)
        location = redirect.location
        where = scrub_body(_shown_location(location), secrets)[:_LOCATION_LIMIT]
        lines = [
            f"uc-mcp-proxy: the remote MCP server redirected this request to {where} "
            f"(HTTP {response.status_code} {reason}), which the MCP SDK does not follow.",
            f"  url:       {self.url}",
            f"  profile:   {self.profile}",
            f"  auth_type: {self.auth_type}",
            self._redirect_advice(response, redirect),
        ]
        if fatal:
            lines.append(self._disposition(fatal=True))
        else:
            # Not the generic stream wording: the SDK does not retry a stream it
            # was redirected away from, so "retried a bounded number of times"
            # would be false.
            lines.append(
                "The proxy will keep running without this background stream; the SDK does not "
                "retry it, so server-initiated messages will not arrive for the rest of this session."
            )
        return "\n".join(lines)

    def _redirect_advice(self, response: httpx.Response, redirect: UnfollowedRedirect) -> str:
        """Say why the SDK refused, most specific reason first.

        The order matters for one case above all: an https-to-http hop on the
        same host is the classic TLS-terminating-proxy redirect, and the only
        safe advice is the https form. Telling the user to pass the location as
        ``--url`` would put the credential on the wire in cleartext.
        """
        sent = response.request.url
        location = redirect.location
        if redirect.exhausted:
            return (
                f"The server kept redirecting: the MCP SDK stops after {MAX_REDIRECTS} redirects. "
                "This is a server-side redirect loop, not an authentication failure."
            )
        if sent.scheme == "https" and location.scheme == "http":
            if location.host == sent.host:
                upgraded = scrub_body(_shown_location(location.copy_with(scheme="https")), [])[:_LOCATION_LIMIT]
                return (
                    "It would downgrade this HTTPS endpoint to plain HTTP, so nothing was sent there. "
                    "The server is likely behind a TLS-terminating proxy, often combined with a "
                    f"trailing-slash difference: try --url {upgraded}. Never pass an http:// URL, "
                    "which would send the credential in cleartext."
                )
            return (
                "It would downgrade this HTTPS endpoint to plain HTTP on another host, so nothing "
                "was sent there. Never pass an http:// URL, which would send the credential in cleartext."
            )
        if location.host != sent.host or location.port != sent.port:
            return (
                "The MCP SDK follows only redirects that stay on the endpoint's origin, so nothing "
                "was sent there. A redirect to a sign-in page usually means the server did not "
                f"accept the credential for profile {self.profile!r}; otherwise, if that is the "
                "intended MCP endpoint, pass it as --url."
            )
        if location.userinfo and location.userinfo != sent.userinfo:
            return (
                "The redirect location embeds its own credentials (user:password@), which the MCP "
                "SDK refuses to follow. This is a server misconfiguration."
            )
        target = _redirect_target(response)
        if target is not None and target.method != response.request.method:
            return (
                "The MCP SDK follows a redirect only when it keeps the request method (307 or 308 "
                "for a POST). If that is the intended MCP endpoint, pass it as --url."
            )
        return "The MCP SDK follows only redirects that keep the endpoint's origin and the request method."

    def _diagnose(self, response: httpx.Response) -> tuple[str, str]:
        """Return ``(headline, remediation)`` for this status.

        Deliberately does not reuse ``auth.py``'s remediation text. By the time
        a remote 401 arrives, preflight has already minted a token, so that
        module's "missing or expired -- generate a new token" wording is a false
        statement about the user's machine: it recasts a remote-authorization
        failure as a local-credential failure.
        """
        status = response.status_code
        reason = scrub_reason(response.reason_phrase or "", self._secrets(response.request))
        # Proxy-authored, never server-authored, so it needs no scrubbing. Only
        # the remediation is substituted; the headline stays as written, which
        # is what keeps this module from having to know what the proxy did to
        # the credential before sending it.
        proxy_remediation = remediation(response.request)

        if status == 401:
            return (
                f"uc-mcp-proxy: the remote MCP server rejected your credentials (HTTP {status} {reason}).",
                proxy_remediation
                or f"The token for profile {self.profile!r} was minted successfully, so the "
                f"server rejected it rather than it being absent locally. The token may "
                f"have expired, or this profile's identity may not be recognized by the "
                f"target.",
            )
        if status == 403:
            return (
                f"uc-mcp-proxy: the remote MCP server refused this request (HTTP {status} {reason}).",
                # The default text advises OAuth U2M -- a browser login. When
                # the proxy has already exchanged the credential for this
                # target, that is the one remedy it just made unnecessary, and
                # the audience this feature exists for has no browser.
                proxy_remediation
                or f"The credential for profile {self.profile!r} authenticated successfully "
                f"but is not authorized for this target. If the target is a Databricks "
                f"App, it may require OAuth U2M rather than a PAT.",
            )
        if status == 404:
            if "mcp-session-id" in response.request.headers:
                return (
                    f"uc-mcp-proxy: the MCP session expired server-side (HTTP {status} {reason}).",
                    "The server no longer recognizes this session. Restart the MCP client "
                    "to establish a new one. This is not an authentication failure.",
                )
            return (
                f"uc-mcp-proxy: no MCP endpoint at this URL (HTTP {status} {reason}).",
                "Check --url. This is not an authentication failure.",
            )
        if status >= 500:
            return (
                f"uc-mcp-proxy: the remote MCP server failed (HTTP {status} {reason}).",
                "This is a server-side error, not an authentication problem.",
            )
        return (
            f"uc-mcp-proxy: the remote MCP server rejected this request (HTTP {status} {reason}).",
            "This is not an authentication failure.",
        )

    def _disposition(self, *, fatal: bool) -> str:
        """Say what happens next.

        Wording for the non-fatal case is channel-neutral on purpose. A
        reconnecting stream is usually the notification channel, but it can
        also be a tool call's SSE response being resumed -- calling it
        "notifications" would misdescribe which channel the user just lost.
        """
        if fatal:
            return "Exiting."
        return (
            "The proxy will keep running, but this background stream from the "
            "server will be retried only a bounded number of times and will then "
            "stop; server-initiated messages may be lost for the rest of this session."
        )


def _leaves(exc: BaseException) -> list[BaseException]:
    """Flatten nested exception groups into their non-group leaves.

    Duck-typed on ``.exceptions`` rather than ``BaseExceptionGroup`` because
    this package supports Python 3.10, where that name does not exist.
    """
    nested = getattr(exc, "exceptions", None)
    if not isinstance(nested, (list, tuple)):
        return [exc]
    leaves: list[BaseException] = []
    for sub in nested:
        leaves.extend(_leaves(sub))
    return leaves


def is_only_diagnosed_errors(exc: BaseException) -> bool:
    """True if every leaf of ``exc`` has already been diagnosed to stderr.

    Generalizes the swallow decision to the second failure shape: a
    ``ProxyFatalError`` the proxy raised *after* reporting it. Keeps the same
    positive, non-empty match, so a bare ``CancelledError`` still answers False
    and Ctrl-C is never reported as a credential rejection.

    ``anyio.ClosedResourceError`` is accepted as the SDK's teardown echo of a
    failure already diagnosed, never as a diagnosis of its own -- the caller
    only asks once ``diagnosed`` is true. Since anyio 4.16 closing a send
    stream wakes a sender blocked on it with that error, where it used to wait
    to be cancelled. mcp 2.x answers a failed POST by sending a JSON-RPC error
    into its read stream, which nobody reads once the proxy has stopped, and
    its ``post_writer`` closes that stream on the way out -- so the in-flight
    POST task raises out of the SDK's task group. A clean shutdown with a
    request in flight does not reach it: there the task is cancelled first.
    """
    leaves = _leaves(exc)
    return bool(leaves) and all(
        isinstance(leaf, (httpx.HTTPStatusError, ProxyFatalError, anyio.ClosedResourceError)) for leaf in leaves
    )
