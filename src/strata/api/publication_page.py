"""Server-rendered page for a published artifact.

Self-contained HTML with no external requests, so it outlives any CDN and leaks
nothing to third parties. An HTML result that names other hosts is fetched only when
the reader asks. The page is served unauthenticated and every interpolated
value is user-written: all of it must go through :func:`html.escape`.
"""

from __future__ import annotations

import datetime
import re
from collections.abc import Sequence
from html import escape

from strata.api.provenance_ld import orcid_url
from strata.url_safety import web_url_or_none

# Lineage nodes read from outside any store that say more than an address.
EXTERNAL = ("fetch", "mount")

_STYLE = """
:root { color-scheme: light dark; --fg:#12151a; --muted:#5b6472; --bg:#fbfbfd;
        --card:#fff; --line:#e3e6ec; --code:#f5f6f9; --accent:#2a5db0; }
@media (prefers-color-scheme: dark) {
  :root { --fg:#e6e8ee; --muted:#9aa3b2; --bg:#14171c; --card:#1b1f26;
          --line:#2a2f38; --code:#11141a; --accent:#8ab4ff; }
}
* { box-sizing: border-box; }
body { margin:0; background:var(--bg); color:var(--fg);
       font:15px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; }
main { max-width: 52rem; margin: 0 auto; padding: 2.5rem 1.25rem 4rem; }
h1 { font-size: 1.5rem; margin: 0 0 .35rem; }
h2 { font-size: 1rem; margin: 2.25rem 0 .75rem; letter-spacing:.02em;
     text-transform: uppercase; color: var(--muted); }
.sub { color: var(--muted); margin: 0 0 0.5rem; }
.sub .affil { color: var(--muted); font-size: 0.9em; }
.cite { color: var(--muted); margin: 0 0 2rem; font-size: 0.95em; }
.card { background:var(--card); border:1px solid var(--line); border-radius:10px;
        padding:1rem 1.15rem; margin-bottom:1rem; }
pre { background:var(--code); border:1px solid var(--line); border-radius:8px;
      padding:.85rem 1rem; overflow-x:auto; margin:0;
      font:13px/1.5 ui-monospace,SFMono-Regular,Menlo,monospace; }
table { width:100%; border-collapse:collapse; }
td { padding:.3rem 0; vertical-align:top; }
td.k { color:var(--muted); width:11rem; white-space:nowrap; padding-right:1rem; }
code { font:13px ui-monospace,SFMono-Regular,Menlo,monospace; word-break:break-all; }
figure { margin:0; }
figure img { max-width:100%; border:1px solid var(--line); border-radius:8px; }
iframe.result { display:block; width:100%; height:480px; border:1px solid var(--line);
                border-radius:8px; background:#fff; }
.card .note + iframe.result { margin-top:.6rem; }
.step { border-left:2px solid var(--line); padding-left:1rem; margin-left:.4rem; }
.step h3 { font-size:.95rem; margin:0 0 .4rem; font-weight:600; }
.note { font-size:13px; color:var(--muted); }
.banner { border:1px solid var(--line); border-left:3px solid var(--accent);
          background:var(--card); border-radius:8px; padding:.85rem 1rem;
          margin-bottom:1.75rem; font-size:13.5px; }
a { color:var(--accent); }
.snippet { margin:0 0 .9rem; }
.snippet:last-child { margin-bottom:0; }
.snippet p { margin:0 0 .3rem; font-size:13px; color:var(--muted); }
"""


_ID_LINKS = {
    "doi": "https://doi.org/{}",
    "arxiv": "https://arxiv.org/abs/{}",
    "zenodo": "https://zenodo.org/record/{}",
    "url": "{}",
}


def _byline(publication) -> str:
    """Return ``" by A, B and C"`` in declared order, or the publisher when no authors.

    An ORCID becomes a link, since that is what disambiguates a researcher.
    """
    if not publication.authors:
        return f" by {escape(publication.published_by)}" if publication.published_by else ""

    rendered: list[str] = []
    for author in publication.authors:
        name = escape(author["name"])
        orcid = author.get("orcid")
        if orcid:
            url = escape(orcid_url(orcid), quote=True)
            name = f"<a href='{url}' rel='noopener'>{name}</a>"
        affiliation = author.get("affiliation")
        if affiliation:
            name += f" <span class='affil'>({escape(affiliation)})</span>"
        rendered.append(name)

    if len(rendered) == 1:
        return f" by {rendered[0]}"
    return f" by {', '.join(rendered[:-1])} and {rendered[-1]}"


def _citation_line(publication) -> str:
    """Render the "Cite as" line from the external ids, or '' when none are recorded."""
    if not publication.external_ids:
        return ""
    links = []
    for entry in publication.external_ids:
        value = entry["value"]
        template = _ID_LINKS.get(entry["scheme"], "{}")
        url = web_url_or_none(value) or web_url_or_none(template.format(value))
        label = value if entry["scheme"] == "url" else f"{entry['scheme'].upper()} {value}"
        # Linked only when it is a link: escaping leaves ``javascript:`` intact, on this server's
        # own origin, for anyone holding the token. Printed either way, as the external inputs below
        # are, so nothing is hidden by being unlinkable.
        links.append(
            f"<a href='{escape(url, quote=True)}' rel='noopener'>{escape(label)}</a>"
            if url
            else f"<span>{escape(label)}</span>"
        )
    return f"<p class='cite'>Cite as {' · '.join(links)}</p>"


def _when(ts: float | None) -> str:
    if not ts:
        return "not recorded"
    return datetime.datetime.fromtimestamp(ts, datetime.UTC).strftime("%Y-%m-%d %H:%M UTC")


def _iso_when(value: str) -> str:
    """An ISO-8601 timestamp as ``_when`` prints one, or as given if it does not parse."""
    try:
        moment = datetime.datetime.fromisoformat(value)
    except ValueError:
        return value
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=datetime.UTC)
    return moment.astimezone(datetime.UTC).strftime("%Y-%m-%d %H:%M UTC")


def _snapshot_rows(node) -> list[tuple[str, str]]:
    """A time-travel query's moment, and until when the warehouse can replay it."""
    if node is None or not node.snapshot_at:
        return []
    until = (
        escape(_iso_when(node.snapshot_valid_until))
        + " <span class='note'>(after this the warehouse no longer keeps that state, "
        "so the query cannot be run against it again)</span>"
        if node.snapshot_valid_until
        else "<span class='note'>not recorded</span>"
    )
    return [
        ("Warehouse state as of", escape(_iso_when(node.snapshot_at))),
        ("Queryable until", until),
    ]


# A host a published HTML result names: after a scheme (slashes JSON-escaped or not), or
# protocol-relative inside a quote or an attribute. It only decides what the page says and the
# frame's policy allows: a host missed here is blocked, not contacted.
_HOST = r"[a-z0-9-]+(?:\.[a-z0-9-]+)*(?::\d+)?"
_URL_HOST = re.compile(
    rf"""\b(?:https?|wss?):\\?/\\?/({_HOST})|(?<=["'(=`])//([a-z0-9-]+(?:\.[a-z0-9-]+)+(?::\d+)?)""",
    re.IGNORECASE,
)
# Namespace names, which every SVG carries and nothing fetches.
_NAMESPACE_HOSTS = frozenset({"www.w3.org"})

# An HTML result larger than this is not shown on the hosted page, which reads it per request.
MAX_FRAMED_HTML_BYTES = 16 * 1024 * 1024

# The frame a published HTML result is shown in: its scripts run, in an origin of their own.
_RESULT_FRAME = (
    "<iframe class='result' name='strata-result' title='The result' "
    "sandbox='allow-scripts allow-popups' referrerpolicy='no-referrer'"
)


def external_hosts(html: str) -> list[str]:
    """The hosts an HTML result names, sorted: what showing it may contact."""
    found = {(scheme_led or relative).lower() for scheme_led, relative in _URL_HOST.findall(html)}
    return sorted(found - _NAMESPACE_HOSTS)


def result_policy(hosts: Sequence[str]) -> str:
    """The CSP fetch directives for an HTML result: inline code, and only *hosts* outside."""
    remote = [source for host in hosts for source in (f"http://{host}", f"https://{host}")]

    def sources(*local: str) -> str:
        return " ".join([*local, *remote])

    directives = [
        "default-src 'none'",
        f"script-src {sources("'unsafe-inline'", "'unsafe-eval'", 'data:', 'blob:')}",
        f"style-src {sources("'unsafe-inline'", 'data:')}",
        f"img-src {sources('data:', 'blob:')}",
        f"font-src {sources('data:')}",
        f"media-src {sources('data:', 'blob:')}",
    ]
    if remote:
        directives.append(f"connect-src {sources()}")
    # A page can still navigate itself away; no policy stops that while its scripts run.
    return "; ".join([*directives, "form-action 'none'"])


def framed_html(blob: bytes, hosts: Sequence[str]) -> bytes:
    """*blob* with :func:`result_policy` in a meta tag, for an archive that has no server to send
    it as a header."""
    head = f'<meta http-equiv="Content-Security-Policy" content="{escape(result_policy(hosts))}">'
    try:
        blob.decode("utf-8")
    except UnicodeDecodeError:
        pass
    else:
        head = '<meta charset="utf-8">' + head
    doctype = re.match(rb"\s*<!doctype[^>]*>", blob, re.IGNORECASE)
    cut = doctype.end() if doctype else 0
    return blob[:cut] + head.encode() + blob[cut:]


def _html_result(src: str, hosts: Sequence[str]) -> str:
    """The result in its frame; one that names other hosts waits for the reader to load it."""
    if not hosts:
        return (
            f"<h2>Result</h2><div class='card'>{_RESULT_FRAME} src='{escape(src)}'></iframe></div>"
        )
    named = ", ".join(_code(host) for host in hosts[:5])
    if len(hosts) > 5:
        named += f" and {len(hosts) - 5} more"
    return (
        "<h2>Result</h2><div class='card'>"
        f"<p class='note'>This result loads from {named}. Nothing is fetched from there until "
        f"you <a href='{escape(src)}' target='strata-result'>load it</a>.</p>"
        f"{_RESULT_FRAME}></iframe></div>"
    )


def _rows(pairs: list[tuple[str, str]]) -> str:
    body = "".join(f"<tr><td class='k'>{escape(k)}</td><td>{v}</td></tr>" for k, v in pairs if v)
    return f"<table>{body}</table>"


def _code(value: str) -> str:
    return f"<code>{escape(value)}</code>"


def _source_block(source: str) -> str:
    if not source:
        return (
            "<p class='note'>No source recorded. Artifacts stored before the "
            "source was captured, tables, and core transforms have none.</p>"
        )
    return f"<pre>{escape(source)}</pre>"


def _artifact_label(node) -> str:
    if node.type != "artifact":
        return escape(node.uri)
    return escape(f"{node.artifact_id}@v={node.version}")


def _address(node) -> str:
    if node.private:
        return "<span class='note'>address not shown: not known to be public</span>"
    return _code(node.uri)


def _external_inputs(external, lineage) -> str:
    """Render the URLs and buckets steps read from: digest, retrieval, and who read them.

    The URL is printed, never linked: a stored record is not trusted to hold only
    ``https``.
    """
    by_uri = {node.uri: node for node in lineage.nodes}
    parts = [
        "<h2>External inputs</h2><div class='card'>",
        "<p class='note'>Read from outside any store. A URL's digest is of the bytes "
        "the step read; the URL may serve something else now, which "
        "<code>sha256sum</code> on a fresh download will show.</p>",
    ]
    for node in external:
        readers = [
            by_uri[edge.to_uri]
            for edge in lineage.edges
            if edge.from_uri == node.uri and edge.to_uri in by_uri
        ]
        parts.append(
            _rows(
                [
                    ("Files" if node.type == "mount" else "URL", _address(node)),
                    (
                        "Content digest (SHA-256)",
                        _code(node.content_sha256) if node.content_sha256 else "",
                    ),
                    ("Dataset DOI", _code(node.doi) if node.doi else ""),
                    ("Retrieved", escape(_when(node.created_at)) if node.created_at else ""),
                    *(
                        (
                            "Read by",
                            f"{_code(f'{reader.artifact_id}@v={reader.version}')} "
                            f"at {escape(_when(reader.created_at))}",
                        )
                        for reader in readers
                    ),
                ]
            )
        )
    parts.append("</div>")
    return "".join(parts)


def render_publication(
    *,
    publication,
    artifact,
    lineage,
    content_type: str,
    image_src: str | None,
    bundle_filename: str | None = None,
    html_src: str | None = None,
    html_hosts: Sequence[str] = (),
    oembed_url: str | None = None,
    json_ld: str | None = None,
    share: list[tuple[str, str]] | None = None,
    base: str = "",
) -> str:
    """Render the page for one published artifact.

    ``bundle_filename`` switches it from hosted to archival: the same document,
    pointing at a sibling file instead of server routes. Keep that the only
    difference so the archive cannot drift from the live page. ``base`` is the
    public origin and base path the hosted page's links start with. ``html_src`` is where an
    HTML result is shown from, and ``html_hosts`` the hosts it names (:func:`external_hosts`).
    """
    title = publication.title or f"{artifact.id}@v={artifact.version}"

    if publication.revoked_at is not None:
        return _document(
            title="Withdrawn",
            body=(
                "<h1>This artifact has been withdrawn</h1>"
                f"<p class='sub'>Published {escape(_when(publication.published_at))}, "
                f"withdrawn {escape(_when(publication.revoked_at))}.</p>"
                "<div class='banner'>The link is intact and still names the same "
                "artifact; it was never repointed at other content. Whoever "
                "published it has withdrawn public access.</div>"
            ),
        )

    root = next((n for n in lineage.nodes if n.artifact_id == artifact.id), None)
    ancestors = [n for n in lineage.nodes if n is not root and n.type not in EXTERNAL]
    external = [n for n in lineage.nodes if n.type in EXTERNAL]

    parts: list[str] = [
        f"<h1>{escape(title)}</h1>",
        f"<p class='sub'>{'Archived' if bundle_filename else 'Published'} "
        f"{escape(_when(publication.published_at))}" + _byline(publication) + ".</p>",
        _citation_line(publication),
        "<div class='banner'><strong>What this page shows.</strong> The code, "
        "inputs and environment recorded when these bytes were produced, and "
        "the chain of steps behind them. It does <em>not</em> claim the result "
        "was reproduced. That needs a re-run, and randomness, thread counts, "
        "floating-point order and unavailable input data each break it. The "
        "integrity digest below shows the bytes have not changed since "
        + ("this bundle was made" if bundle_filename else "publication")
        + "; it cannot show they were honestly produced.</div>",
    ]

    if image_src:
        parts.append(
            "<h2>Result</h2><figure class='card'>"
            f"<img alt='The result' src='{escape(image_src)}'></figure>"
        )
    if html_src:
        parts.append(_html_result(html_src, html_hosts))

    parts.append("<h2>This artifact</h2><div class='card'>")
    parts.append(
        _rows(
            [
                ("Artifact", _code(f"{artifact.id}@v={artifact.version}")),
                ("Content type", escape(content_type) if content_type else ""),
                ("Produced", escape(_when(artifact.created_at))),
                (
                    # "Computed by", not "Author": the header already names the publisher, a
                    # different fact, and "Author: not recorded" under it reads as a contradiction.
                    "Computed by",
                    escape(artifact.principal)
                    if artifact.principal
                    else "<span class='note'>not recorded (a local run has "
                    "no authenticated identity)</span>",
                ),
                (
                    "Environment",
                    escape(root.build_env) if root and root.build_env else "",
                ),
                *_snapshot_rows(root),
                ("Provenance hash", _code(artifact.provenance_hash)),
                (
                    "Content digest (SHA-256)",
                    _code(publication.content_sha256) if publication.content_sha256 else "",
                ),
                (
                    "Size",
                    f"{artifact.byte_size:,} bytes" if artifact.byte_size else "",
                ),
                (
                    "Rows",
                    f"{artifact.row_count:,}" if artifact.row_count else "",
                ),
            ]
        )
    )
    parts.append("</div>")

    parts.append("<h2>The code that produced it</h2><div class='card'>")
    parts.append(_source_block(root.source if root else ""))
    parts.append("</div>")

    parts.append("<h2>What it was built from</h2>")
    if not ancestors:
        parts.append(
            "<div class='card'><p class='note'>No recorded inputs. This step "
            "read nothing from another step in the same store.</p></div>"
        )
    # A cell with several consumed variables contributes one ancestor per variable, each carrying
    # the cell's source. Show each source once rather than repeat the code per variable.
    shown_sources: dict[str, str] = {}
    for node in ancestors:
        parts.append("<div class='card step'>")
        parts.append(f"<h3>{_artifact_label(node)}</h3>")
        parts.append(
            _rows(
                [
                    ("Kind", escape(node.type)),
                    # The value it was built with: the source shows a widget's default.
                    ("Value", _code(node.value_json) if node.value_json else ""),
                    ("Produced", escape(_when(node.created_at))),
                    ("Author", escape(node.principal) if node.principal else ""),
                    ("Environment", escape(node.build_env)),
                    ("Environment hash", _code(node.env_hash) if node.env_hash else ""),
                    *_snapshot_rows(node),
                ]
            )
        )
        if node.type == "artifact":
            first = shown_sources.get(node.source) if node.source else None
            if first is not None:
                parts.append(
                    "<p class='note'>Produced by the same cell as "
                    f"<code>{escape(first)}</code>, shown above.</p>"
                )
            else:
                if node.source:
                    shown_sources[node.source] = f"{node.artifact_id}@v={node.version}"
                parts.append(_source_block(node.source))
        parts.append("</div>")

    if external:
        parts.append(_external_inputs(external, lineage))

    if share is not None:
        parts.append("<h2>Putting it somewhere</h2><div class='card'>")
        for caption, snippet in share:
            parts.append(
                f"<div class='snippet'><p>{escape(caption)}</p><pre>{escape(snippet)}</pre></div>"
            )
        parts.append("</div>")

    parts.append("<h2>Checking it yourself</h2><div class='card'>")
    if bundle_filename is not None:
        # A bundle has no server, so the reader runs the check. Name the command so "verified" is
        # not taken on faith.
        parts.append(
            f"<p>The bytes are the file <code>{escape(bundle_filename)}</code> "
            "beside this page. Check it against the digest recorded when this "
            "bundle was made:</p>"
            f"<pre>sha256sum {escape(bundle_filename)}\n"
            f"# {escape(publication.content_sha256 or 'no digest recorded')}</pre>"
        )
    else:
        here = escape(f"{base}/p/{publication.token}", quote=True)
        parts.append(
            f"<p>The bytes are at <a href='{here}/data'>{here}/data</a>. "
            f"<a href='{here}/verify'>Verify</a> re-reads "
            "them and compares against the digest recorded at publication.</p>"
        )
    parts.append(
        "<p class='note'>Re-running the computation is a separate matter, and "
        "one only you can do: the source and environment above are what it "
        "would take.</p></div>"
    )

    return _document(title=title, body="".join(parts), oembed_url=oembed_url, json_ld=json_ld)


def content_type_of(artifact) -> str:
    """Return the stored ``content_type`` param, else ``arrow/ipc`` for a version with a schema.

    Only notebook cells declare a type. Core results (scan, transforms, client puts) are always
    Arrow IPC and record its schema. '' when neither says anything.
    """
    declared = str(artifact.params.get("content_type") or "")
    if not declared and artifact.schema_json:
        return "arrow/ipc"
    return declared


CLAIMS = {
    "transparency": "Source, inputs and environment as recorded at execution.",
    "integrity": (
        "content_sha256 is the digest of the bytes at publication. It shows "
        "they have not changed since; it does not show they were honestly "
        "produced."
    ),
    "reproduction": "Not claimed. Re-running is left to the reader.",
}


_EMBED_STYLE = """
:root { color-scheme: light dark; --fg:#12151a; --muted:#5b6472; --card:#fff;
        --line:#e3e6ec; --accent:#2a5db0; }
@media (prefers-color-scheme: dark) {
  :root { --fg:#e6e8ee; --muted:#9aa3b2; --card:#1b1f26; --line:#2a2f38;
          --accent:#8ab4ff; }
}
* { box-sizing: border-box; }
body { margin:0; background:transparent; color:var(--fg);
       font:13px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; }
a.card { display:block; text-decoration:none; color:inherit; background:var(--card);
         border:1px solid var(--line); border-radius:10px; overflow:hidden; }
a.card:hover { border-color:var(--accent); }
.fig { display:block; width:100%; max-height:300px; object-fit:contain;
       background:#fff; }
.body { padding:.7rem .85rem; }
.title { font-weight:600; font-size:14px; margin:0 0 .2rem; }
.meta { color:var(--muted); margin:0; }
.more { color:var(--accent); margin:.35rem 0 0; }
"""


def render_embed(*, publication, artifact, lineage, image_src: str | None, page_url: str) -> str:
    """Render a compact card for an iframe on someone else's page.

    The result, title and a one-line chain summary; the whole card links to the
    full page rather than abbreviating its caveats. The figure is height-capped so
    the title and link stay inside an oEmbed frame.
    """
    # Every non-root node, matching the full page's ancestor list (table inputs included).
    root = next((node for node in lineage.nodes if node.artifact_id == artifact.id), None)
    steps = sum(1 for node in lineage.nodes if node is not root)
    title = publication.title or f"{artifact.id}@v={artifact.version}"

    bits = []
    if steps > 0:
        bits.append(f"{steps} step{'s' if steps != 1 else ''} behind it")
    if artifact.created_at:
        bits.append(_when(artifact.created_at))
    summary = " · ".join(bits)

    figure = f"<img class='fig' alt='' src='{escape(image_src)}'>" if image_src else ""
    return (
        "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        "<meta name='robots' content='noindex'>"
        f"<title>{escape(title)}</title><style>{_EMBED_STYLE}</style></head><body>"
        f"<a class='card' href='{escape(page_url)}' target='_blank' rel='noopener'>"
        f"{figure}"
        "<div class='body'>"
        f"<p class='title'>{escape(title)}</p>"
        f"<p class='meta'>{escape(summary)}</p>"
        "<p class='more'>See what produced it →</p>"
        "</div></a></body></html>"
    )


def build_record(
    *, publication, artifact, lineage, content_type: str, archived: bool = False
) -> dict:
    """Build the machine-readable record behind the page and the bundle manifest.

    Only the event block differs when ``archived``: an archive mints no link, so it
    reports ``archived_at`` rather than ``published_at``.
    """
    event = (
        {
            "archived_at": publication.published_at,
            "archived_by": publication.published_by,
            "authors": [dict(a) for a in publication.authors],
            "external_ids": [dict(e) for e in publication.external_ids],
        }
        if archived
        else {
            "token": publication.token or None,
            "published_at": publication.published_at,
            "published_by": publication.published_by,
            "revoked_at": publication.revoked_at,
            "authors": [dict(a) for a in publication.authors],
            "external_ids": [dict(e) for e in publication.external_ids],
        }
    )
    return {
        ("archive" if archived else "publication"): {
            "artifact_id": publication.artifact_id,
            "version": publication.version,
            "title": publication.title,
            **event,
        },
        "artifact": {
            "artifact_id": artifact.id,
            "version": artifact.version,
            "provenance_hash": artifact.provenance_hash,
            "content_type": content_type,
            "created_at": artifact.created_at,
            "byte_size": artifact.byte_size,
            "row_count": artifact.row_count,
            "principal": artifact.principal,
        },
        "content_sha256": publication.content_sha256,
        "lineage": lineage.model_dump(),
        "claims": CLAIMS,
    }


def _document(
    *,
    title: str,
    body: str,
    oembed_url: str | None = None,
    json_ld: str | None = None,
    share: list[tuple[str, str]] | None = None,
) -> str:
    # The discovery link is how a wiki or CMS turns a pasted URL into the card
    # without being told the endpoint exists. Omitted for the archival bundle,
    # which has no server to ask.
    discovery = (
        f"<link rel='alternate' type='application/json+oembed' "
        f"href='{escape(oembed_url)}' title='{escape(title)}'>"
        if oembed_url
        else ""
    )
    # The crate's graph, inline, for anything that reads structured data off a page.
    #
    # Every `<` becomes `<`, not just `</`. HTML entities would corrupt the JSON (this is script
    # content), and escaping only `</` is not enough: `<!--<script>` enters
    # script-data-double-escaped state, where this block's `</script>` no longer closes and the rest
    # of the page is swallowed. `<` is a JSON string escape, so the parsed value is unchanged.
    structured = (
        f"<script type='application/ld+json'>{json_ld.replace('<', '\\u003c')}</script>"
        if json_ld
        else ""
    )
    return (
        "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        "<meta name='robots' content='noindex'>"
        f"{discovery}{structured}"
        f"<title>{escape(title)}</title><style>{_STYLE}</style></head>"
        f"<body><main>{body}</main></body></html>"
    )
