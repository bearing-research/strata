"""Recorded fetches: bytes a cell reads from a URL, as a tracked input (``@fetch``).

``# @fetch zones https://example.org/taxi_zones.csv`` downloads the URL into a
content-addressed cache (``.strata/fetch/<sha256>/``), binds ``zones`` to a
``Path`` to the bytes, and folds ``"<name>:fetch:<url>:<sha256>"`` into
provenance, so the cell goes stale when the bytes change. ``sha256=<digest>``
pins it; bytes that no longer match fail the cell with both digests.

``refetch`` says when the URL is checked:

* ``stale`` (default): a conditional GET (``ETag`` / ``Last-Modified``) at most
  every ``STALE_CHECK_SECONDS`` during staleness, which is recomputed on every
  edit, and always right before the cell runs;
* ``never``: use the cached bytes; fetch only if there are none;
* ``always``: download again on every check, ignoring validators.

URLs go through the same guard as a worker's manifest URLs: http(s) only, and no
private or link-local address unless the host is in
``notebook_fetch_allowed_hosts``. Under the guard, a fetch the environment's
``HTTPS_PROXY`` / ``HTTP_PROXY`` covers goes through that proxy, named by host,
so an egress proxy decides; ``NO_PROXY`` hosts connect directly to the checked
address.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import threading
import time
import urllib.request
from collections.abc import Iterable
from dataclasses import dataclass, field
from email.utils import mktime_tz, parsedate_tz
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse

import httpx

from strata.notebook import nonce
from strata.notebook.models import FetchSpec
from strata.url_safety import guarded_transport, url_safety_problem

STALE_CHECK_SECONDS = 60.0
FETCH_TIMEOUT_SECONDS = 60.0
MAX_FETCH_BYTES = 2 * 1024 * 1024 * 1024
MAX_REDIRECTS = 5
# A host that is too busy, or that limits how often it is asked, answers one of these. A
# run asks again after each wait in turn, or the one the host names if that is longer.
BUSY_STATUSES = (429, 503)
BUSY_WAITS = (1.0, 3.0, 9.0)
# In all, for one run: a cell may read many files from one host.
BUSY_PATIENCE = 60.0

RefetchPolicy = Literal["never", "stale", "always"]

_SHA256 = re.compile(r"[0-9a-f]{64}")
_UNSAFE_NAME = re.compile(r"[^A-Za-z0-9._-]")
_INDEX_LOCK = threading.Lock()


def guard_settings(config: Any) -> tuple[tuple[str, ...], bool]:
    """Return the host allowlist and whether private addresses are allowed.

    Personal mode allows them: ``http://localhost:8000/data.csv`` on one's own
    machine crosses no trust boundary. The executor and the staleness walk both use
    this so they agree; a fetch one accepts and the other refuses never settles.
    """
    allowed = tuple(getattr(config, "notebook_fetch_allowed_hosts", None) or ())
    personal = getattr(config, "deployment_mode", "service") == "personal"
    return allowed, personal


def _environment_proxy(url: str) -> str | None:
    """The proxy the environment names for *url*, or ``None`` to connect directly.

    Environment variables only, as httpx reads them: never the OS's proxy settings.
    """
    parsed = urlparse(url)
    proxies = urllib.request.getproxies_environment()
    proxy = proxies.get(parsed.scheme) or proxies.get("all")
    # With a proxy variable set, ``proxy_bypass`` reads NO_PROXY rather than the OS.
    if not proxy or urllib.request.proxy_bypass(parsed.hostname or ""):
        return None
    # As httpx reads the variables: ``user:pass@host:3128`` is an http proxy.
    return proxy if "://" in proxy else f"http://{proxy}"


def _without_proxy_credentials(text: str, proxies: Iterable[str | None]) -> str:
    """*text* with any proxy's user and password masked: a cell error is shown to its user."""
    for proxy in proxies:
        if not proxy:
            continue
        parsed = urlparse(proxy)
        for secret in (parsed.password, parsed.username):
            if secret:
                text = text.replace(secret, "***")
    return text


def _safe_filename(name: str) -> str:
    """The URL's own file name, reduced to something that can only name a file.

    Kept so a cell can look at the extension; reduced because ``..`` is a valid last
    URL segment.
    """
    cleaned = _UNSAFE_NAME.sub("_", name).lstrip(".")[:128]
    return cleaned or "data"


def _retry_after(response: httpx.Response) -> float | None:
    """How many seconds a busy host asks for. It may name a time instead."""
    asked = response.headers.get("retry-after", "")
    if asked.isdecimal():
        return float(asked)
    named = parsedate_tz(asked)
    return None if named is None else mktime_tz(named) - time.time()


def _too_busy(response: httpx.Response) -> str:
    """What a busy host's status means, and when it says to come back."""
    if response.status_code not in BUSY_STATUSES:
        return ""
    seconds = _retry_after(response)
    when = f"in {seconds:.0f} seconds" if seconds and seconds >= 1 else "in a while"
    return f": its host is busy or limits how often it is asked. Run the cell again {when}"


class FetchError(RuntimeError):
    """A declared fetch could not produce bytes the cell may use."""

    # What a client matches on (``error_code`` of the cell's result); ``None`` for no code.
    code: str | None = None


class FetchPinMismatch(FetchError):
    """The URL served bytes that differ from the pinned digest."""

    code = "fetch_pin_mismatch"

    def __init__(self, spec: FetchSpec, actual: str):
        self.expected = spec.sha256 or ""
        self.actual = actual
        super().__init__(
            f"@fetch {spec.name}: {spec.url} is pinned to sha256={self.expected} "
            f"but served sha256={actual}"
        )


@dataclass(frozen=True)
class FetchedBytes:
    path: Path
    sha256: str
    # When these bytes were downloaded (a 304 recheck keeps the original time).
    fetched_at: float | None = None
    # Whether this resolve downloaded them, rather than finding them cached. Says how they
    # were got, not what they are, so equal bytes compare equal either way.
    downloaded: bool = field(default=False, compare=False)

    def fingerprint(self, spec: FetchSpec) -> str:
        return f"{spec.name}:fetch:{spec.url}:{self.sha256}"


class FetchCache:
    """A notebook's fetched bytes, content-addressed, with what each URL served last."""

    def __init__(
        self,
        notebook_dir: Path,
        *,
        allowed_hosts: tuple[str, ...] = (),
        allow_local: bool = False,
        client: httpx.Client | None = None,
        clock=time.time,
    ):
        self.root = Path(notebook_dir) / ".strata" / "fetch"
        self._allowed_hosts = allowed_hosts
        self._allow_local = allow_local
        self._client = client
        self._clock = clock
        # What is left of it. A run makes a cache of its own.
        self._patience = BUSY_PATIENCE

    # --- public ---

    def resolve(self, spec: FetchSpec, *, max_age: float | None = None) -> FetchedBytes:
        """Bytes for *spec*, checking the URL according to its policy.

        ``max_age=0`` forces the check a ``stale`` fetch makes before a run.

        Raises:
            FetchError: an unsafe URL, a failed download, or (as
                ``FetchPinMismatch``) bytes that differ from the pin.
        """
        if max_age is None:
            max_age = STALE_CHECK_SECONDS
        record = self._index().get(spec.url)
        cached = self._cached(record)

        if spec.sha256 and cached is not None and cached.sha256 == spec.sha256:
            return cached
        if spec.refetch == "never" and cached is not None and not spec.sha256:
            return cached
        if (
            spec.refetch == "stale"
            and cached is not None
            and not spec.sha256
            and self._clock() - float((record or {}).get("checked_at", 0)) < max_age
        ):
            return cached

        fetched = self._download(
            spec,
            record if spec.refetch == "stale" else None,
            # Only a run waits for a busy host: staleness is worked out on every edit.
            waits=BUSY_WAITS if max_age == 0 else (),
        )
        if spec.sha256 and fetched.sha256 != spec.sha256:
            raise FetchPinMismatch(spec, fetched.sha256)
        return fetched

    def probe(self, spec: FetchSpec) -> tuple[int | None, int | None]:
        """``(size, cached bytes)`` a run's check of *spec* would find, read with a HEAD.

        Asks the URL what ``resolve(max_age=0)`` would download without downloading it,
        so a run can be weighed before it starts. A URL whose HEAD gives no size (a
        pre-signed GET URL refuses one) is asked for its first byte instead. ``None`` for
        what the answers did not say, or when the URL could not be asked: the run reports why.
        """
        record = self._index().get(spec.url)
        cached = self._cached(record)
        cached_size = cached.path.stat().st_size if cached is not None else None
        if cached is not None and (
            (spec.sha256 and cached.sha256 == spec.sha256)
            or (spec.refetch == "never" and not spec.sha256)
        ):
            return cached_size, cached_size
        headers: dict[str, str] = {}
        if spec.refetch == "stale" and record and cached is not None:
            if record.get("etag"):
                headers["If-None-Match"] = record["etag"]
            if record.get("last_modified"):
                headers["If-Modified-Since"] = record["last_modified"]
        clients: dict[str | None, httpx.Client] = {}
        try:
            return (
                self._ask_size(spec, "HEAD", headers, clients, cached_size)
                or self._ask_size(
                    spec, "GET", {**headers, "Range": "bytes=0-0"}, clients, cached_size
                )
                or (None, None)
            )
        except (httpx.HTTPError, httpx.InvalidURL, ValueError, ImportError):
            return None, None
        finally:
            for client in clients.values():
                client.close()

    def _ask_size(
        self,
        spec: FetchSpec,
        method: str,
        headers: dict[str, str],
        clients: dict[str | None, httpx.Client],
        cached_size: int | None,
    ) -> tuple[int, int] | None:
        """One of :meth:`probe`'s asks, each hop guarded; ``None`` when it learnt no size."""
        url = spec.url
        for _ in range(MAX_REDIRECTS + 1):
            if url_safety_problem(
                url,
                f"@fetch {spec.name}",
                allowed_hosts=self._allowed_hosts,
                allow_local=self._allow_local,
            ):
                return None
            # Streamed so a GET's body is never read.
            with self._client_for(url, clients).stream(
                method, url, headers=headers, follow_redirects=False
            ) as response:
                location = response.headers.get("location")
                if response.status_code in (301, 302, 303, 307, 308) and location:
                    url = str(response.url.join(location))
                    continue
                if response.status_code == 304 and cached_size is not None:
                    return cached_size, cached_size
                if response.status_code == 206:
                    total = response.headers.get("content-range", "").rpartition("/")[2]
                    return (int(total), 0) if total.isdigit() else None
                length = response.headers.get("content-length", "")
                if response.status_code != 200 or not length.isdigit():
                    return None
                return int(length), 0
        return None

    def recorded(self, url: str) -> FetchedBytes | None:
        """The bytes last read from *url*, if they are still cached. No network."""
        return self._cached(self._index().get(url))

    def fingerprint(self, spec: FetchSpec, *, max_age: float | None = None) -> str:
        """The provenance component, for staleness. Never raises.

        A pin is its own fingerprint. Anything unresolvable gets a unique one, as an
        unreachable ``@table`` does: the cell shows stale and runs, and the run reports
        why. A URL nothing has read yet counts as unresolvable: only a run makes the
        first request, so opening or editing a notebook sends none to the URLs it names.
        """
        if spec.sha256:
            return f"{spec.name}:fetch:{spec.url}:{spec.sha256}"
        unresolved = f"{spec.name}:fetch:unresolved:{nonce.unresolved_nonce()}"
        if self.recorded(spec.url) is None:
            return unresolved
        try:
            return self.resolve(spec, max_age=max_age).fingerprint(spec)
        except FetchError:
            return unresolved

    # --- internals ---

    def _download(
        self, spec: FetchSpec, record: dict | None, *, waits: tuple[float, ...] = ()
    ) -> FetchedBytes:
        headers: dict[str, str] = {}
        cached = self._cached(record)
        if record and cached is not None:
            if record.get("etag"):
                headers["If-None-Match"] = record["etag"]
            if record.get("last_modified"):
                headers["If-Modified-Since"] = record["last_modified"]

        clients: dict[str | None, httpx.Client] = {}
        partial = self.root / f".partial-{os.getpid()}-{id(spec)}"
        try:
            url = spec.url
            redirects = 0
            while redirects <= MAX_REDIRECTS:
                # Check every hop: a public host can redirect to 169.254.169.254.
                problem = url_safety_problem(
                    url,
                    f"@fetch {spec.name}",
                    allowed_hosts=self._allowed_hosts,
                    allow_local=self._allow_local,
                )
                if problem is not None:
                    raise FetchError(problem)
                client = self._client_for(url, clients)
                with client.stream("GET", url, headers=headers, follow_redirects=False) as response:
                    if response.status_code in (301, 302, 303, 307, 308):
                        location = response.headers.get("location")
                        if not location:
                            raise FetchError(
                                f"@fetch {spec.name}: {url} redirected without a location"
                            )
                        url = str(response.url.join(location))
                        redirects += 1
                        continue
                    if response.status_code == 304 and cached is not None:
                        self._record(spec.url, cached.sha256, response, record)
                        return cached
                    if response.status_code in BUSY_STATUSES and waits:
                        wait = max(_retry_after(response) or 0.0, waits[0])
                        if wait <= self._patience:
                            self._patience -= wait
                            waits = waits[1:]
                            time.sleep(wait)
                            continue
                    if response.status_code != 200:
                        raise FetchError(
                            f"@fetch {spec.name}: {spec.url} answered HTTP {response.status_code}"
                            + _too_busy(response)
                        )
                    sha = self._stream_to(partial, response, spec)
                    target = self._blob_path(sha, spec.url)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(partial, target)
                    entry = self._record(spec.url, sha, response, None, filename=target.name)
                    return FetchedBytes(
                        path=target, sha256=sha, fetched_at=entry["fetched_at"], downloaded=True
                    )
            raise FetchError(
                f"@fetch {spec.name}: {spec.url} redirected more than {MAX_REDIRECTS} times"
            )
        # A malformed URL (``:80a``, ``[::1``) raises InvalidURL / ValueError, not HTTPError.
        # ImportError: a socks proxy without httpx's socks extra.
        except (httpx.HTTPError, httpx.InvalidURL, ValueError, ImportError) as exc:
            # The failing hop's proxy too: a client that failed to build is not in ``clients``.
            try:
                hop_proxy = _environment_proxy(url)
            except ValueError:  # the URL itself is what failed
                hop_proxy = None
            reason = _without_proxy_credentials(str(exc), [*clients, hop_proxy])
            raise FetchError(
                f"@fetch {spec.name}: could not download {spec.url}: {reason}"
            ) from exc
        finally:
            partial.unlink(missing_ok=True)
            for client in clients.values():
                client.close()

    def _client_for(self, url: str, clients: dict[str | None, httpx.Client]) -> httpx.Client:
        """The client for one hop, built once per proxy and kept in *clients* for closing."""
        if self._client is not None:
            return self._client
        # Personal mode's unguarded client reads the proxy variables itself.
        proxy = None if self._allow_local else _environment_proxy(url)
        if proxy not in clients:
            if proxy is not None:
                # The proxy is the egress control for this hop: it is sent the host name
                # and resolves it, so a proxy that admits hosts by name can decide. The
                # per-hop check above still refuses a private address before it is asked.
                clients[proxy] = httpx.Client(timeout=FETCH_TIMEOUT_SECONDS, proxy=proxy)
            else:
                clients[proxy] = httpx.Client(
                    timeout=FETCH_TIMEOUT_SECONDS,
                    # The per-hop check resolves the host; this pins the connection to an
                    # address that passed the same rule.
                    transport=guarded_transport(
                        allowed_hosts=self._allowed_hosts, allow_local=self._allow_local
                    ),
                )
        return clients[proxy]

    def _stream_to(self, partial: Path, response: httpx.Response, spec: FetchSpec) -> str:
        self.root.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256()
        size = 0
        with open(partial, "wb") as out:
            for chunk in response.iter_bytes():
                size += len(chunk)
                if size > MAX_FETCH_BYTES:
                    raise FetchError(
                        f"@fetch {spec.name}: {spec.url} exceeds {MAX_FETCH_BYTES} bytes"
                    )
                digest.update(chunk)
                out.write(chunk)
        return digest.hexdigest()

    def _blob_path(self, sha: str, url: str) -> Path:
        return self._contained(sha, _safe_filename(Path(urlparse(url).path).name))

    def _cached(self, record: dict | None) -> FetchedBytes | None:
        if not record:
            return None
        sha = str(record.get("sha256", ""))
        if not _SHA256.fullmatch(sha):
            return None
        try:
            path = self._contained(sha, _safe_filename(str(record.get("filename", ""))))
        except FetchError:
            return None
        if not path.is_file():
            return None
        return FetchedBytes(path=path, sha256=sha, fetched_at=record.get("fetched_at"))

    def _contained(self, sha: str, filename: str) -> Path:
        """``<root>/<sha>/<filename>``, refused unless it stays under the root.

        Neither the URL-derived name nor the on-disk index is trusted.
        """
        if not _SHA256.fullmatch(sha):
            raise FetchError(f"not a sha256 digest: {sha!r}")
        root = self.root.resolve()
        path = (root / sha / filename).resolve()
        if not path.is_relative_to(root / sha):
            raise FetchError(f"fetched file name {filename!r} leaves the fetch cache")
        return path

    def _index_path(self) -> Path:
        return self.root / "index.json"

    def _index(self) -> dict[str, dict]:
        path = self._index_path()
        if not path.exists():
            return {}
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            # A damaged index only costs a re-download; it must not block opening.
            return {}

    def _record(
        self,
        url: str,
        sha: str,
        response: httpx.Response,
        previous: dict | None,
        *,
        filename: str | None = None,
    ) -> dict:
        """Record what *url* served; return the entry written."""
        now = self._clock()
        entry = dict(previous or {})
        entry.update(
            {
                "sha256": sha,
                "filename": filename or entry.get("filename"),
                "checked_at": now,
                "etag": response.headers.get("etag") or entry.get("etag"),
                "last_modified": response.headers.get("last-modified")
                or entry.get("last_modified"),
            }
        )
        if filename is not None:
            entry["fetched_at"] = now
        self.root.mkdir(parents=True, exist_ok=True)
        # The staleness thread and the executor both record: serialize the
        # read-modify-write, and give each write its own temp file.
        with _INDEX_LOCK:
            index = self._index()
            index[url] = entry
            fd, tmp = tempfile.mkstemp(dir=self.root, prefix=".index-", suffix=".tmp")
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as out:
                    out.write(json.dumps(index, indent=2, sort_keys=True))
                os.replace(tmp, self._index_path())
            finally:
                Path(tmp).unlink(missing_ok=True)
        return entry
