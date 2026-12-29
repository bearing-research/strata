"""``@fetch``: the bytes a cell reads from a URL, recorded as an input."""

from __future__ import annotations

import hashlib
import http.server
import threading
import time
from email.utils import formatdate
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest

from strata.notebook import fetch as fetch_module
from strata.notebook.annotations import parse_annotations
from strata.notebook.fetch import FetchCache, FetchError, FetchPinMismatch
from strata.notebook.models import FetchSpec


def _outputs(manager, cell_id):
    """A cell's stored variables, without the record of what its run printed."""
    return [item for item in manager.list_cell_artifacts(cell_id) if item[0] != "__console__"]


class _Origin:
    """A small HTTP server whose bytes the test can change, and which honours
    ``If-None-Match`` so a conditional check is observable."""

    def __init__(self):
        self.body = b"zone,borough\n1,Queens\n"
        self.requests: list[tuple[str, dict[str, str]]] = []
        self.methods: list[str] = []
        self.redirect_to: str | None = None
        # Answered in turn before anything else: a status, and a ``Retry-After`` or none.
        self.busy: list[tuple[int, str | None]] = []
        # As a pre-signed GET URL does: a HEAD is signed for another method, and fails.
        self.refuse_head = False
        origin = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_HEAD(self):  # noqa: N802
                if origin.refuse_head:
                    origin.methods.append(self.command)
                    self.send_response(403)
                    self.end_headers()
                    return
                self.do_GET()

            def do_GET(self):  # noqa: N802
                origin.requests.append((self.path, dict(self.headers)))
                origin.methods.append(self.command)
                if origin.busy:
                    status, after = origin.busy.pop(0)
                    self.send_response(status)
                    if after is not None:
                        self.send_header("Retry-After", after)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if origin.redirect_to and self.path == "/redirect":
                    self.send_response(302)
                    self.send_header("Location", origin.redirect_to)
                    self.end_headers()
                    return
                etag = '"' + hashlib.sha256(origin.body).hexdigest()[:16] + '"'
                if self.headers.get("If-None-Match") == etag:
                    self.send_response(304)
                    self.send_header("ETag", etag)
                    self.end_headers()
                    return
                if self.headers.get("Range") == "bytes=0-0":
                    self.send_response(206)
                    self.send_header("ETag", etag)
                    self.send_header("Content-Range", f"bytes 0-0/{len(origin.body)}")
                    self.send_header("Content-Length", "1")
                    self.end_headers()
                    self.wfile.write(origin.body[:1])
                    return
                self.send_response(200)
                self.send_header("ETag", etag)
                self.send_header("Content-Length", str(len(origin.body)))
                self.end_headers()
                if self.command == "GET":
                    self.wfile.write(origin.body)

            def log_message(self, *args):
                return None

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def url(self, path: str = "/zones.csv") -> str:
        return f"http://127.0.0.1:{self.server.server_address[1]}{path}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def origin():
    server = _Origin()
    yield server
    server.close()


def _cache(tmp_path: Path, clock=None) -> FetchCache:
    kwargs = {"allowed_hosts": ("127.0.0.1",)}
    if clock is not None:
        kwargs["clock"] = clock
    return FetchCache(tmp_path, **kwargs)


class TestAnnotation:
    def test_the_declaration_parses_with_its_options(self):
        digest = "ab" * 32
        (spec,) = parse_annotations(
            f"# @fetch zones https://x.org/zones.csv sha256={digest} refetch=never\nx = 1", "python"
        ).fetches

        assert (spec.name, spec.url, spec.sha256, spec.refetch) == (
            "zones",
            "https://x.org/zones.csv",
            digest,
            "never",
        )

    @pytest.mark.parametrize(
        "written",
        [
            "10.5061/dryad.8515",
            "doi:10.5061/dryad.8515",
            "https://doi.org/10.5061/dryad.8515",
            "http://dx.doi.org/10.5061/dryad.8515",
            "https://doi.org/10.5061%2Fdryad.8515",
        ],
    )
    def test_a_doi_is_kept_bare_however_it_was_pasted(self, written):
        (spec,) = parse_annotations(
            f"# @fetch zones https://x.org/zones.csv doi={written}\nx = 1", "python"
        ).fetches

        assert spec.doi == "10.5061/dryad.8515"

    @pytest.mark.parametrize(
        "value",
        [
            "zones",
            "z https://x.org/a doi=dryad.8515",
            "z https://x.org/a doi=",
            "1bad https://x.org/a",
            "zones https://x.org/a refetch=sometimes",
            "z u sha256=nothex",
        ],
    )
    def test_a_malformed_declaration_is_ignored(self, value):
        assert parse_annotations(f"# @fetch {value}\nx = 1", "python").fetches == []


class TestTheCache:
    def test_bytes_are_stored_by_digest_under_the_urls_file_name(self, tmp_path, origin):
        fetched = _cache(tmp_path).resolve(FetchSpec(name="zones", url=origin.url()))

        assert fetched.sha256 == hashlib.sha256(origin.body).hexdigest()
        assert fetched.path == tmp_path / ".strata" / "fetch" / fetched.sha256 / "zones.csv"
        assert fetched.path.read_bytes() == origin.body

    @pytest.mark.parametrize("path", ["/..", "/a/%2e%2e", "/.hidden", "/"])
    def test_a_hostile_file_name_stays_inside_its_digest_directory(self, tmp_path, origin, path):
        fetched = _cache(tmp_path).resolve(FetchSpec(name="zones", url=origin.url(path)))

        digest_dir = (tmp_path / ".strata" / "fetch" / fetched.sha256).resolve()
        assert fetched.path.parent == digest_dir
        assert fetched.path.read_bytes() == origin.body

    @pytest.fixture
    def waited(self, monkeypatch):
        waited: list[float] = []
        monkeypatch.setattr(fetch_module.time, "sleep", waited.append)
        return waited

    @pytest.mark.parametrize(
        ("after", "wait"),
        [(None, 1.0), ("2", 2.0), ("0", 1.0), ("in 20 s", 20.0), ("20 s ago", 1.0), ("soon", 1.0)],
    )
    def test_a_run_waits_for_a_busy_host_as_long_as_it_asks(
        self, tmp_path, origin, waited, after, wait
    ):
        """In seconds or as a time, and never less than the run would have on its own."""
        if after in ("in 20 s", "20 s ago"):
            after = formatdate(time.time() + (20 if after == "in 20 s" else -20), usegmt=True)
        origin.busy = [(429, after)]
        fetched = _cache(tmp_path).resolve(FetchSpec(name="zones", url=origin.url()), max_age=0)

        assert fetched.path.read_bytes() == origin.body
        assert waited == [pytest.approx(wait, abs=1.5 if wait == 20.0 else 0)]

    @pytest.mark.parametrize(
        ("busy", "said", "times"),
        [
            ([(429, None)] * 4, "Run the cell again in a while", [1.0, 3.0, 9.0]),
            ([(429, "0")] * 4, "Run the cell again in a while", [1.0, 3.0, 9.0]),
            ([(503, "3600")], "Run the cell again in 3600 seconds", []),
            ([(500, None)], "answered HTTP 500$", []),
        ],
    )
    def test_a_host_that_stays_busy_fails_the_run_and_says_when_to_come_back(
        self, tmp_path, origin, waited, busy, said, times
    ):
        origin.busy = busy
        with pytest.raises(FetchError, match=said):
            _cache(tmp_path).resolve(FetchSpec(name="zones", url=origin.url()), max_age=0)
        assert waited == times

    def test_a_run_waits_a_minute_in_all(self, tmp_path, origin, waited):
        """A cell may read many files from one host."""
        cache = _cache(tmp_path)
        for name in ("zones", "trips"):
            origin.busy = [(429, "25")]
            cache.resolve(FetchSpec(name=name, url=origin.url(f"/{name}.csv")), max_age=0)
        origin.busy = [(429, "25")]
        with pytest.raises(FetchError, match="HTTP 429"):
            cache.resolve(FetchSpec(name="fares", url=origin.url("/fares.csv")), max_age=0)
        assert waited == [25.0, 25.0]

    def test_staleness_never_waits_for_a_busy_host(self, tmp_path, origin, waited):
        """It is worked out on every edit."""
        now = [1000.0]
        cache = _cache(tmp_path, clock=lambda: now[0])
        spec = FetchSpec(name="zones", url=origin.url())
        cache.resolve(spec)
        now[0] += 3600
        origin.busy = [(429, "1")]
        assert ":unresolved:" in cache.fingerprint(spec)
        assert waited == []

    def test_a_tampered_index_entry_is_not_followed(self, tmp_path, origin):
        import json

        cache = _cache(tmp_path)
        spec = FetchSpec(name="zones", url=origin.url(), refetch="never")
        cache.resolve(spec)
        index_path = tmp_path / ".strata" / "fetch" / "index.json"
        index = json.loads(index_path.read_text())
        digest = index[origin.url()]["sha256"]
        # A file where the tampered entry points, so following it would succeed.
        outside = tmp_path / "outside"
        outside.write_bytes(b"not the fetched bytes")
        index[origin.url()]["filename"] = "../../../outside"
        index_path.write_text(json.dumps(index))
        assert (tmp_path / ".strata" / "fetch" / digest / "../../../outside").resolve() == outside

        again = cache.resolve(spec)

        assert again.path.is_relative_to((tmp_path / ".strata" / "fetch").resolve())

    def test_within_the_recheck_interval_the_url_is_not_asked_again(self, tmp_path, origin):
        """Staleness recomputes on every edit; a request per keystroke would be
        worse than the problem."""
        now = [1000.0]
        cache = _cache(tmp_path, clock=lambda: now[0])
        spec = FetchSpec(name="zones", url=origin.url())
        cache.resolve(spec)

        now[0] += fetch_module.STALE_CHECK_SECONDS / 2
        cache.resolve(spec)

        assert len(origin.requests) == 1

    def test_after_the_interval_the_check_is_conditional(self, tmp_path, origin):
        now = [1000.0]
        cache = _cache(tmp_path, clock=lambda: now[0])
        spec = FetchSpec(name="zones", url=origin.url())
        first = cache.resolve(spec)

        now[0] += fetch_module.STALE_CHECK_SECONDS + 1
        second = cache.resolve(spec)

        assert second == first
        assert "If-None-Match" in origin.requests[-1][1]

    def test_only_the_resolve_that_downloads_says_so(self, tmp_path, origin):
        """Amber item 89: a fetch's bytes moved only when this check downloaded them."""
        cache = _cache(tmp_path)
        spec = FetchSpec(name="zones", url=origin.url())

        first = cache.resolve(spec)
        revalidated = cache.resolve(spec, max_age=0)
        origin.body = b"zone,borough\n1,Brooklyn\n"
        changed = cache.resolve(spec, max_age=0)

        assert [first.downloaded, revalidated.downloaded, changed.downloaded] == [
            True,
            False,
            True,
        ]

    def test_moved_bytes_are_a_new_digest(self, tmp_path, origin):
        cache = _cache(tmp_path)
        spec = FetchSpec(name="zones", url=origin.url())
        before = cache.resolve(spec)

        origin.body = b"zone,borough\n1,Brooklyn\n"
        after = cache.resolve(spec, max_age=0)

        assert after.sha256 != before.sha256
        assert after.path.read_bytes() == origin.body
        assert before.path.read_bytes() != origin.body, "the old bytes stay where they were"

    def test_never_uses_what_is_cached(self, tmp_path, origin):
        cache = _cache(tmp_path)
        spec = FetchSpec(name="zones", url=origin.url(), refetch="never")
        cache.resolve(spec)
        origin.body = b"changed"

        cache.resolve(spec, max_age=0)

        assert len(origin.requests) == 1

    def test_always_downloads_ignoring_validators(self, tmp_path, origin):
        cache = _cache(tmp_path)
        spec = FetchSpec(name="zones", url=origin.url(), refetch="always")
        cache.resolve(spec)
        cache.resolve(spec)

        assert len(origin.requests) == 2
        assert "If-None-Match" not in origin.requests[-1][1]

    @pytest.mark.parametrize("url", ["http://localhost:80a/x.csv", "http://[::1/x.csv"])
    def test_a_malformed_url_is_a_fetch_error(self, tmp_path, url):
        cache = FetchCache(tmp_path, allow_local=True)
        spec = FetchSpec(name="zones", url=url)

        with pytest.raises(FetchError, match="could not download"):
            cache.resolve(spec)
        assert cache.fingerprint(spec).startswith("zones:fetch:unresolved:")

    def test_a_corrupt_index_is_treated_as_empty(self, tmp_path, origin):
        index_path = tmp_path / ".strata" / "fetch" / "index.json"
        index_path.parent.mkdir(parents=True)
        index_path.write_text('{"a": 1}\n}')
        cache = _cache(tmp_path)
        spec = FetchSpec(name="zones", url=origin.url())

        assert cache.recorded(origin.url()) is None
        fetched = cache.resolve(spec)

        assert fetched.path.read_bytes() == origin.body
        assert cache.recorded(origin.url()) == fetched

    def test_concurrent_records_all_land(self, tmp_path):
        """The staleness thread and the executor record into one index at once."""
        import json

        response = SimpleNamespace(headers={})
        digest = "ab" * 32
        threads_n, writes_n = 8, 25
        errors: list[BaseException] = []
        start = threading.Barrier(threads_n)

        def writer(t: int) -> None:
            cache = FetchCache(tmp_path)
            start.wait()
            try:
                for i in range(writes_n):
                    cache._record(f"https://x.org/{t}/{i}", digest, response, None, filename="f")
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=writer, args=(t,)) for t in range(threads_n)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert errors == []
        index = json.loads((tmp_path / ".strata" / "fetch" / "index.json").read_text())
        assert len(index) == threads_n * writes_n
        assert list((tmp_path / ".strata" / "fetch").glob("*.tmp")) == []


class TestPins:
    def test_a_pin_that_matches_needs_no_network(self, tmp_path, origin):
        cache = _cache(tmp_path)
        digest = cache.resolve(FetchSpec(name="zones", url=origin.url())).sha256
        pinned = FetchSpec(name="zones", url=origin.url(), sha256=digest)

        cache.resolve(pinned, max_age=0)

        assert len(origin.requests) == 1
        assert cache.fingerprint(pinned) == f"zones:fetch:{origin.url()}:{digest}"

    def test_bytes_that_differ_from_the_pin_fail_with_both_digests(self, tmp_path, origin):
        pin = "0" * 64
        spec = FetchSpec(name="zones", url=origin.url(), sha256=pin)

        with pytest.raises(FetchPinMismatch) as caught:
            _cache(tmp_path).resolve(spec)

        assert pin in str(caught.value)
        assert hashlib.sha256(origin.body).hexdigest() in str(caught.value)


class TestPinning:
    """Writing ``sha256=`` into the annotation, so nobody copies a digest by hand."""

    def test_the_pin_is_written_and_other_options_kept(self):
        from strata.notebook.annotations import pin_fetch_directives

        source = (
            "# @name zones\n"
            "# @fetch zones https://x.test/z.csv refetch=never\n"
            "# @fetch other https://x.test/o.csv\n"
            "rows = 1\n"
        )

        pinned = pin_fetch_directives(source, {"zones": "a" * 64})

        (spec, other) = parse_annotations(pinned, "python").fetches
        assert (spec.name, spec.sha256, spec.refetch) == ("zones", "a" * 64, "never")
        assert other.sha256 is None
        assert pinned.endswith("rows = 1\n")
        assert pinned.splitlines()[0] == "# @name zones"

    def test_an_existing_pin_is_replaced(self):
        from strata.notebook.annotations import pin_fetch_directives

        source = f"# @fetch zones https://x.test/z.csv sha256={'a' * 64}\nrows = 1"

        pinned = pin_fetch_directives(source, {"zones": "b" * 64})

        assert pinned.count("sha256=") == 1
        assert parse_annotations(pinned, "python").fetches[0].sha256 == "b" * 64

    def _notebook(self, tmp_path, url: str):
        from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

        nb = create_notebook(tmp_path, "Pinning", initialize_environment=False)
        add_cell_to_notebook(nb, "c1", None)
        write_cell(nb, "c1", f"# @fetch zones {url} refetch=never\nrows = 1\n")
        return nb

    def test_the_command_pins_to_the_bytes_last_downloaded(self, tmp_path, origin, capsys):
        import json

        from strata.notebook.cli import cell_pin_fetch_main

        nb = self._notebook(tmp_path, origin.url())
        digest = (
            FetchCache(nb, allowed_hosts=("127.0.0.1",))
            .resolve(FetchSpec(name="zones", url=origin.url()))
            .sha256
        )
        args = SimpleNamespace(
            notebook_dir=str(nb), cell_id="c1", names=[], author=None, format="json"
        )

        assert cell_pin_fetch_main(args) == 0

        out = json.loads(capsys.readouterr().out)
        assert out["pinned"] == [{"name": "zones", "url": origin.url(), "sha256": digest}]
        source = (nb / "cells" / "c1.py").read_text()
        (spec,) = parse_annotations(source, "python").fetches
        assert (spec.sha256, spec.refetch) == (digest, "never")

    def test_nothing_downloaded_is_refused_and_the_cell_is_untouched(self, tmp_path, capsys):
        from strata.notebook.cli import cell_pin_fetch_main

        nb = self._notebook(tmp_path, "https://x.test/z.csv")
        before = (nb / "cells" / "c1.py").read_text()
        args = SimpleNamespace(
            notebook_dir=str(nb), cell_id="c1", names=["zones"], author=None, format="json"
        )

        assert cell_pin_fetch_main(args) == 2
        assert "run the cell first" in capsys.readouterr().err
        assert (nb / "cells" / "c1.py").read_text() == before

    def test_an_unknown_name_is_refused(self, tmp_path, capsys):
        from strata.notebook.cli import cell_pin_fetch_main

        nb = self._notebook(tmp_path, "https://x.test/z.csv")
        args = SimpleNamespace(
            notebook_dir=str(nb), cell_id="c1", names=["nope"], author=None, format="json"
        )

        assert cell_pin_fetch_main(args) == 2
        assert "nope" in capsys.readouterr().err


class TestTheGuard:
    def test_a_private_address_is_refused_unless_its_host_is_named(self, tmp_path, origin):
        with pytest.raises(FetchError, match="non-routable"):
            FetchCache(tmp_path).resolve(FetchSpec(name="zones", url=origin.url()))

        assert origin.requests == []

    def test_personal_mode_may_fetch_from_its_own_machine(self, tmp_path, origin):
        """The guard asks whether a URL crosses a trust boundary.

        On one person's laptop ``http://localhost:8000/data.csv`` is their own dev server, and
        refusing it protects nobody.
        """
        allowed, allow_local = fetch_module.guard_settings(
            SimpleNamespace(deployment_mode="personal", notebook_fetch_allowed_hosts=[])
        )
        assert allow_local is True

        fetched = FetchCache(tmp_path, allowed_hosts=allowed, allow_local=allow_local).resolve(
            FetchSpec(name="zones", url=origin.url())
        )

        assert fetched.path.read_bytes() == origin.body

    def test_a_service_deployment_keeps_the_guard(self, tmp_path, origin):
        """Where more than one person can reach the server, the address a URL
        resolves to is exactly the question."""
        allowed, allow_local = fetch_module.guard_settings(
            SimpleNamespace(deployment_mode="service", notebook_fetch_allowed_hosts=[])
        )
        assert allow_local is False

        with pytest.raises(FetchError, match="non-routable"):
            FetchCache(tmp_path, allowed_hosts=allowed, allow_local=allow_local).resolve(
                FetchSpec(name="zones", url=origin.url())
            )

        assert origin.requests == []

    def test_a_redirect_is_checked_hop_by_hop(self, tmp_path, origin):
        """A permitted host that redirects to the metadata service is the
        request the guard exists to refuse."""
        origin.redirect_to = "http://169.254.169.254/latest/meta-data/"

        with pytest.raises(FetchError, match="169.254.169.254"):
            _cache(tmp_path).resolve(FetchSpec(name="zones", url=origin.url("/redirect")))

    def test_a_name_that_rebinds_to_loopback_after_the_check_is_not_fetched(
        self, tmp_path, origin, rebinding_dns
    ):
        """DNS rebinding: the check sees a public address, the connection would
        see 127.0.0.1, where the origin listens. The connection is held to an
        address its own lookup validated, so the origin is never reached."""
        port = origin.server.server_address[1]
        rebinding_dns.answers["rebind.test"] = [["93.184.216.34"], ["127.0.0.1"]]

        with pytest.raises(FetchError, match="non-routable address 127.0.0.1"):
            FetchCache(tmp_path).resolve(
                FetchSpec(name="zones", url=f"http://rebind.test:{port}/zones.csv")
            )

        assert origin.requests == []

    def test_a_redirect_to_a_permitted_host_is_followed(self, tmp_path, origin):
        origin.redirect_to = origin.url()

        fetched = _cache(tmp_path).resolve(FetchSpec(name="zones", url=origin.url("/redirect")))

        assert fetched.path.read_bytes() == origin.body
        assert [path for path, _ in origin.requests] == ["/redirect", "/zones.csv"]

    def test_only_http_is_fetched(self, tmp_path):
        with pytest.raises(FetchError, match="scheme"):
            _cache(tmp_path).resolve(FetchSpec(name="zones", url="file:///etc/passwd"))

    def test_an_unresolvable_fetch_fingerprints_uniquely_and_never_raises(self, tmp_path):
        spec = FetchSpec(name="zones", url="file:///etc/passwd")
        cache = _cache(tmp_path)

        assert cache.fingerprint(spec) != cache.fingerprint(spec)

    def test_a_url_never_read_is_not_requested_for_a_fingerprint(self, tmp_path, origin):
        spec = FetchSpec(name="zones", url=origin.url())
        cache = _cache(tmp_path)

        assert cache.fingerprint(spec) != cache.fingerprint(spec)
        assert origin.requests == []


class _EgressProxy:
    """A forward proxy that admits hosts by name, as an egress allowlist does.

    An admitted plain-HTTP request is answered by the proxy itself, standing in for
    the origin it would forward to.
    """

    _PROXY_VARIABLES = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY")

    def __init__(self, monkeypatch, admits: set[str]):
        self.body = b"zone,borough\n2,Bronx\n"
        self.requests: list[tuple[str, str]] = []
        proxy = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def _refuse_or_serve(self, host: str) -> None:
                proxy.requests.append((self.command, self.path))
                if host not in admits:
                    self.send_response(403)
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(proxy.body)))
                self.end_headers()
                self.wfile.write(proxy.body)

            def do_CONNECT(self):  # noqa: N802
                self._refuse_or_serve(self.path.rsplit(":", 1)[0])

            def do_GET(self):  # noqa: N802
                self._refuse_or_serve(urlparse(self.path).hostname or "")

            def log_message(self, *args):
                return None

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        for name in self._PROXY_VARIABLES:
            monkeypatch.delenv(name, raising=False)
            monkeypatch.delenv(name.lower(), raising=False)
        address = f"http://127.0.0.1:{self.server.server_address[1]}"
        monkeypatch.setenv("HTTP_PROXY", address)
        monkeypatch.setenv("HTTPS_PROXY", address)

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def egress_proxy(monkeypatch):
    proxies: list[_EgressProxy] = []

    def start(admits: set[str]) -> _EgressProxy:
        proxies.append(_EgressProxy(monkeypatch, admits))
        return proxies[-1]

    yield start
    for proxy in proxies:
        proxy.close()


class TestThroughAnEgressProxy:
    """Under the guard, the environment's proxy carries the fetch (Amber item 68)."""

    def test_a_proxy_that_admits_the_host_serves_the_fetch(
        self, tmp_path, egress_proxy, rebinding_dns
    ):
        proxy = egress_proxy(admits={"data.test"})
        rebinding_dns.answers["data.test"] = [["93.184.216.34"]]

        fetched = FetchCache(tmp_path).resolve(
            FetchSpec(name="zones", url="http://data.test/zones.csv")
        )

        assert fetched.path.read_bytes() == proxy.body
        # By name, so a proxy that admits hosts by name can decide.
        assert proxy.requests == [("GET", "http://data.test/zones.csv")]

    def test_a_proxy_that_refuses_the_host_fails_the_fetch(
        self, tmp_path, egress_proxy, rebinding_dns
    ):
        proxy = egress_proxy(admits=set())
        rebinding_dns.answers["blocked.test"] = [["93.184.216.34"]]

        with pytest.raises(FetchError, match="403"):
            FetchCache(tmp_path).resolve(
                FetchSpec(name="zones", url="https://blocked.test/zones.csv")
            )

        assert proxy.requests == [("CONNECT", "blocked.test:443")]

    def test_a_private_address_is_refused_before_the_proxy_is_asked(
        self, tmp_path, egress_proxy, origin
    ):
        proxy = egress_proxy(admits={"127.0.0.1"})

        with pytest.raises(FetchError, match="non-routable"):
            FetchCache(tmp_path).resolve(FetchSpec(name="zones", url=origin.url()))

        assert proxy.requests == []
        assert origin.requests == []

    def test_a_proxy_named_without_a_scheme_is_an_http_proxy(
        self, tmp_path, egress_proxy, rebinding_dns, monkeypatch
    ):
        """``user:pass@host:port`` is how curl and httpx read it; refusing it broke every fetch
        and put the password in the cell's error."""
        proxy = egress_proxy(admits={"data.test"})
        port = proxy.server.server_address[1]
        monkeypatch.setenv("HTTP_PROXY", f"alice:s3cret@127.0.0.1:{port}")
        rebinding_dns.answers["data.test"] = [["93.184.216.34"]]

        fetched = FetchCache(tmp_path).resolve(
            FetchSpec(name="zones", url="http://data.test/zones.csv")
        )

        assert fetched.path.read_bytes() == proxy.body
        assert proxy.requests == [("GET", "http://data.test/zones.csv")]

    def test_a_proxy_error_never_shows_the_proxys_credentials(
        self, tmp_path, egress_proxy, rebinding_dns, monkeypatch
    ):
        egress_proxy(admits=set())
        # A scheme httpx does not speak fails before any request, naming the proxy URL.
        monkeypatch.setenv("HTTPS_PROXY", "ftp://alice:s3cret@127.0.0.1:1")
        rebinding_dns.answers["data.test"] = [["93.184.216.34"]]

        with pytest.raises(FetchError) as caught:
            FetchCache(tmp_path).resolve(FetchSpec(name="zones", url="https://data.test/zones.csv"))

        assert "s3cret" not in str(caught.value)
        assert "alice" not in str(caught.value)

    def test_a_no_proxy_host_connects_directly(
        self, tmp_path, egress_proxy, rebinding_dns, origin, monkeypatch
    ):
        proxy = egress_proxy(admits={"data.test"})
        monkeypatch.setenv("NO_PROXY", "data.test")
        rebinding_dns.answers["data.test"] = [["127.0.0.1"]]
        port = origin.server.server_address[1]

        fetched = FetchCache(tmp_path, allowed_hosts=("data.test",)).resolve(
            FetchSpec(name="zones", url=f"http://data.test:{port}/zones.csv")
        )

        assert fetched.path.read_bytes() == origin.body
        assert proxy.requests == []


class TestInACell:
    def _session(self, tmp_path, source, monkeypatch, *, upstream=None):
        from strata.notebook.parser import parse_notebook
        from strata.notebook.session import NotebookSession
        from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

        monkeypatch.setattr(
            "strata.server._state",
            SimpleNamespace(
                config=SimpleNamespace(
                    deployment_mode="personal", notebook_fetch_allowed_hosts=["127.0.0.1"]
                )
            ),
        )
        nb = create_notebook(tmp_path, "Fetching")
        if upstream is not None:
            add_cell_to_notebook(nb, "c0", None)
            write_cell(nb, "c0", upstream)
        add_cell_to_notebook(nb, "c1", None if upstream is None else "c0")
        write_cell(nb, "c1", source)
        add_cell_to_notebook(nb, "c2", "c1")
        write_cell(nb, "c2", "n = rows")
        session = NotebookSession(parse_notebook(nb), nb)
        session.refresh_environment_runtime()
        return session

    async def test_the_cell_reads_the_bytes_and_goes_stale_when_they_move(
        self, tmp_path, origin, monkeypatch
    ):
        from strata.notebook.executor import CellExecutor

        source = (
            f"# @fetch zones {origin.url()}\n"
            "rows = len(zones.read_text().splitlines())\n"
            "print(zones.name)"
        )
        session = self._session(tmp_path, source, monkeypatch)
        # Opening the notebook and computing staleness request nothing; the run does.
        assert session.compute_staleness()["c1"].status.value != "ready"
        assert origin.requests == []

        first = await CellExecutor(session).execute_cell("c1", source)
        assert first.success, first.error
        assert "zones.csv" in first.stdout
        assert session.compute_staleness()["c1"].status.value == "ready"

        again = await CellExecutor(session).execute_cell("c1", source)
        assert again.cache_hit is True

        origin.body = b"zone,borough\n1,Queens\n2,Bronx\n"
        # The recheck interval has passed: staleness asks the URL again.
        monkeypatch.setattr(fetch_module, "STALE_CHECK_SECONDS", 0.0)
        assert session.compute_staleness()["c1"].status.value != "ready"

        moved = await CellExecutor(session).execute_cell("c1", source)
        assert moved.success, moved.error
        assert moved.cache_hit is False

    async def test_a_ready_cell_has_nothing_to_explain(self, tmp_path, origin, monkeypatch):
        """Causality agrees with staleness, which keys the fetched bytes too."""
        from strata.notebook.executor import CellExecutor

        source = f"# @fetch zones {origin.url()}\nrows = len(zones.read_text().splitlines())"
        session = self._session(tmp_path, source, monkeypatch)
        assert (await CellExecutor(session).execute_cell("c1", source)).success

        assert session.compute_staleness()["c1"].status.value == "ready"
        assert "c1" not in session.causality_map

    @pytest.mark.parametrize("dirname", ["My Notebooks", "café"])
    async def test_a_notebook_path_with_a_space_or_non_ascii_reads_the_bytes(
        self, tmp_path, origin, monkeypatch, dirname
    ):
        from strata.notebook.executor import CellExecutor

        parent = tmp_path / dirname
        parent.mkdir()
        source = f"# @fetch zones {origin.url()}\nrows = len(zones.read_text().splitlines())"
        session = self._session(parent, source, monkeypatch)

        result = await CellExecutor(session).execute_cell("c1", source)
        assert result.success, result.error

    async def test_a_pin_the_url_no_longer_matches_fails_the_cell_with_both_digests(
        self, tmp_path, origin, monkeypatch
    ):
        from strata.notebook.executor import CellExecutor

        pin = "1" * 64
        source = f"# @fetch zones {origin.url()} sha256={pin}\nrows = 1"
        session = self._session(tmp_path, source, monkeypatch)

        result = await CellExecutor(session).execute_cell("c1", source)

        assert result.success is False
        assert pin in result.error
        assert hashlib.sha256(origin.body).hexdigest() in result.error

    async def test_a_pin_mismatch_carries_a_code_on_every_surface(
        self, tmp_path, origin, monkeypatch
    ):
        """A client branches on the code, not on the wording of the message."""
        from strata.notebook.executor import CellExecutor
        from strata.notebook.ops import _run_result_from_wire
        from strata.notebook.ws import _execution_result_payload

        source = f"# @fetch zones {origin.url()} sha256={'1' * 64}\nrows = 1"
        session = self._session(tmp_path, source, monkeypatch)

        result = await CellExecutor(session).execute_cell("c1", source)

        assert result.error_code == "fetch_pin_mismatch"
        assert _execution_result_payload("c1", result)["error_code"] == "fetch_pin_mismatch"
        wire = result.to_dict()
        assert wire["error_code"] == "fetch_pin_mismatch"
        assert _run_result_from_wire(wire).error_code == "fetch_pin_mismatch"

    async def test_an_unreachable_fetch_is_not_a_pin_mismatch(self, tmp_path, monkeypatch):
        from strata.notebook.executor import CellExecutor

        # Port 1 refuses the connection at once.
        source = f"# @fetch zones http://127.0.0.1:1/zones.csv sha256={'1' * 64}\nrows = 1"
        session = self._session(tmp_path, source, monkeypatch)

        result = await CellExecutor(session).execute_cell("c1", source)

        assert result.success is False
        assert result.error_code is None
        assert "error_code" not in result.to_dict()

    async def test_the_artifact_records_when_the_bytes_were_downloaded(
        self, tmp_path, origin, monkeypatch
    ):
        """A recheck answered 304 keeps the original download time: the bytes are that old."""
        import json

        from strata.notebook.executor import CellExecutor

        source = f"# @fetch zones {origin.url()}\nrows = len(zones.read_bytes())"
        session = self._session(tmp_path, source, monkeypatch)
        assert (await CellExecutor(session).execute_cell("c1", source)).success
        index = json.loads((session.path / ".strata" / "fetch" / "index.json").read_text())
        downloaded = index[origin.url()]["fetched_at"]

        rerun = await CellExecutor(session).execute_cell_force("c1", source)

        assert rerun.success, rerun.error
        assert origin.requests[-1][1].get("If-None-Match")
        (node,) = [n for n in self._lineage_of(session, "c1").nodes if n.type == "fetch"]
        assert node.created_at == downloaded

    async def test_the_lineage_carries_the_datasets_doi(self, tmp_path, origin, monkeypatch):
        from strata.notebook.executor import CellExecutor

        source = f"# @fetch zones {origin.url()} doi=10.5061/dryad.8515\nrows = zones.read_text()"
        session = self._session(tmp_path, source, monkeypatch)

        result = await CellExecutor(session).execute_cell("c1", source)

        assert result.success, result.error
        (node,) = [n for n in self._lineage_of(session, "c1").nodes if n.type == "fetch"]
        assert (node.uri, node.doi) == (origin.url(), "10.5061/dryad.8515")

    @pytest.mark.parametrize(
        ("lines", "body", "variable"),
        [
            ("# @output_dir rows", "(rows / 'a.txt').write_text(zones.read_text())", "rows"),
            ("# @each item in items", "rows = zones.read_text() + item", "rows"),
        ],
    )
    async def test_a_folder_and_an_each_carry_it_too(
        self, tmp_path, origin, monkeypatch, lines, body, variable
    ):
        from strata.notebook.executor import CellExecutor
        from strata.services.artifact import ArtifactService

        source = f"# @fetch zones {origin.url()} doi=10.5061/dryad.8515\n{lines}\n{body}"
        session = self._session(tmp_path, source, monkeypatch, upstream="items = ['a', 'b']")

        result = await CellExecutor(session).execute_cell("c1", source)

        assert result.success, result.error
        manager = session.get_artifact_manager()
        stored = manager.artifact_store.get_latest_version(manager.cell_artifact_id("c1", variable))
        lineage = ArtifactService().build_lineage(
            manager.artifact_store,
            artifact=stored,
            artifact_id=stored.id,
            version=stored.version,
            tenant_filter=None,
            max_depth=0,
        )
        assert [n.doi for n in lineage.nodes if n.type == "fetch"] == ["10.5061/dryad.8515"]

    async def test_naming_the_dataset_later_reruns_nothing(self, tmp_path, origin, monkeypatch):
        from strata.notebook.executor import CellExecutor

        code = "\nrows = zones.read_text()"
        source = f"# @fetch zones {origin.url()}{code}"
        session = self._session(tmp_path, source, monkeypatch)
        assert (await CellExecutor(session).execute_cell("c1", source)).success

        again = await CellExecutor(session).execute_cell(
            "c1", f"# @fetch zones {origin.url()} doi=10.5061/dryad.8515{code}"
        )

        assert again.success and again.cache_hit

    @staticmethod
    def _lineage_of(session, cell_id: str):
        from strata.services.artifact import ArtifactService

        manager = session.get_artifact_manager()
        ((_, artifact),) = _outputs(manager, cell_id)
        return ArtifactService().build_lineage(
            manager.artifact_store,
            artifact=artifact,
            artifact_id=artifact.id,
            version=artifact.version,
            tenant_filter=None,
            max_depth=5,
        )

    async def test_the_artifact_records_the_url_and_the_digest_it_read(
        self, tmp_path, origin, monkeypatch
    ):
        from strata.notebook.executor import CellExecutor

        source = f"# @fetch zones {origin.url()}\nrows = len(zones.read_bytes())"
        session = self._session(tmp_path, source, monkeypatch)

        result = await CellExecutor(session).execute_cell("c1", source)

        assert result.success, result.error
        (node,) = [n for n in self._lineage_of(session, "c1").nodes if n.type == "fetch"]
        assert node.uri == origin.url()
        assert node.content_sha256 == hashlib.sha256(origin.body).hexdigest()

    async def test_the_digest_recorded_is_the_one_the_run_read(self, tmp_path, origin, monkeypatch):
        """A staleness check between the run and the store can record newer
        bytes in the cache; the artifact must still name the bytes it was made
        from."""
        from strata.notebook.executor import CellExecutor

        source = f"# @fetch zones {origin.url()}\nrows = len(zones.read_bytes())"
        session = self._session(tmp_path, source, monkeypatch)
        read = hashlib.sha256(origin.body).hexdigest()
        original = CellExecutor._store_outputs

        async def moved_in_between(self, *args, **kwargs):
            origin.body = b"zone,borough\n9,Elsewhere\n"
            _cache(session.path).resolve(FetchSpec(name="zones", url=origin.url()), max_age=0)
            return await original(self, *args, **kwargs)

        monkeypatch.setattr(CellExecutor, "_store_outputs", moved_in_between)

        result = await CellExecutor(session).execute_cell("c1", source)

        assert result.success, result.error
        (node,) = [n for n in self._lineage_of(session, "c1").nodes if n.type == "fetch"]
        assert node.content_sha256 == read

    def test_a_fetching_cell_is_not_batched(self, tmp_path, origin, monkeypatch):
        from strata.notebook.executor import CellExecutor, is_cell_batchable

        source = f"# @fetch zones {origin.url()}\nrows = 1"
        session = self._session(tmp_path, source, monkeypatch)
        cell = session.notebook_state.get_cell("c1")

        assert is_cell_batchable(CellExecutor(session), cell) is False


class TestOnARemoteWorker:
    """A worker gets a fetch's bytes with its other inputs and never sees the URL."""

    @pytest.mark.parametrize("transport", ["direct", "signed"])
    async def test_the_worker_receives_the_bytes_under_the_urls_file_name(
        self,
        tmp_path,
        origin,
        monkeypatch,
        notebook_executor_server,
        notebook_personal_server,
        transport,
    ):
        from strata.notebook.executor import CellExecutor
        from strata.notebook.models import WorkerBackendType, WorkerSpec
        from strata.notebook.parser import parse_notebook
        from strata.notebook.session import NotebookSession
        from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

        # Allow this origin by name and keep the loopback rule on, so this exercises
        # the allowlist rather than the personal-mode exemption.
        monkeypatch.setattr(
            "strata.notebook.fetch.guard_settings", lambda config: (("127.0.0.1",), False)
        )
        source = (
            f"# @fetch zones {origin.url()}\n"
            "text = zones.read_text()\n"
            "name = zones.name\n"
            "where = str(zones.resolve())"
        )
        nb = create_notebook(tmp_path, "Fetching remotely")
        add_cell_to_notebook(nb, "c1", None)
        write_cell(nb, "c1", source)
        session = NotebookSession(parse_notebook(nb), nb)
        config = {"url": notebook_executor_server["execute_url"], "transport": transport}
        if transport == "signed":
            config["strata_url"] = notebook_personal_server["base_url"]
        session.notebook_state.workers = [
            WorkerSpec(
                name="remote", backend=WorkerBackendType.EXECUTOR, runtime_id="r", config=config
            )
        ]
        session.notebook_state.worker = "remote"

        result = await CellExecutor(session).execute_cell("c1", source)

        assert result.success, result.error
        assert result.execution_method == "executor"
        assert result.remote_transport == transport
        assert result.outputs["text"]["preview"] == origin.body.decode()
        assert result.outputs["name"]["preview"].endswith("zones.csv")
        # The worker's own copy, not the server's cache: the bytes travelled.
        assert not result.outputs["where"]["preview"].startswith(str(nb.resolve()))


class TestOtherCellKinds:
    """Where the Python cell path is not the one that runs."""

    async def test_an_r_cell_gets_the_file_as_a_read_only_mount(
        self, tmp_path, origin, monkeypatch
    ):
        """No R in CI, so the harness is replaced and the manifest it would
        have read is the evidence; harness.R binds each mount's local path."""
        from strata.notebook.executor import CellExecutor
        from strata.notebook.models import CellLanguage
        from strata.notebook.parser import parse_notebook
        from strata.notebook.session import NotebookSession
        from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

        # Allow this origin by name and keep the loopback rule on, so this exercises
        # the allowlist rather than the personal-mode exemption.
        monkeypatch.setattr(
            "strata.notebook.fetch.guard_settings", lambda config: (("127.0.0.1",), False)
        )
        source = f"# @fetch zones {origin.url()}\nrows <- length(readLines(zones))"
        nb = create_notebook(tmp_path, "R fetch", initialize_environment=False)
        add_cell_to_notebook(nb, "c1", None, language="r")
        write_cell(nb, "c1", source)
        state = parse_notebook(nb)
        state.cells[0].language = CellLanguage.R
        session = NotebookSession(state, nb)
        manifests: list[dict] = []

        async def capture(self, manifest_path, timeout_seconds):
            import json

            manifests.append(json.loads(Path(manifest_path).read_text()))
            return {"success": False, "error": "harness replaced"}

        monkeypatch.setattr(CellExecutor, "_run_r_harness", capture)

        await CellExecutor(session).execute_cell("c1", source)

        (manifest,) = manifests
        mount = manifest["mounts"]["zones"]
        assert mount["mode"] == "ro"
        assert Path(mount["local_path"]).read_bytes() == origin.body

    async def test_an_r_cell_whose_pin_fails_does_not_run(self, tmp_path, origin, monkeypatch):
        from strata.notebook.executor import CellExecutor
        from strata.notebook.models import CellLanguage
        from strata.notebook.parser import parse_notebook
        from strata.notebook.session import NotebookSession
        from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

        # Allow this origin by name and keep the loopback rule on, so this exercises
        # the allowlist rather than the personal-mode exemption.
        monkeypatch.setattr(
            "strata.notebook.fetch.guard_settings", lambda config: (("127.0.0.1",), False)
        )
        pin = "1" * 64
        source = f"# @fetch zones {origin.url()} sha256={pin}\nrows <- 1"
        nb = create_notebook(tmp_path, "R pin", initialize_environment=False)
        add_cell_to_notebook(nb, "c1", None, language="r")
        write_cell(nb, "c1", source)
        state = parse_notebook(nb)
        state.cells[0].language = CellLanguage.R
        session = NotebookSession(state, nb)

        async def must_not_run(self, manifest_path, timeout_seconds):
            raise AssertionError("the harness ran despite a failed pin")

        monkeypatch.setattr(CellExecutor, "_run_r_harness", must_not_run)

        result = await CellExecutor(session).execute_cell("c1", source)

        assert result.success is False
        assert pin in result.error

    async def test_a_loop_cell_refuses_a_fetch_rather_than_running_without_it(
        self, tmp_path, origin, monkeypatch
    ):
        from strata.notebook.executor import CellExecutor
        from strata.notebook.parser import parse_notebook
        from strata.notebook.session import NotebookSession
        from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

        nb = create_notebook(tmp_path, "Loop fetch", initialize_environment=False)
        add_cell_to_notebook(nb, "seed", None)
        write_cell(nb, "seed", "state = 0")
        source = f"# @loop max_iter=2 carry=state\n# @fetch zones {origin.url()}\nstate = state + 1"
        add_cell_to_notebook(nb, "loop", "seed")
        write_cell(nb, "loop", source)
        session = NotebookSession(parse_notebook(nb), nb)
        session.refresh_environment_runtime()

        result = await CellExecutor(session).execute_cell("loop", source)

        assert result.success is False
        assert "@fetch" in result.error
        assert origin.requests == []
