"""Packages from a private index, for the locked environments a worker builds.

uv never holds the login. The worker's cells run under its uid, so they could read it from
uv's environment or its files; uv hands its environment to the build backends the lock
names; and a login by index name goes wherever the notebook's ``pyproject.toml`` says that
index is. So the worker asks the index itself: while uv installs, the lock's addresses on a
host in ``STRATA_WORKER_PACKAGE_LOGINS`` name a loopback server here, which adds the login
and passes each file on. A cell that finds that server can fetch a package, which its own
notebook could install, and nothing else.
"""

from __future__ import annotations

import base64
import contextlib
import http.server
import re
import secrets
import threading
from collections.abc import Generator
from dataclasses import dataclass, field
from urllib.parse import unquote, urlsplit

import httpx

LOGINS_VAR = "STRATA_WORKER_PACKAGE_LOGINS"

#: What of a request reaches the index, and of its answer comes back. No encoding is asked
#: for, so a file's length and bytes are the index's own.
_ASKED = ("Accept", "Range")
_ANSWERED = ("Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", "ETag")


def package_logins(raw: str) -> dict[str, str]:
    """``Authorization`` by origin, from addresses with a login separated by spaces
    (``https://user:password@packages.example.org``); a path after the host is ignored.

    :raises ValueError: naming the entry that is not one, never its text.
    """
    found: dict[str, str] = {}
    for position, address in enumerate(raw.split(), 1):
        try:
            parts = urlsplit(address)
            port = f":{parts.port}" if parts.port else ""
        except ValueError:
            parts, port = urlsplit(""), ""
        signed = parts.username or parts.password
        if parts.scheme not in ("http", "https") or not parts.hostname or not signed:
            raise ValueError(
                f"entry {position} of {LOGINS_VAR} is not https://user:password@host, with "
                "what the user and password hold beside letters and digits percent-encoded"
            )
        login = f"{unquote(parts.username or '')}:{unquote(parts.password or '')}".encode()
        found[f"{parts.scheme}://{parts.hostname}{port}"] = (
            "Basic " + base64.b64encode(login).decode()
        )
    return found


def _named(origin: str) -> re.Pattern[str]:
    """Where a uv.lock names an index or a file at *origin*, the host whole. Not a git
    source there, which git fetches with what it has."""
    return re.compile(r'(\b(?:registry|url) = ")' + re.escape(origin) + r'(?=[/"])')


@dataclass
class IndexAccess:
    """The lock's private hosts by the loopback address each has for now."""

    local: dict[str, str] = field(default_factory=dict)

    def to_local(self, lockfile: str) -> str:
        for origin, local in self.local.items():
            lockfile = _named(origin).sub(lambda found, to=local: found[1] + to, lockfile)
        return lockfile

    def to_index(self, text: str) -> str:
        for origin, local in self.local.items():
            text = text.replace(local, origin)
        return text


@contextlib.contextmanager
def private_packages(raw: str, lockfile: str) -> Generator[IndexAccess]:
    """Serve the hosts of *lockfile* that *raw* has a login for, while the block runs."""
    logins = {
        origin: login
        for origin, login in package_logins(raw).items()
        if _named(origin).search(lockfile)
    }
    if not logins:
        yield IndexAccess()
        return
    # A path of its own for each host, which only this lock names.
    paths = {f"/{secrets.token_urlsafe(24)}": origin for origin in logins}
    with httpx.Client(follow_redirects=True, timeout=60) as client:

        class Forward(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                path, _, rest = self.path[1:].partition("/")
                origin = paths.get(f"/{path}")
                if origin is None:
                    self.send_error(404)
                    return
                asked = {name: self.headers[name] for name in _ASKED if name in self.headers}
                # httpx leaves the login out of a redirect to another host.
                asked |= {"Authorization": logins[origin], "Accept-Encoding": "identity"}
                begun = False
                try:
                    with client.stream(self.command, f"{origin}/{rest}", headers=asked) as found:
                        begun = True
                        self.send_response(found.status_code)
                        for name in _ANSWERED:
                            if name in found.headers:
                                self.send_header(name, found.headers[name])
                        self.end_headers()
                        for part in found.iter_raw():
                            self.wfile.write(part)
                except httpx.HTTPError as exc:
                    # Once begun, the answer ends short of its length, which uv sees.
                    if not begun:
                        self.send_error(502, f"{origin} did not answer: {type(exc).__name__}")
                except ConnectionError:
                    pass  # uv left: it was stopped, or another download failed

            do_HEAD = do_GET  # noqa: N815

            def log_message(self, format: str, *args: object) -> None:
                return None

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Forward)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        here = f"http://127.0.0.1:{server.server_port}"
        try:
            yield IndexAccess({origin: here + path for path, origin in paths.items()})
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
