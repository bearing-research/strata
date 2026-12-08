"""Environment hashing for notebook dependencies.

A Python cell's env hash folds ``uv.lock``, an R cell's ``renv.lock``, so a change to
one language's lock leaves the other's cells alone. The uv part is a fingerprint
of the runtime closure only, so adding or removing a dev tool, the first one
included, never invalidates a cell's cache. It does not depend on the notebook
project's own name. A cell's env hash also holds what its local path packages hold.
"""

from __future__ import annotations

import ast
import hashlib
import json
import logging
import re
import threading
import tomllib
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from packaging.utils import canonicalize_name

from strata.notebook.mounts import (
    DIGESTS_FILE,
    LOCAL_PACKAGE,
    ResolvedMount,
    local_digests,
    moved_file,
)

logger = logging.getLogger(__name__)

# ``Sys.getenv("KEY")``, ``Sys.getenv(x = 'KEY')``, ``Sys.getenv(c("A", "B"))``.
_R_GETENV = re.compile(r"""Sys\.getenv\(\s*(?:x\s*=\s*)?(c\([^)]*\)|"[^"]*"|'[^']*')""")
_R_STRING = re.compile(r""""([^"]*)"|'([^']*)'""")


def collect_referenced_env_keys(source: str, language: str = "python") -> set[str]:
    """Return the env var keys the cell source references statically.

    Python: ``os.environ["KEY"]``, ``os.environ.get("KEY")`` and
    ``os.getenv("KEY")``, including aliased ``os``/``environ``/``getenv``.
    R: ``Sys.getenv`` with literal keys. Dynamic lookups are ignored: the
    result is a lower bound for narrowing provenance, not a full dependency
    analysis.
    """
    if language == "r":
        return {
            a or b
            for match in _R_GETENV.finditer(source)
            for a, b in _R_STRING.findall(match.group(1))
            if a or b
        }
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return set()

    os_aliases: set[str] = set()
    environ_aliases: set[str] = {"environ"}
    getenv_aliases: set[str] = {"getenv"}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "os":
                    os_aliases.add(alias.asname or "os")
        elif isinstance(node, ast.ImportFrom) and node.module == "os":
            for alias in node.names:
                imported = alias.asname or alias.name
                if alias.name == "environ":
                    environ_aliases.add(imported)
                elif alias.name == "getenv":
                    getenv_aliases.add(imported)

    if not os_aliases:
        os_aliases.add("os")

    def _is_os_environ(expr: ast.AST) -> bool:
        if isinstance(expr, ast.Attribute):
            return (
                expr.attr == "environ"
                and isinstance(expr.value, ast.Name)
                and expr.value.id in os_aliases
            )
        return isinstance(expr, ast.Name) and expr.id in environ_aliases

    def _is_os_getenv(expr: ast.AST) -> bool:
        if isinstance(expr, ast.Attribute):
            return (
                expr.attr == "getenv"
                and isinstance(expr.value, ast.Name)
                and expr.value.id in os_aliases
            )
        return isinstance(expr, ast.Name) and expr.id in getenv_aliases

    def _literal_key(expr: ast.AST) -> str | None:
        if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
            return expr.value
        return None

    keys: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Subscript) and _is_os_environ(node.value):
            key = _literal_key(node.slice)
            if key is not None:
                keys.add(key)
        elif isinstance(node, ast.Call):
            func = node.func
            is_environ_method = (
                isinstance(func, ast.Attribute)
                and func.attr in {"get", "setdefault", "pop"}
                and _is_os_environ(func.value)
            )
            if is_environ_method or _is_os_getenv(func):
                if node.args:
                    key = _literal_key(node.args[0])
                    if key is not None:
                        keys.add(key)
    return keys


# A scratchpad running in its project's environment does so through this venv, and keys
# on the identity written in it (``project_env.reconcile``): no lock of its own says
# what that environment holds.
OVERLAY_DIR = ".venv-overlay"
ATTACHED_IDENTITY = ".strata-identity"
# What the overlay installed, and from which base.
OVERLAY_STATE = ".strata-overlay.json"


def attached_identity(notebook_dir: Path) -> bytes | None:
    """The identity of the project environment *notebook_dir* runs in, or ``None``."""
    try:
        with open(notebook_dir / OVERLAY_DIR / ATTACHED_IDENTITY, "rb") as f:
            return f.read()
    except OSError:
        return None


def is_attached(notebook_dir: Path) -> bool:
    """Whether *notebook_dir* runs in its project's environment: its identity says so, or
    its record does when a failed probe left none (its cells still run in the overlay)."""
    return attached_identity(notebook_dir) is not None or _recorded_attached(notebook_dir)


def _recorded_attached(notebook_dir: Path) -> bool:
    from strata.notebook.project_env import read_record

    record = read_record(notebook_dir)
    return record is not None and record.get("mode") == "attached"


def compute_lockfile_hash(notebook_dir: Path) -> str:
    """SHA-256 over the notebook's ``uv.lock``; ``renv.lock`` is :func:`renv_lockfile_hash`.

    ``uv.lock`` enters without the notebook project's own name, so notebooks with the
    same resolved dependencies get one hash. A missing lockfile contributes nothing,
    so without one this is the digest of empty input.
    An attached scratchpad's environment identity, as last found, stands in for
    ``uv.lock``. What a sync changed and what a publish attests; a cell's key folds the
    identity checked again (:func:`environment_hash`).
    """
    attached = attached_identity(notebook_dir)
    if attached is None and _recorded_attached(notebook_dir):
        # E unknown, as environment_hash has it unchecked; never the scratchpad's own lock.
        attached = b""
    return _lockfile_hash(notebook_dir, attached, None)


def environment_hash(notebook_dir: Path, *, check: bool = True) -> str:
    """:func:`compute_lockfile_hash` for a cell's key: a scratchpad's environment identity
    E checked to still hold (probed again if not), and an owned one's folded beside its
    ``uv.lock``. Checking may probe, so never on the event loop; without *check*, E as
    last found."""
    from strata.notebook.project_env import current_identity, owned_identity

    # Read once: a probe may write it meanwhile.
    attached = attached_identity(notebook_dir)
    if attached is not None or _recorded_attached(notebook_dir):
        # Even when a failed probe left no identity: probed again.
        if check:
            return _lockfile_hash(notebook_dir, current_identity(notebook_dir), None)
        return _lockfile_hash(notebook_dir, attached or b"", None)
    return _lockfile_hash(notebook_dir, None, owned_identity(notebook_dir, check=check))


def _lockfile_hash(notebook_dir: Path, attached: bytes | None, owned: bytes | None) -> str:
    hasher = hashlib.sha256()
    if attached is not None:
        hasher.update(b"\0attached=")
        hasher.update(attached)
    else:
        _fold_lockfile_into_hash(hasher, notebook_dir, "uv.lock", tag=None)
        if owned is not None:
            # A scratchpad's own environment: also where imports resolve.
            hasher.update(b"\0environment=")
            hasher.update(owned)
    return hasher.hexdigest()


def renv_lockfile_hash(notebook_dir: Path) -> str:
    """SHA-256 of ``renv.lock``, or of ``b""`` when absent: what an R cell's key folds."""
    hasher = hashlib.sha256()
    _fold_lockfile_into_hash(hasher, notebook_dir, "renv.lock", tag=None)
    return hasher.hexdigest()


_ROOT_PLACEHOLDER = "<project>"


def _is_project_root(package: Any) -> bool:
    source = package.get("source") if isinstance(package, dict) else None
    return isinstance(source, dict) and (
        source.get("virtual") == "." or source.get("editable") == "."
    )


def uv_lock_key(lock: str) -> str:
    """The key of the environment a ``uv.lock`` installs: shared environments, workers.

    SHA-256 of the lock with the notebook project's own name, version, source and
    declared specifiers left out, so notebooks with the same resolved packages
    share one environment. Its dependency edges (extras, markers, dev group) stay,
    since they choose what is installed.
    """
    data: dict[str, Any] = tomllib.loads(lock)
    packages = data.get("package", [])
    roots = {package["name"] for package in packages if _is_project_root(package)}

    def _renamed(value: Any) -> Any:
        if isinstance(value, dict):
            return {
                key: _ROOT_PLACEHOLDER if key == "name" and item in roots else _renamed(item)
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [_renamed(item) for item in value]
        return value

    normalized = []
    for package in packages:
        if _is_project_root(package):
            package = {
                key: item
                for key, item in package.items()
                if key not in {"name", "version", "source", "metadata"}
            }
        normalized.append(_renamed(package))
    # uv sorts packages by name, so the project's own entry moves with its name.
    data["package"] = sorted(normalized, key=lambda package: json.dumps(package, sort_keys=True))
    manifest = data.get("manifest")
    if isinstance(manifest, dict) and isinstance(manifest.get("members"), list):
        manifest["members"] = sorted(
            _ROOT_PLACEHOLDER if member in roots else member for member in manifest["members"]
        )
    canonical = json.dumps(data, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def renv_lock_key(lock: str) -> str:
    """The key of the R library an ``renv.lock`` restores: workers and their registry.

    SHA-256 of the lock's UTF-8 bytes, as the shared backend keys it; an
    ``renv.lock`` names no project, so no part is left out.
    """
    return hashlib.sha256(lock.encode()).hexdigest()


def _runtime_uv_closure_fingerprint(raw_uv_lock: bytes) -> bytes | None:
    """Fingerprint a ``uv.lock``'s runtime dependency closure, or ``None``.

    ``None`` when the lock has no project root or cannot be parsed. Otherwise
    folds the lock's ``requires-python`` and the ``name@version``, source and
    artifact hashes of every package reachable from the root's runtime deps, so
    transitive runtime upgrades count but dev tools do not, whether or not the
    lock has a dev group yet.
    """
    try:
        data: Any = tomllib.loads(raw_uv_lock.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError):
        return None
    closure = _runtime_packages(data)
    if closure is None:
        return None

    hasher = hashlib.sha256()
    # The interpreter is part of the environment: a notebook moved from 3.12 to 3.13 keeps
    # every pure-Python package and its hashes, and must still go stale.
    requires_python = data.get("requires-python")
    if isinstance(requires_python, str):
        hasher.update(b"\0python=")
        hasher.update(requires_python.encode("utf-8"))
    for pkg in closure:
        hasher.update(b"\0pkg=")
        hasher.update(pkg["name"].encode("utf-8"))
        hasher.update(b"@")
        hasher.update(str(pkg.get("version", "")).encode("utf-8"))
        # A git source has no artifact hashes; its commit lives in the source.
        hasher.update(b"|source=")
        hasher.update(json.dumps(pkg.get("source"), sort_keys=True).encode("utf-8"))
        # Artifact hashes catch a same-version re-pin.
        artifact_hashes: list[str] = []
        sdist = pkg.get("sdist")
        if isinstance(sdist, dict) and isinstance(sdist.get("hash"), str):
            artifact_hashes.append(sdist["hash"])
        wheels = pkg.get("wheels")
        if isinstance(wheels, list):
            for wheel in wheels:
                if isinstance(wheel, dict) and isinstance(wheel.get("hash"), str):
                    artifact_hashes.append(wheel["hash"])
        for artifact_hash in sorted(artifact_hashes):
            hasher.update(b"|")
            hasher.update(artifact_hash.encode("utf-8"))
    return hasher.digest()


def _runtime_packages(data: Any) -> list[dict] | None:
    """The packages a parsed ``uv.lock``'s root reaches through its runtime deps, by name
    then version, or ``None`` without a root."""
    packages = data.get("package")
    if not isinstance(packages, list):
        return None

    by_name: dict[str, list[dict]] = {}
    root: dict | None = None
    for pkg in packages:
        if not isinstance(pkg, dict):
            continue
        name = pkg.get("name")
        if not isinstance(name, str):
            continue
        by_name.setdefault(name, []).append(pkg)
        source = pkg.get("source")
        if isinstance(source, dict) and (
            source.get("virtual") == "." or source.get("editable") == "."
        ):
            root = pkg

    if root is None:
        return None

    def _dep_names(entries: Any) -> list[str]:
        names: list[str] = []
        if isinstance(entries, list):
            for d in entries:
                if isinstance(d, dict):
                    dep_name = d.get("name")
                    if isinstance(dep_name, str):
                        names.append(dep_name)
        return names

    # Extras of a runtime dep are runtime; dev-only packages are never reached.
    seen: set[str] = set()
    frontier = _dep_names(root.get("dependencies"))
    while frontier:
        name = frontier.pop()
        if name in seen:
            continue
        seen.add(name)
        for pkg in by_name.get(name, []):
            frontier.extend(_dep_names(pkg.get("dependencies")))
            optional = pkg.get("optional-dependencies")
            if isinstance(optional, dict):
                for group in optional.values():
                    frontier.extend(_dep_names(group))

    return [
        pkg
        for name in sorted(seen)
        for pkg in sorted(by_name.get(name, []), key=lambda p: str(p.get("version", "")))
    ]


# By the lock's digest, not its bytes, which can be megabytes held for the process.
_UV_LOCK_FOLDS: dict[str, bytes | None] = {}
_UV_LOCK_FOLDS_MAX = 16


def _uv_lock_fold(content: bytes) -> bytes | None:
    """What a ``uv.lock`` folds into the lockfile hash, or ``None`` to fold its bytes.

    Parsed once per content: each run and each staleness pass hash the same lock.
    """
    digest = hashlib.sha256(content).hexdigest()
    if digest in _UV_LOCK_FOLDS:
        return _UV_LOCK_FOLDS[digest]
    # Fold only the runtime closure, dev group or not: a basis that switched when
    # the first dev tool arrived would invalidate every cell once.
    folded: bytes | None = None
    fingerprint = _runtime_uv_closure_fingerprint(content)
    if fingerprint is not None:
        folded = b"\0uv-runtime=" + fingerprint
    else:
        try:
            key = uv_lock_key(content.decode("utf-8"))
        except (UnicodeDecodeError, tomllib.TOMLDecodeError):
            key = None
        if key is not None:
            folded = b"\0uv-lock=" + key.encode("utf-8")
    if len(_UV_LOCK_FOLDS) >= _UV_LOCK_FOLDS_MAX:
        _UV_LOCK_FOLDS.clear()
    _UV_LOCK_FOLDS[digest] = folded
    return folded


def _fold_lockfile_into_hash(
    hasher: hashlib._Hash, notebook_dir: Path, filename: str, *, tag: bytes | None
) -> None:
    """Fold ``notebook_dir/filename`` content into *hasher* if it exists.

    A missing or unreadable file contributes nothing (read errors log a warning).
    Uses ``open()`` rather than ``Path.read_bytes()`` because CodeQL's
    ``py/path-injection`` model flags the latter here.
    """
    lockfile = notebook_dir / filename
    if not lockfile.exists():
        return
    try:
        with open(lockfile, "rb") as f:
            content = f.read()
    except OSError as exc:
        logger.warning("Could not read %s: %s", filename, exc)
        return
    if filename == "uv.lock":
        folded = _uv_lock_fold(content)
        if folded is not None:
            hasher.update(folded)
            return
    if tag is not None:
        hasher.update(tag)
    hasher.update(content)


# A path source other than the project's own ``editable = "."``: most locks have none, and
# are not parsed a second time.
_LOCAL_SOURCE = re.compile(rb'\b(?:editable|directory) = "(?!\.")')


@dataclass(frozen=True)
class LocalPackages:
    """What each local package the notebook's lock installs from a path held when read.

    The lock records a path dependency by its path alone. One installed editable runs
    from its source, so its import roots (the paths its ``.pth`` adds, else its folder)
    enter by content, through the notebook's digest cache. One built from a directory
    runs from what the last sync installed, so its installed ``RECORD``.

    ``lockfile_hash`` is :func:`environment_hash` and ``renv_hash`` is
    :func:`renv_lockfile_hash`, as read with them, so keying many cells reads each lock
    once.
    """

    notebook_dir: Path
    lockfile_hash: str
    renv_hash: str
    keys: Mapping[str, str] = field(default_factory=dict)

    @property
    def key(self) -> str | None:
        """All of them as one, or ``None`` with none, so such a notebook keys as before."""
        if not self.keys:
            return None
        hasher = hashlib.sha256()
        for name, key in sorted(self.keys.items()):
            hasher.update(f"\0local={name}|{key}".encode())
        return hasher.hexdigest()

    def moved(self) -> str | None:
        """``local package <name>`` for one whose content is not what it was when read, or
        ``None``: read after a run, which imports from the live source."""
        now = local_packages(self.notebook_dir, check=False).keys
        changed = sorted(n for n in self.keys.keys() | now.keys() if self.keys.get(n) != now.get(n))
        return f"{LOCAL_PACKAGE}{changed[0]}" if changed else None


def local_packages(notebook_dir: Path, *, check: bool = True) -> LocalPackages:
    """The notebook's local path packages as they are now (see :class:`LocalPackages`).

    Reads every file of an editable one the digest cache holds no digest for, and checks
    a scratchpad's environment identity (*check*, :func:`environment_hash`), so callers
    on the event loop run it in a thread, or pass ``check=False``.
    """
    lockfile_hash = environment_hash(notebook_dir, check=check)
    renv_hash = renv_lockfile_hash(notebook_dir)
    if is_attached(notebook_dir):
        # The identity covers what is installed; an editable's code, what runs read.
        return LocalPackages(notebook_dir, lockfile_hash, renv_hash)
    try:
        with open(notebook_dir / "uv.lock", "rb") as f:
            raw = f.read()
    except OSError:
        # An unreadable lock is logged by compute_lockfile_hash.
        return LocalPackages(notebook_dir, lockfile_hash, renv_hash)
    if not _LOCAL_SOURCE.search(raw):
        return LocalPackages(notebook_dir, lockfile_hash, renv_hash)
    try:
        closure = _runtime_packages(tomllib.loads(raw.decode("utf-8")))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError):
        return LocalPackages(notebook_dir, lockfile_hash, renv_hash)
    digests_path = notebook_dir / ".strata" / DIGESTS_FILE
    skip_dir = _not_package_source(notebook_dir)
    keys: dict[str, str] = {}
    for pkg in closure or []:
        source = pkg.get("source")
        if not isinstance(source, dict) or _is_project_root(pkg):
            continue
        editable, directory = source.get("editable"), source.get("directory")
        if not isinstance(editable, str) and not isinstance(directory, str):
            continue
        record = _installed_record(notebook_dir / ".venv", pkg["name"])
        hasher = hashlib.sha256()
        if isinstance(editable, str):
            roots = _import_roots(*record) if record is not None else []
            for root in roots or [notebook_dir / editable]:
                try:
                    digests = local_digests(root, digests_path, skip_dir=skip_dir) or {}
                except OSError:
                    digests = {}  # gone, or not ours to read: its files key it once readable
                hasher.update(b"\0root=")
                for rel, sha in sorted(digests.items()):
                    hasher.update(f"{rel}:{sha}\n".encode())
        else:
            hasher.update(b"\0record=")
            hasher.update(record[1] if record is not None else b"")
        keys[pkg["name"]] = hasher.hexdigest()
    return LocalPackages(notebook_dir, lockfile_hash, renv_hash, keys)


def moved_input(
    prepared: Mapping[str, ResolvedMount] | None,
    packages: LocalPackages | None,
    *,
    skip: Collection[str] = (),
) -> str | None:
    """What a run read that is not what it was keyed on: a local mount's file (``mount/path``,
    see :func:`moved_file`), then a local package, or ``None``."""
    moved = moved_file(prepared, skip=skip) if prepared else None
    if moved is None and packages is not None:
        moved = packages.moved()
    return moved


def _not_package_source(notebook_dir: Path) -> Callable[[Path], bool]:
    """A package folder's directories that hold no source: caches, hidden ones, venvs, and
    the notebook itself, whose cells would otherwise key the library."""
    notebook = notebook_dir.resolve()

    def skip(path: Path) -> bool:
        return (
            path.name.startswith(".")
            or path.name == "__pycache__"
            or (path / "pyvenv.cfg").is_file()
            or path.resolve() == notebook
        )

    return skip


def _installed_record(venv: Path, name: str) -> tuple[Path, bytes] | None:
    """The site-packages folder and ``RECORD`` of *name* installed in *venv*, or ``None``."""
    wanted = canonicalize_name(name)
    for dist_info in sorted(venv.glob("lib/python*/site-packages/*.dist-info")) + sorted(
        venv.glob("Lib/site-packages/*.dist-info")
    ):
        if canonicalize_name(dist_info.name.split("-")[0]) == wanted:
            try:
                return dist_info.parent, (dist_info / "RECORD").read_bytes()
            except OSError:
                return None
    return None


def _import_roots(site_packages: Path, record: bytes) -> list[Path]:
    """The folders the ``.pth`` files *record* installs put on ``sys.path``."""
    roots: list[Path] = []
    for line in record.decode("utf-8", "replace").splitlines():
        rel = line.split(",", 1)[0]
        if not rel.endswith(".pth"):
            continue
        try:
            content = (site_packages / rel).read_text("utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        for entry in content.splitlines():
            entry = entry.strip()
            # As ``site`` reads one: an ``import`` line runs, a comment is skipped.
            if entry and not entry.startswith(("#", "import ", "import\t")):
                roots.append(site_packages / entry)
    return roots


# notebook directory -> (what its lock and site-packages were, its audit scope)
_audit_scopes: dict[Path, tuple[tuple[tuple[int, int, int], ...], dict[str, Any]]] = {}
_audit_scopes_lock = threading.Lock()


def audit_scope(notebook_dir: Path) -> dict[str, Any]:
    """What a run's read audit (``read_audit.report``) counts as the notebook's environment.

    ``package_roots``: the import roots of its local path packages, which their key holds
    (:class:`LocalPackages`). ``site_packages`` and ``unlocked``: the venv's site-packages,
    and what each dist the lock's runtime closure does not hold installs at its top
    (``{"rogue": "rogue"}``; a namespace package's one level down, ``google/x``), with
    ``unlocked_roots`` the folders their ``.pth`` files add. Empty without a lock: then
    nothing says what is locked. Kept until the lock or a site-packages folder changes.
    """
    if is_attached(notebook_dir):
        return _attached_audit_scope(notebook_dir)
    venv = notebook_dir / ".venv"
    site_dirs = sorted(venv.glob("lib/python*/site-packages")) + sorted(
        venv.glob("Lib/site-packages")
    )
    try:
        stamp = tuple(
            (st.st_mtime_ns, st.st_size, st.st_ino)
            for st in (path.stat() for path in [notebook_dir / "uv.lock", *site_dirs])
        )
    except OSError:
        return {}
    with _audit_scopes_lock:
        cached = _audit_scopes.get(notebook_dir)
    if cached is not None and cached[0] == stamp:
        return cached[1]
    scope = _read_audit_scope(notebook_dir, site_dirs)
    with _audit_scopes_lock:
        _audit_scopes[notebook_dir] = (stamp, scope)
    return scope


def _attached_audit_scope(notebook_dir: Path) -> dict[str, Any]:
    """A scratchpad in its project's environment: the folders its distributions are
    installed in are the environment, which the identity keys. Editable sources are not."""
    from strata.notebook.project_env import read_observed

    record = read_observed(notebook_dir) or {}
    return {"package_roots": list(record.get("roots") or [])}


def _read_audit_scope(notebook_dir: Path, site_dirs: list[Path]) -> dict[str, Any]:
    try:
        data = tomllib.loads((notebook_dir / "uv.lock").read_text("utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
        return {}
    closure = _runtime_packages(data)
    if closure is None:
        return {}
    locked = {canonicalize_name(pkg["name"]) for pkg in closure}
    locked.update(
        canonicalize_name(pkg["name"])
        for pkg in data.get("package") or []
        if _is_project_root(pkg) and isinstance(pkg.get("name"), str)
    )
    package_roots: list[str] = []
    for pkg in closure:
        source = pkg.get("source")
        editable = source.get("editable") if isinstance(source, dict) else None
        if not isinstance(editable, str) or _is_project_root(pkg):
            continue
        record = _installed_record(notebook_dir / ".venv", pkg["name"])
        roots = _import_roots(*record) if record is not None else []
        package_roots.extend(str(root) for root in roots or [notebook_dir / editable])
    unlocked: dict[str, str] = {}
    unlocked_roots: dict[str, str] = {}
    for site_packages in site_dirs:
        for dist_info in sorted(site_packages.glob("*.dist-info")):
            name = dist_info.name.split("-")[0]
            if canonicalize_name(name) in locked:
                continue
            try:
                record = (dist_info / "RECORD").read_bytes()
            except OSError:
                continue
            for top in _record_tops(record):
                unlocked.setdefault(top, name)
            for root in _import_roots(site_packages, record):
                unlocked_roots.setdefault(str(root), name)
    return {
        "package_roots": package_roots,
        "site_packages": [str(path) for path in site_dirs],
        "unlocked": unlocked,
        "unlocked_roots": unlocked_roots,
    }


def _record_tops(record: bytes) -> set[str]:
    """What a ``RECORD`` installs at the top of site-packages: a module or package, and in a
    namespace package (a top folder with no ``__init__.py``) the level below."""
    paths = [line.split(",", 1)[0] for line in record.decode("utf-8", "replace").splitlines()]
    paths = [p for p in paths if p and not p.startswith("../")]
    packages = {p.split("/")[0] for p in paths if p.count("/") == 1 and p.endswith("/__init__.py")}
    tops: set[str] = set()
    for path in paths:
        parts = path.split("/")
        if parts[0].endswith((".dist-info", ".pth")) or parts[0] == "__pycache__":
            continue
        if len(parts) > 1 and parts[0] not in packages:
            tops.add("/".join(parts[:2]))
        else:
            tops.add(parts[0])
    return tops


def narrow_env_for_provenance(
    source: str,
    resolved_env: Mapping[str, str],
    declared_keys: set[str] | None = None,
    language: str = "python",
) -> dict[str, str]:
    """Return the subset of ``resolved_env`` that participates in provenance.

    That is keys the source references (``os.environ``/``os.getenv``, R
    ``Sys.getenv``) plus ``declared_keys`` (``# @env`` annotations, per-cell env
    overrides). Ambient notebook env vars a cell neither reads nor declares do
    not affect its hash.
    """
    referenced = collect_referenced_env_keys(source, language)
    relevant = referenced | (declared_keys or set())
    return {k: v for k, v in resolved_env.items() if k in relevant}


def compute_execution_env_hash(
    runtime_env: Mapping[str, str] | None = None,
    runtime_identity: str | None = None,
    *,
    local_packages: LocalPackages,
    language: str,
) -> str:
    """The cell's execution env hash: its *language*'s lockfile hash, a Python cell's local
    packages' content, and the provenance-relevant env vars.

    *local_packages* is :func:`local_packages`, read once by a caller keying several cells.
    For a Python cell, equals :func:`environment_hash` when the lock names no local package
    and ``runtime_env`` and ``runtime_identity`` are empty. The local packages and a checked
    environment identity stay out of ``compute_lockfile_hash``, which says whether the
    venv was synced from the lock. An R cell runs in the R library ``renv.lock`` restores,
    and imports nothing from the venv.
    """
    if language == "r":
        lockfile_hash = local_packages.renv_hash
    else:
        lockfile_hash = local_packages.lockfile_hash
        local = local_packages.key
        if local is not None:
            lockfile_hash = hashlib.sha256(f"{lockfile_hash}\0local={local}".encode()).hexdigest()
    if not runtime_env and not runtime_identity:
        return lockfile_hash

    runtime_env = runtime_env or {}
    hasher = hashlib.sha256()
    hasher.update(lockfile_hash.encode("utf-8"))
    if runtime_identity:
        hasher.update(b"\0runtime=")
        hasher.update(runtime_identity.encode("utf-8"))
    for key, value in sorted(runtime_env.items()):
        hasher.update(b"\0")
        hasher.update(key.encode("utf-8"))
        hasher.update(b"=")
        hasher.update(value.encode("utf-8"))
    return hasher.hexdigest()
